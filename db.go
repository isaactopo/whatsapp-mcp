package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/mattn/go-sqlite3"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

// One SQLite file holds whatsmeow's session/contact tables (whatsmeow_*) and the
// message archive (mcp_*), so names can be resolved from the address book.
const schema = `
CREATE TABLE IF NOT EXISTS mcp_chats (
	jid             TEXT PRIMARY KEY,
	name            TEXT NOT NULL DEFAULT '',
	is_group        INTEGER NOT NULL DEFAULT 0,
	last_message_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS mcp_messages (
	chat_jid   TEXT    NOT NULL,
	id         TEXT    NOT NULL,
	sender_jid TEXT    NOT NULL DEFAULT '',
	from_me    INTEGER NOT NULL DEFAULT 0,
	timestamp  INTEGER NOT NULL,
	kind       TEXT    NOT NULL,
	text       TEXT    NOT NULL DEFAULT '',
	push_name  TEXT    NOT NULL DEFAULT '',
	quoted_id  TEXT    NOT NULL DEFAULT '',
	edited     INTEGER NOT NULL DEFAULT 0,
	deleted    INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (chat_jid, id)
);
CREATE INDEX IF NOT EXISTS mcp_messages_chat_ts ON mcp_messages (chat_jid, timestamp);
CREATE TABLE IF NOT EXISTS mcp_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS mcp_reactions (
	chat_jid   TEXT NOT NULL,
	message_id TEXT NOT NULL,
	sender_jid TEXT NOT NULL,
	emoji      TEXT NOT NULL,
	timestamp  INTEGER NOT NULL,
	PRIMARY KEY (chat_jid, message_id, sender_jid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS mcp_poll_votes (
	chat_jid   TEXT NOT NULL,
	poll_id    TEXT NOT NULL,
	voter_jid  TEXT NOT NULL,
	options    TEXT NOT NULL, -- JSON array of hex SHA-256 option hashes
	timestamp  INTEGER NOT NULL,
	PRIMARY KEY (chat_jid, poll_id, voter_jid)
) WITHOUT ROWID;
`

// Columns added since the first archives. Every one has a default, so an older binary
// that is still running can keep writing to the same file.
var addedColumns = []string{
	`mcp_messages ADD COLUMN raw BLOB`, // the media message with its download keys
	`mcp_messages ADD COLUMN folded TEXT`,
	`mcp_messages ADD COLUMN file_name TEXT NOT NULL DEFAULT ''`,
	`mcp_messages ADD COLUMN size INTEGER NOT NULL DEFAULT 0`,
	`mcp_messages ADD COLUMN seconds INTEGER NOT NULL DEFAULT 0`,
	`mcp_messages ADD COLUMN transcript TEXT NOT NULL DEFAULT ''`,
	`mcp_messages ADD COLUMN status INTEGER NOT NULL DEFAULT 0`,
	`mcp_messages ADD COLUMN starred INTEGER NOT NULL DEFAULT 0`,
	`mcp_chats ADD COLUMN unread INTEGER NOT NULL DEFAULT 0`,
	`mcp_chats ADD COLUMN wire_jid TEXT NOT NULL DEFAULT ''`, // the address WhatsApp itself uses for the chat (may be a LID)
}

const schemaV2Indexes = `
CREATE INDEX IF NOT EXISTS mcp_messages_ts ON mcp_messages (timestamp);
CREATE INDEX IF NOT EXISTS mcp_messages_push ON mcp_messages (sender_jid, timestamp, push_name) WHERE push_name <> '' AND NOT from_me;
CREATE INDEX IF NOT EXISTS mcp_messages_unfolded ON mcp_messages (chat_jid, id) WHERE folded IS NULL;
`

const schemaVersion = "2"

func init() {
	sql.Register("sqlite3_mcp", &sqlite3.SQLiteDriver{ConnectHook: func(c *sqlite3.SQLiteConn) error {
		// fold() makes text search accent- and case-insensitive inside SQL.
		if err := c.RegisterFunc("fold", fold, true); err != nil {
			return err
		}
		_, err := c.Exec(`PRAGMA mmap_size=268435456; PRAGMA cache_size=-8000; PRAGMA temp_store=MEMORY`, nil)
		return err
	}})
}

func openDB(path string, readOnly bool) (*sql.DB, error) {
	dsn := "file:" + path + "?_busy_timeout=10000"
	if readOnly {
		dsn += "&mode=ro"
	} else {
		// Immediate transactions wait for the write lock instead of failing halfway.
		dsn += "&_foreign_keys=on&_journal_mode=WAL&_synchronous=NORMAL&_txlock=immediate"
	}
	db, err := sql.Open("sqlite3_mcp", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxIdleConns(4) // reopening a connection costs more than most queries
	return db, nil
}

type querier interface {
	ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
}

// Store is the archive. Inside Batch it is bound to one transaction.
type Store struct {
	db *sql.DB
	tx *stmtTx

	mu       sync.Mutex
	watch    *sql.Conn // never writes, so its data_version sees every change to the file
	version  int64
	snapshot *Snapshot
}

func (s *Store) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watch != nil {
		s.watch.Close()
		s.watch = nil
	}
	s.db.Close()
}

func (s *Store) q() querier {
	if s.tx != nil {
		return s.tx
	}
	return s.db
}

// stmtTx prepares each distinct statement once per transaction.
type stmtTx struct {
	*sql.Tx
	stmts map[string]*sql.Stmt
}

func (t *stmtTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	st := t.stmts[q]
	if st == nil {
		var err error
		if st, err = t.Tx.PrepareContext(ctx, q); err != nil {
			return nil, err
		}
		t.stmts[q] = st
	}
	return st.ExecContext(ctx, args...)
}

// Batch runs fn in one transaction. fn must not touch whatsmeow's store: that uses
// other connections, which would wait for this one.
func (s *Store) Batch(ctx context.Context, fn func(*Store) error) error {
	if s.tx != nil {
		return fn(s)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(&Store{db: s.db, tx: &stmtTx{tx, map[string]*sql.Stmt{}}}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Migrate(ctx context.Context) error {
	if s.Meta(ctx, "schema") != schemaVersion {
		if err := s.Batch(ctx, func(s *Store) error {
			if _, err := s.tx.Tx.ExecContext(ctx, schema); err != nil {
				return err
			}
			for _, c := range addedColumns {
				if _, err := s.tx.Tx.ExecContext(ctx, `ALTER TABLE `+c); err != nil && !strings.Contains(err.Error(), "duplicate column") {
					return err
				}
			}
			if _, err := s.tx.Tx.ExecContext(ctx, schemaV2Indexes); err != nil {
				return err
			}
			return s.SetMeta(ctx, "schema", schemaVersion)
		}); err != nil {
			return err
		}
	}
	return s.backfill(ctx)
}

// backfill completes rows written by an older binary: search text and media details.
func (s *Store) backfill(ctx context.Context) error {
	for {
		type row struct {
			chat, id string
			raw      []byte
		}
		var todo []row
		rows, err := s.db.QueryContext(ctx, `SELECT chat_jid, id, raw FROM mcp_messages WHERE folded IS NULL LIMIT 1000`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.chat, &r.id, &r.raw); err != nil {
				rows.Close()
				return err
			}
			todo = append(todo, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil || len(todo) == 0 {
			return err
		}
		if err := s.Batch(ctx, func(s *Store) error {
			for _, r := range todo {
				var c Content
				var msg waE2E.Message
				if len(r.raw) > 0 && proto.Unmarshal(r.raw, &msg) == nil {
					c = extractContent(&msg)
				}
				if _, err := s.q().ExecContext(ctx, `UPDATE mcp_messages SET file_name = ?1, size = ?2, seconds = ?3,
					folded = fold(text || char(10) || ?1) WHERE chat_jid = ?4 AND id = ?5`,
					c.FileName, c.Size, c.Seconds, r.chat, r.id); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
}

// --- writes (owner process; readers only migrate and save transcripts) ---

type StoredMessage struct {
	ChatJID, ID, SenderJID string
	FromMe                 bool
	Timestamp              time.Time
	PushName               string
	Kind, Text, QuotedID   string
	FileName               string
	Size                   int64
	Seconds                int
	Status                 int
	Starred                bool
	Raw                    []byte // marshalled media message, nil for non-media
}

// UpsertMessage is the dedupe point: live events and history syncs of the same
// message share (chat_jid, id) and collapse into one row.
func (s *Store) UpsertMessage(ctx context.Context, m *StoredMessage) error {
	_, err := s.q().ExecContext(ctx, `
		INSERT INTO mcp_messages (chat_jid, id, sender_jid, from_me, timestamp, kind, text, push_name, quoted_id, raw,
			file_name, size, seconds, status, starred, folded)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (chat_jid, id) DO UPDATE SET
			sender_jid = excluded.sender_jid,
			from_me = excluded.from_me,
			timestamp = excluded.timestamp,
			kind = CASE WHEN deleted THEN kind ELSE excluded.kind END,
			text = CASE WHEN deleted OR edited THEN text ELSE excluded.text END,
			folded = CASE WHEN deleted OR edited THEN folded ELSE excluded.folded END,
			push_name = CASE WHEN excluded.push_name <> '' THEN excluded.push_name ELSE push_name END,
			quoted_id = excluded.quoted_id,
			file_name = CASE WHEN deleted THEN '' ELSE excluded.file_name END,
			size = excluded.size,
			seconds = excluded.seconds,
			status = MAX(status, excluded.status),
			starred = MAX(starred, excluded.starred),
			raw = CASE WHEN deleted THEN NULL ELSE COALESCE(excluded.raw, raw) END`,
		m.ChatJID, m.ID, m.SenderJID, m.FromMe, m.Timestamp.Unix(), m.Kind, m.Text, m.PushName, m.QuotedID, m.Raw,
		m.FileName, m.Size, m.Seconds, m.Status, m.Starred, fold(m.Text+"\n"+m.FileName))
	return err
}

// MarkDeleted mirrors "delete for everyone": content dropped, tombstone kept.
func (s *Store) MarkDeleted(ctx context.Context, chat, id, sender string, fromMe bool, ts time.Time) error {
	_, err := s.q().ExecContext(ctx, `
		INSERT INTO mcp_messages (chat_jid, id, sender_jid, from_me, timestamp, kind, deleted, folded)
		VALUES (?, ?, ?, ?, ?, 'deleted', 1, '')
		ON CONFLICT (chat_jid, id) DO UPDATE SET deleted = 1, text = '', raw = NULL, folded = '', transcript = '', file_name = ''`,
		chat, id, sender, fromMe, ts.Unix())
	return err
}

func (s *Store) ApplyEdit(ctx context.Context, chat, id, text string) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_messages SET text = ?1, edited = 1, folded = fold(?1 || char(10) || file_name)
		WHERE chat_jid = ?2 AND id = ?3 AND NOT deleted`, text, chat, id)
	return err
}

func (s *Store) SetTranscript(ctx context.Context, chat, id, text string) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_messages SET transcript = ? WHERE chat_jid = ? AND id = ? AND NOT deleted`, text, chat, id)
	return err
}

func (s *Store) SetRaw(ctx context.Context, chat, id string, raw []byte) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_messages SET raw = ? WHERE chat_jid = ? AND id = ? AND NOT deleted`, raw, chat, id)
	return err
}

// Delivery states of the user's own messages; they only move forward.
var statusNames = []string{"", "sent", "delivered", "read", "played"}

func (s *Store) SetStatus(ctx context.Context, chat string, ids []string, status int) error {
	for _, id := range ids {
		if _, err := s.q().ExecContext(ctx, `UPDATE mcp_messages SET status = ?1
			WHERE chat_jid = ?2 AND id = ?3 AND from_me AND status < ?1`, status, chat, id); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) SetStarred(ctx context.Context, chat, id string, starred bool) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_messages SET starred = ? WHERE chat_jid = ? AND id = ?`, starred, chat, id)
	return err
}

// SetReaction stores one person's reaction; an empty emoji removes it.
func (s *Store) SetReaction(ctx context.Context, chat, id, sender, emoji string, ts time.Time) error {
	if emoji == "" {
		_, err := s.q().ExecContext(ctx, `DELETE FROM mcp_reactions WHERE chat_jid = ? AND message_id = ? AND sender_jid = ?`, chat, id, sender)
		return err
	}
	_, err := s.q().ExecContext(ctx, `INSERT INTO mcp_reactions (chat_jid, message_id, sender_jid, emoji, timestamp) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT DO UPDATE SET emoji = excluded.emoji, timestamp = excluded.timestamp WHERE excluded.timestamp >= timestamp`,
		chat, id, sender, emoji, ts.Unix())
	return err
}

// SetPollVote replaces a voter's whole selection, which is how WhatsApp sends votes.
func (s *Store) SetPollVote(ctx context.Context, chat, poll, voter string, hashes []string, ts time.Time) error {
	opts, _ := json.Marshal(hashes)
	_, err := s.q().ExecContext(ctx, `INSERT INTO mcp_poll_votes (chat_jid, poll_id, voter_jid, options, timestamp) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT DO UPDATE SET options = excluded.options, timestamp = excluded.timestamp WHERE excluded.timestamp >= timestamp`,
		chat, poll, voter, string(opts), ts.Unix())
	return err
}

func (s *Store) TouchChat(ctx context.Context, jid string, isGroup bool, last time.Time) error {
	_, err := s.q().ExecContext(ctx, `
		INSERT INTO mcp_chats (jid, is_group, last_message_at) VALUES (?, ?, ?)
		ON CONFLICT (jid) DO UPDATE SET last_message_at = MAX(last_message_at, excluded.last_message_at)`,
		jid, isGroup, last.Unix())
	return err
}

func (s *Store) SetChatName(ctx context.Context, jid string, isGroup bool, name string) error {
	if name == "" {
		return nil
	}
	_, err := s.q().ExecContext(ctx, `
		INSERT INTO mcp_chats (jid, is_group, name) VALUES (?, ?, ?)
		ON CONFLICT (jid) DO UPDATE SET name = excluded.name WHERE name <> excluded.name`, jid, isGroup, name)
	return err
}

func (s *Store) SetWireJID(ctx context.Context, jid, wire string) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_chats SET wire_jid = ?1 WHERE jid = ?2 AND wire_jid <> ?1`, wire, jid)
	return err
}

func (s *Store) SetUnread(ctx context.Context, jid string, n int) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_chats SET unread = ?1 WHERE jid = ?2 AND unread <> ?1`, n, jid)
	return err
}

func (s *Store) AddUnread(ctx context.Context, jid string) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_chats SET unread = unread + 1 WHERE jid = ?`, jid)
	return err
}

// ReadUpTo lowers the unread count to what arrived after ts. It never raises it.
func (s *Store) ReadUpTo(ctx context.Context, jid string, ts time.Time) error {
	_, err := s.q().ExecContext(ctx, `UPDATE mcp_chats SET unread = MIN(unread,
		(SELECT COUNT(*) FROM mcp_messages WHERE chat_jid = ?1 AND NOT from_me AND timestamp > ?2)) WHERE jid = ?1 AND unread > 0`,
		jid, ts.Unix())
	return err
}

func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	_, err := s.q().ExecContext(ctx, `INSERT INTO mcp_meta (key, value) VALUES (?, ?)
		ON CONFLICT (key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}

// --- reads ---

func (s *Store) Meta(ctx context.Context, key string) string {
	var v string
	_ = s.q().QueryRowContext(ctx, `SELECT value FROM mcp_meta WHERE key = ?`, key).Scan(&v)
	return v
}

// Account returns the paired account JID, or "" when no device is linked.
func (s *Store) Account(ctx context.Context) string {
	var jid string
	_ = s.db.QueryRowContext(ctx, `SELECT jid FROM whatsmeow_device LIMIT 1`).Scan(&jid)
	return jid
}

type ChatRow struct {
	JID, Name, folded string
	IsGroup           bool
	LastMessageAt     time.Time
	MessageCount      int
	Unread            int
	Pinned, Archived  bool
	MutedUntil        int64 // unix seconds, -1 forever, 0 not muted
}

// Snapshot is the chat list and every known name, rebuilt only when the file changes.
type Snapshot struct {
	Names  map[string]string // jid (phone number or LID) -> display name
	PN     map[string]string // LID -> phone-number JID
	Chats  []*ChatRow        // most recently active first
	ByID   map[string]*ChatRow
	folded map[string]string // jid -> folded name, for the name search
}

func (s *Store) Snapshot(ctx context.Context) (*Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watch == nil {
		c, err := s.db.Conn(context.Background())
		if err != nil {
			return nil, err
		}
		s.watch = c
	}
	var v int64
	if err := s.watch.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&v); err != nil {
		if !errors.Is(err, context.Canceled) {
			s.watch.Close()
			s.watch = nil
		}
		return nil, err
	}
	if s.snapshot != nil && v == s.version {
		return s.snapshot, nil
	}
	snap, err := s.load(ctx)
	if err != nil {
		return nil, err
	}
	s.snapshot, s.version = snap, v
	return snap, nil
}

// each runs a query and calls fn per row. Errors mean "no rows" on purpose where the
// caller ignores them: the whatsmeow tables may not exist yet.
func (s *Store) each(ctx context.Context, q string, args []any, fn func(scan func(...any) error) error) error {
	rows, err := s.q().QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows.Scan); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *Store) load(ctx context.Context) (*Snapshot, error) {
	sn := &Snapshot{Names: map[string]string{}, PN: map[string]string{}, ByID: map[string]*ChatRow{}, folded: map[string]string{}}
	names := sn.Names
	pairs := func(q string, fn func(a, b string)) {
		_ = s.each(ctx, q, nil, func(scan func(...any) error) error {
			var a, b string
			if scan(&a, &b) == nil {
				fn(a, b)
			}
			return nil
		})
	}
	// Address book first, then chat names (group subjects always win), then the
	// profile name people message with.
	pairs(`SELECT their_jid, COALESCE(NULLIF(full_name, ''), NULLIF(first_name, ''),
		NULLIF(business_name, ''), NULLIF(push_name, ''), '') FROM whatsmeow_contacts`, func(jid, name string) {
		if name != "" {
			names[jid] = name
		}
	})
	// The same person can be known by phone-number JID and by LID; mirror the name.
	pairs(`SELECT lid, pn FROM whatsmeow_lid_map`, func(lid, pn string) {
		lid, pn = lid+"@lid", pn+"@s.whatsapp.net"
		sn.PN[lid] = pn
	})
	mirror := func() {
		for lid, pn := range sn.PN {
			if names[pn] == "" && names[lid] != "" {
				names[pn] = names[lid]
			} else if names[lid] == "" && names[pn] != "" {
				names[lid] = names[pn]
			}
		}
	}
	mirror()
	fill := func(jid, name string) {
		if names[jid] == "" {
			names[jid] = name
		}
	}
	err := s.each(ctx, `
		SELECT c.jid, c.name, c.is_group, c.last_message_at, c.unread, COALESCE(n.n, 0)
		FROM mcp_chats c LEFT JOIN (SELECT chat_jid, COUNT(*) n FROM mcp_messages GROUP BY chat_jid) n ON n.chat_jid = c.jid
		ORDER BY c.last_message_at DESC`, nil, func(scan func(...any) error) error {
		c := &ChatRow{}
		var ts int64
		if err := scan(&c.JID, &c.Name, &c.IsGroup, &ts, &c.Unread, &c.MessageCount); err != nil {
			return err
		}
		if ts > 0 {
			c.LastMessageAt = time.Unix(ts, 0)
		}
		if c.Name != "" {
			if c.IsGroup {
				names[c.JID] = c.Name
			} else {
				fill(c.JID, c.Name)
			}
		}
		sn.Chats = append(sn.Chats, c)
		sn.ByID[c.JID] = c
		return nil
	})
	if err != nil {
		return nil, err
	}
	// SQLite takes push_name from the row with MAX(timestamp): the latest one.
	pairs(`SELECT sender_jid, push_name FROM (SELECT sender_jid, push_name, MAX(timestamp) FROM mcp_messages
		WHERE push_name <> '' AND NOT from_me GROUP BY sender_jid)`, fill)
	mirror()
	_ = s.each(ctx, `SELECT chat_jid, pinned, archived, muted_until FROM whatsmeow_chat_settings`, nil, func(scan func(...any) error) error {
		var jid string
		var pinned, archived bool
		var muted int64
		if scan(&jid, &pinned, &archived, &muted) != nil {
			return nil
		}
		c := sn.ByID[jid]
		if c == nil {
			c = sn.ByID[sn.PN[jid]]
		}
		if c != nil {
			c.Pinned, c.Archived, c.MutedUntil = pinned, archived, muted
		}
		return nil
	})
	for _, c := range sn.Chats {
		c.Name = names[c.JID]
		c.folded = fold(c.Name)
	}
	for jid, name := range names {
		sn.folded[jid] = fold(name)
	}
	return sn, nil
}

// name is how a person is shown: their name, or their number.
func (sn *Snapshot) name(jid, push string) string {
	if n := sn.Names[jid]; n != "" {
		return n
	}
	if push != "" {
		return push
	}
	user, server, _ := strings.Cut(jid, "@")
	if server == "lid" {
		return "unknown contact " + user
	}
	return "+" + user
}

type MessageRow struct {
	rowid                                                    int64
	ChatJID, ID, SenderJID, Kind, Text, PushName, QuotedText string
	QuotedID, FileName, Transcript                           string
	Size                                                     int64
	Seconds, Status                                          int
	FromMe, Edited, Deleted, HasMedia, Starred               bool
	Timestamp                                                time.Time
}

const messageCols = `m.rowid, m.chat_jid, m.id, m.sender_jid, m.from_me, m.timestamp, m.kind, m.text, m.push_name, m.edited, m.deleted,
	m.quoted_id, COALESCE(q.text, ''), m.raw IS NOT NULL, m.file_name, m.size, m.seconds, m.transcript, m.status, m.starred`

const messageFrom = ` FROM mcp_messages m
	LEFT JOIN mcp_messages q ON q.chat_jid = m.chat_jid AND q.id = m.quoted_id AND m.quoted_id <> '' `

func (s *Store) messages(ctx context.Context, tail string, args ...any) ([]*MessageRow, error) {
	var out []*MessageRow
	err := s.each(ctx, `SELECT `+messageCols+messageFrom+tail, args, func(scan func(...any) error) error {
		m := &MessageRow{}
		var ts int64
		if err := scan(&m.rowid, &m.ChatJID, &m.ID, &m.SenderJID, &m.FromMe, &ts, &m.Kind, &m.Text, &m.PushName, &m.Edited, &m.Deleted,
			&m.QuotedID, &m.QuotedText, &m.HasMedia, &m.FileName, &m.Size, &m.Seconds, &m.Transcript, &m.Status, &m.Starred); err != nil {
			return err
		}
		m.Timestamp = time.Unix(ts, 0)
		out = append(out, m)
		return nil
	})
	return out, err
}

// Page selects messages of one chat. Zero values mean "no bound".
type Page struct {
	Limit        int
	Before       *MessageRow // strictly older than this message
	After        *MessageRow // strictly newer than this message
	Since, Until int64       // unix seconds, inclusive
}

// Page returns messages oldest first, and whether more exist beyond the limit. It takes
// the newest ones, except after a cursor or a start date alone, where it reads forward.
func (s *Store) Page(ctx context.Context, chat string, p Page) ([]*MessageRow, bool, error) {
	where, args := `WHERE m.chat_jid = ?`, []any{chat}
	if p.Before != nil {
		where += ` AND (m.timestamp, m.rowid) < (?, ?)`
		args = append(args, p.Before.Timestamp.Unix(), p.Before.rowid)
	}
	if p.After != nil {
		where += ` AND (m.timestamp, m.rowid) > (?, ?)`
		args = append(args, p.After.Timestamp.Unix(), p.After.rowid)
	}
	if p.Since != 0 {
		where += ` AND m.timestamp >= ?`
		args = append(args, p.Since)
	}
	if p.Until != 0 {
		where += ` AND m.timestamp <= ?`
		args = append(args, p.Until)
	}
	forward := p.Before == nil && p.Until == 0 && (p.After != nil || p.Since != 0)
	dir := "DESC"
	if forward {
		dir = "ASC"
	}
	out, err := s.messages(ctx, where+fmt.Sprintf(` ORDER BY m.timestamp %s, m.rowid %s LIMIT ?`, dir, dir), append(args, p.Limit+1)...)
	if err != nil {
		return nil, false, err
	}
	more := len(out) > p.Limit
	if more {
		out = out[:p.Limit]
	}
	if !forward {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out, more, nil
}

func (s *Store) Message(ctx context.Context, chat, id string) (*MessageRow, error) {
	rows, err := s.messages(ctx, `WHERE m.chat_jid = ? AND m.id = ?`, chat, id)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("unknown message %q in chat %q", id, chat)
	}
	return rows[0], nil
}

func (s *Store) Exists(ctx context.Context, chat, id string) bool {
	var one int
	return s.q().QueryRowContext(ctx, `SELECT 1 FROM mcp_messages WHERE chat_jid = ? AND id = ?`, chat, id).Scan(&one) == nil
}

// Search describes a search across the archive.
type Search struct {
	Terms         []string // folded; every one must appear
	Chat          string
	Senders       []string
	FromMe        *bool
	Kinds         []string
	Starred       bool
	Since, Until  int64
	Limit, Offset int
}

func (s *Store) Search(ctx context.Context, f Search) ([]*MessageRow, bool, error) {
	where, args := `WHERE NOT m.deleted`, []any{}
	add := func(cond string, a ...any) { where += " AND " + cond; args = append(args, a...) }
	in := func(col string, vals []string) {
		marks := make([]string, len(vals))
		for i, v := range vals {
			marks[i] = "?"
			args = append(args, v)
		}
		where += " AND " + col + " IN (" + strings.Join(marks, ",") + ")"
	}
	if f.Chat != "" {
		add(`m.chat_jid = ?`, f.Chat)
	}
	if f.Since != 0 {
		add(`m.timestamp >= ?`, f.Since)
	}
	if f.Until != 0 {
		add(`m.timestamp <= ?`, f.Until)
	}
	if f.FromMe != nil {
		add(`m.from_me = ?`, *f.FromMe)
	}
	if f.Senders != nil {
		in(`m.sender_jid`, f.Senders)
	}
	if len(f.Kinds) > 0 {
		in(`m.kind`, f.Kinds)
	}
	if f.Starred {
		add(`m.starred`)
	}
	for _, t := range f.Terms {
		// Rows from an older binary have no folded text yet.
		add(`(instr(COALESCE(m.folded, fold(m.text)), ?) OR (m.transcript <> '' AND instr(fold(m.transcript), ?)))`, t, t)
	}
	out, err := s.messages(ctx, where+` ORDER BY m.timestamp DESC, m.rowid DESC LIMIT ? OFFSET ?`, append(args, f.Limit+1, f.Offset)...)
	if err != nil {
		return nil, false, err
	}
	if len(out) > f.Limit {
		return out[:f.Limit], true, nil
	}
	return out, false, nil
}

type Reaction struct{ MessageID, SenderJID, Emoji string }

type PollVote struct {
	PollID, VoterJID string
	Hashes           []string
}

func idList(chat string, rows []*MessageRow, keep func(*MessageRow) bool) (string, []any) {
	args, marks := []any{chat}, []string{}
	for _, m := range rows {
		if m.ChatJID == chat && keep(m) {
			args, marks = append(args, m.ID), append(marks, "?")
		}
	}
	return strings.Join(marks, ","), args
}

func (s *Store) Reactions(ctx context.Context, chat string, rows []*MessageRow) (map[string][]Reaction, error) {
	marks, args := idList(chat, rows, func(m *MessageRow) bool { return true })
	out := map[string][]Reaction{}
	err := s.each(ctx, `SELECT message_id, sender_jid, emoji FROM mcp_reactions WHERE chat_jid = ? AND message_id IN (`+marks+`) ORDER BY timestamp`,
		args, func(scan func(...any) error) error {
			var r Reaction
			if err := scan(&r.MessageID, &r.SenderJID, &r.Emoji); err != nil {
				return err
			}
			out[r.MessageID] = append(out[r.MessageID], r)
			return nil
		})
	return out, err
}

func (s *Store) PollVotes(ctx context.Context, chat string, rows []*MessageRow) (map[string][]PollVote, error) {
	marks, args := idList(chat, rows, func(m *MessageRow) bool { return m.Kind == "poll" })
	if marks == "" {
		return nil, nil
	}
	out := map[string][]PollVote{}
	err := s.each(ctx, `SELECT poll_id, voter_jid, options FROM mcp_poll_votes WHERE chat_jid = ? AND poll_id IN (`+marks+`) ORDER BY timestamp`,
		args, func(scan func(...any) error) error {
			var v PollVote
			var opts string
			if err := scan(&v.PollID, &v.VoterJID, &opts); err != nil {
				return err
			}
			_ = json.Unmarshal([]byte(opts), &v.Hashes)
			out[v.PollID] = append(out[v.PollID], v)
			return nil
		})
	return out, err
}

// Raw returns the stored media message of one chat message; raw is nil when it has no
// downloadable media (or was archived before media support).
func (s *Store) Raw(ctx context.Context, chat, id string) (kind string, raw []byte, err error) {
	err = s.q().QueryRowContext(ctx, `SELECT kind, raw FROM mcp_messages WHERE chat_jid = ? AND id = ?`, chat, id).Scan(&kind, &raw)
	return
}

func (s *Store) WireJID(ctx context.Context, chat string) string {
	var w string
	_ = s.q().QueryRowContext(ctx, `SELECT wire_jid FROM mcp_chats WHERE jid = ?`, chat).Scan(&w)
	if w == "" {
		return chat
	}
	return w
}

type Stats struct {
	Chats, Messages int
	Oldest, Newest  time.Time
}

func (s *Store) Stats(ctx context.Context) (st Stats) {
	var oldest, newest sql.NullInt64
	_ = s.db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM mcp_chats), (SELECT COUNT(*) FROM mcp_messages),
		(SELECT MIN(timestamp) FROM mcp_messages), (SELECT MAX(timestamp) FROM mcp_messages)`).Scan(&st.Chats, &st.Messages, &oldest, &newest)
	if oldest.Valid {
		st.Oldest, st.Newest = time.Unix(oldest.Int64, 0), time.Unix(newest.Int64, 0)
	}
	return st
}
