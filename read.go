package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Tools that read the archive. They work the same in the owner and in the readers.

func clamp(n, def, most int) int {
	if n <= 0 {
		return def
	}
	return min(n, most)
}

var ageRE = regexp.MustCompile(`^(\d{1,5})\s*(m|min|h|d|w)$`)

// parseTime reads a date, a date-time or an age ("7d") as unix seconds; 0 when empty.
// A bare date used as an end covers that whole day.
func parseTime(s string, end bool) (int64, error) {
	s = strings.TrimSpace(s)
	now := time.Now()
	day := func(t time.Time) int64 {
		if end {
			return t.AddDate(0, 0, 1).Unix() - 1
		}
		return t.Unix()
	}
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.Local)
	switch strings.ToLower(s) {
	case "":
		return 0, nil
	case "now":
		return now.Unix(), nil
	case "today":
		return day(today), nil
	case "yesterday":
		return day(today.AddDate(0, 0, -1)), nil
	}
	if m := ageRE.FindStringSubmatch(strings.ToLower(s)); m != nil {
		n, _ := strconv.Atoi(m[1])
		unit := map[string]time.Duration{"m": time.Minute, "min": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour}[m[2]]
		return now.Add(-time.Duration(n) * unit).Unix(), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.Unix(), nil
	}
	for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02 15:04:05", "2006-01-02 15:04"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.Unix(), nil
		}
	}
	if t, err := time.ParseInLocation(time.DateOnly, s, time.Local); err == nil {
		return day(t), nil
	}
	return 0, fmt.Errorf("cannot read the date %q: use 2026-12-01, 2026-12-01T18:30, or an age such as 24h or 7d", s)
}

func parsePeriod(since, until string) (from, to int64, err error) {
	if from, err = parseTime(since, false); err != nil {
		return
	}
	if to, err = parseTime(until, true); err != nil {
		return
	}
	if from != 0 && to != 0 && from > to {
		err = errors.New("since is later than until")
	}
	return
}

// --- rendering ---

type MessageOut struct {
	ID         string         `json:"id"`
	Date       string         `json:"date"`
	Author     string         `json:"author"`
	FromMe     bool           `json:"from_me"`
	Direction  string         `json:"direction" jsonschema:"sent (by the user) or received"`
	Type       string         `json:"type"`
	Text       string         `json:"text"`
	ReplyTo    string         `json:"reply_to,omitempty" jsonschema:"start of the message this one quotes"`
	ReplyToID  string         `json:"reply_to_id,omitempty"`
	Media      bool           `json:"media,omitempty" jsonschema:"true when whatsapp_get_media can open this message"`
	FileName   string         `json:"file_name,omitempty"`
	Seconds    int            `json:"seconds,omitempty" jsonschema:"length of audio or video"`
	Transcript string         `json:"transcript,omitempty" jsonschema:"transcript of the audio, if it was already transcribed"`
	Status     string         `json:"status,omitempty" jsonschema:"for sent messages, if known: sent, delivered, read or played"`
	Reactions  []string       `json:"reactions,omitempty" jsonschema:"emoji and who reacted"`
	Votes      map[string]any `json:"poll_votes,omitempty" jsonschema:"who voted for each option, from votes received while linked"`
	Mentions   []string       `json:"mentions,omitempty" jsonschema:"who the @numbers in the text are"`
	Starred    bool           `json:"starred,omitempty"`
	Edited     bool           `json:"edited,omitempty"`
	Deleted    bool           `json:"deleted,omitempty"`
}

func shorten(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}

func (a *App) author(sn *Snapshot, m *MessageRow) string {
	if m.FromMe {
		return "me"
	}
	return sn.name(m.SenderJID, m.PushName)
}

// render turns rows of one chat into output, with their reactions and votes.
func (a *App) render(ctx context.Context, st *Store, sn *Snapshot, chat string, rows []*MessageRow) ([]MessageOut, error) {
	out := make([]MessageOut, 0, len(rows))
	if len(rows) == 0 {
		return out, nil
	}
	reactions, err := st.Reactions(ctx, chat, rows)
	if err != nil {
		return nil, err
	}
	votes, err := st.PollVotes(ctx, chat, rows)
	if err != nil {
		return nil, err
	}
	me, _, _ := strings.Cut(st.Account(ctx), ":")
	who := func(jid string) string {
		if user, _, _ := strings.Cut(jid, "@"); me != "" && user == me {
			return "me"
		}
		return sn.name(jid, "")
	}
	for _, m := range rows {
		o := MessageOut{ID: m.ID, Date: m.Timestamp.Format(time.RFC3339), Author: a.author(sn, m), FromMe: m.FromMe, Direction: "received",
			Type: m.Kind, Text: m.Text, ReplyTo: shorten(m.QuotedText, 200), ReplyToID: m.QuotedID, Edited: m.Edited, Deleted: m.Deleted,
			Media: m.HasMedia, FileName: m.FileName, Seconds: m.Seconds, Transcript: m.Transcript, Starred: m.Starred}
		if m.FromMe {
			o.Direction = "sent"
			if m.Status > 0 && m.Status < len(statusNames) {
				o.Status = statusNames[m.Status]
			}
		}
		if m.HasMedia && m.Transcript == "" && (isAudio(m.Kind) || isVideo(m.Kind)) {
			// Made by an older version, which kept transcripts only as files.
			t, _ := os.ReadFile(a.transcriptPath(mediaKey(chat, m.ID)))
			o.Transcript = strings.TrimSpace(string(t))
		}
		for _, r := range reactions[m.ID] {
			o.Reactions = append(o.Reactions, r.Emoji+" "+who(r.SenderJID))
		}
		if vs := votes[m.ID]; len(vs) > 0 {
			o.Votes = map[string]any{}
			for _, opt := range pollOptions(m.Text) {
				names := []string{}
				for _, v := range vs {
					if slices.Contains(v.Hashes, pollHash(opt)) {
						names = append(names, who(v.VoterJID))
					}
				}
				o.Votes[opt] = names
			}
		}
		for _, x := range mentionRE.FindAllStringSubmatch(m.Text, -1) {
			for _, server := range []string{"@s.whatsapp.net", "@lid"} {
				if n := sn.Names[x[1]+server]; n != "" {
					o.Mentions = append(o.Mentions, x[0]+" = "+n)
					break
				}
			}
		}
		out = append(out, o)
	}
	return out, nil
}

// MessageHit is a message found outside the context of its chat.
type MessageHit struct {
	ChatID   string `json:"chat_id"`
	ChatName string `json:"chat_name"`
	MessageOut
}

func (a *App) hits(ctx context.Context, st *Store, sn *Snapshot, rows []*MessageRow) ([]MessageHit, error) {
	byChat := map[string][]*MessageRow{}
	for _, m := range rows {
		byChat[m.ChatJID] = append(byChat[m.ChatJID], m)
	}
	rendered := map[string]MessageOut{}
	for chat, ms := range byChat {
		out, err := a.render(ctx, st, sn, chat, ms)
		if err != nil {
			return nil, err
		}
		for _, o := range out {
			rendered[chat+"\n"+o.ID] = o
		}
	}
	hits := make([]MessageHit, 0, len(rows))
	for _, m := range rows {
		hits = append(hits, MessageHit{m.ChatJID, sn.name(m.ChatJID, ""), rendered[m.ChatJID+"\n"+m.ID]})
	}
	return hits, nil
}

// chatByID also accepts a phone number.
func chatByID(sn *Snapshot, id string) (*ChatRow, error) {
	if c := sn.ByID[strings.TrimSpace(id)]; c != nil {
		return c, nil
	}
	if jid, err := resolveChatJID(id); err == nil {
		if c := sn.ByID[jid.String()]; c != nil {
			return c, nil
		}
	}
	return nil, fmt.Errorf("unknown chat_id %q: get one from whatsapp_search_chats", id)
}

// --- whatsapp_get_recent_messages ---

type RecentIn struct {
	ChatID string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats"`
	Limit  int    `json:"limit,omitempty" jsonschema:"how many messages, default 20, max 200"`
	Before string `json:"before_message_id,omitempty" jsonschema:"only messages older than this one; use the first id of a page to get the previous page"`
	After  string `json:"after_message_id,omitempty" jsonschema:"only messages newer than this one"`
	Around string `json:"around_message_id,omitempty" jsonschema:"this message with those before and after it"`
	Since  string `json:"since,omitempty" jsonschema:"date (2026-12-01), date-time, or age such as 24h, 7d, 2w"`
	Until  string `json:"until,omitempty" jsonschema:"same formats; a date includes that whole day"`
}

type RecentOut struct {
	Chat     ChatOut      `json:"chat"`
	Order    string       `json:"order"`
	Messages []MessageOut `json:"messages"`
	HasOlder bool         `json:"has_older"`
	HasNewer bool         `json:"has_newer,omitempty"`
	Note     string       `json:"note"`
}

func (a *App) recentMessages(ctx context.Context, _ *mcp.CallToolRequest, in RecentIn) (*mcp.CallToolResult, RecentOut, error) {
	st, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, RecentOut{}, err
	}
	chat, err := chatByID(sn, in.ChatID)
	if err != nil {
		return nil, RecentOut{}, err
	}
	p := Page{Limit: clamp(in.Limit, 20, 200)}
	if p.Since, p.Until, err = parsePeriod(in.Since, in.Until); err != nil {
		return nil, RecentOut{}, err
	}
	out := RecentOut{Chat: chatOut(sn, chat), Order: "oldest_first", Note: dataNote}
	var rows []*MessageRow
	if in.Around != "" {
		m, err := st.Message(ctx, chat.JID, in.Around)
		if err != nil {
			return nil, RecentOut{}, err
		}
		half := max(1, (p.Limit-1)/2)
		older, moreOld, err := st.Page(ctx, chat.JID, Page{Limit: half, Before: m})
		if err != nil {
			return nil, RecentOut{}, err
		}
		newer, moreNew, err := st.Page(ctx, chat.JID, Page{Limit: half, After: m})
		if err != nil {
			return nil, RecentOut{}, err
		}
		rows = append(append(older, m), newer...)
		out.HasOlder, out.HasNewer = moreOld, moreNew
	} else {
		if in.Before != "" {
			if p.Before, err = st.Message(ctx, chat.JID, in.Before); err != nil {
				return nil, RecentOut{}, err
			}
		}
		if in.After != "" {
			if p.After, err = st.Message(ctx, chat.JID, in.After); err != nil {
				return nil, RecentOut{}, err
			}
		}
		var more bool
		if rows, more, err = st.Page(ctx, chat.JID, p); err != nil {
			return nil, RecentOut{}, err
		}
		if p.Before == nil && p.Until == 0 && (p.After != nil || p.Since != 0) {
			out.HasNewer = more // read forward from the start of the range
			out.HasOlder = true
		} else {
			out.HasOlder = more
		}
	}
	out.Messages, err = a.render(ctx, st, sn, chat.JID, rows)
	return nil, out, err
}

// --- whatsapp_list_chats ---

type ListIn struct {
	Unread     bool   `json:"unread,omitempty" jsonschema:"only chats with unread messages"`
	Unanswered bool   `json:"unanswered,omitempty" jsonschema:"only chats whose last message is not the user's"`
	Type       string `json:"type,omitempty" jsonschema:"direct or group; default both"`
	Archived   bool   `json:"include_archived,omitempty" jsonschema:"include archived chats"`
	Since      string `json:"since,omitempty" jsonschema:"active since: date, date-time, or age such as 24h, 7d"`
	Until      string `json:"until,omitempty" jsonschema:"last active before; same formats"`
	Limit      int    `json:"limit,omitempty" jsonschema:"default 20, max 100"`
	Offset     int    `json:"offset,omitempty" jsonschema:"skip this many, for the next page"`
}

type ChatListItem struct {
	ChatOut
	LastFrom string `json:"last_from,omitempty"`
	LastText string `json:"last_text,omitempty"`
}

type ListOut struct {
	Chats []ChatListItem `json:"chats"`
	More  bool           `json:"has_more"`
	Note  string         `json:"note"`
}

func (a *App) listChats(ctx context.Context, _ *mcp.CallToolRequest, in ListIn) (*mcp.CallToolResult, ListOut, error) {
	out := ListOut{Chats: []ChatListItem{}, Note: dataNote}
	st, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, out, err
	}
	from, to, err := parsePeriod(in.Since, in.Until)
	if err != nil {
		return nil, out, err
	}
	if in.Type != "" && in.Type != "direct" && in.Type != "group" {
		return nil, out, errors.New("type must be direct or group")
	}
	if in.Unread {
		out.Note += " Unread counts start with version 0.2 of this server."
	}
	limit, skip := clamp(in.Limit, 20, 100), max(0, in.Offset)
	for _, c := range sn.Chats {
		at := c.LastMessageAt.Unix()
		if (in.Unread && c.Unread == 0) || (c.Archived && !in.Archived) || (in.Type != "" && c.IsGroup != (in.Type == "group")) ||
			(from != 0 && at < from) || (to != 0 && at > to) {
			continue
		}
		rows, _, err := st.Page(ctx, c.JID, Page{Limit: 1})
		if err != nil {
			return nil, out, err
		}
		if in.Unanswered && (len(rows) == 0 || rows[0].FromMe) {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		if len(out.Chats) == limit {
			out.More = true
			break
		}
		item := ChatListItem{ChatOut: chatOut(sn, c)}
		if len(rows) > 0 {
			m := rows[0]
			item.LastFrom, item.LastText = a.author(sn, m), shorten(preview(m), 160)
		}
		out.Chats = append(out.Chats, item)
	}
	return nil, out, nil
}

// preview is a message in one line of text.
func preview(m *MessageRow) string {
	text := m.Text
	if text == "" {
		text = m.Transcript
	}
	if text == "" {
		text = m.FileName
	}
	switch {
	case m.Deleted:
		return "[deleted]"
	case m.Kind == "text":
		return text
	case text == "":
		return "[" + m.Kind + "]"
	}
	return "[" + m.Kind + "] " + text
}

// --- whatsapp_search_messages ---

type SearchMessagesIn struct {
	Query   string   `json:"query,omitempty" jsonschema:"words that must all appear; put a phrase in double quotes"`
	ChatID  string   `json:"chat_id,omitempty" jsonschema:"only this chat"`
	From    string   `json:"from,omitempty" jsonschema:"author: me, others, or a person's name or number"`
	Types   []string `json:"types,omitempty" jsonschema:"text, image, video, gif, video_note, voice, audio, document, sticker, location, live_location, contact, poll, event, group_invite, call"`
	Starred bool     `json:"starred,omitempty"`
	Since   string   `json:"since,omitempty" jsonschema:"date (2026-12-01), date-time, or age such as 24h, 7d, 2w"`
	Until   string   `json:"until,omitempty" jsonschema:"same formats; a date includes that whole day"`
	Limit   int      `json:"limit,omitempty" jsonschema:"default 30, max 200"`
	Offset  int      `json:"offset,omitempty" jsonschema:"skip this many, for the next page"`
}

type SearchMessagesOut struct {
	Messages []MessageHit `json:"messages"`
	More     bool         `json:"has_more"`
	Note     string       `json:"note"`
}

// searchTerms splits a query into folded words, keeping "quoted phrases" whole.
func searchTerms(q string) []string {
	var out []string
	for i, part := range strings.Split(fold(q), `"`) {
		if i%2 == 1 {
			if part = strings.TrimSpace(part); part != "" {
				out = append(out, part)
			}
			continue
		}
		out = append(out, strings.Fields(part)...)
	}
	return out
}

func (a *App) searchMessages(ctx context.Context, _ *mcp.CallToolRequest, in SearchMessagesIn) (*mcp.CallToolResult, SearchMessagesOut, error) {
	out := SearchMessagesOut{Messages: []MessageHit{}, Note: dataNote}
	st, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, out, err
	}
	f := Search{Terms: searchTerms(in.Query), Kinds: in.Types, Starred: in.Starred, Limit: clamp(in.Limit, 30, 200), Offset: max(0, in.Offset)}
	if f.Since, f.Until, err = parsePeriod(in.Since, in.Until); err != nil {
		return nil, out, err
	}
	if in.ChatID != "" {
		c, err := chatByID(sn, in.ChatID)
		if err != nil {
			return nil, out, err
		}
		f.Chat = c.JID
	}
	yes, no := true, false
	switch from := strings.TrimSpace(in.From); strings.ToLower(from) {
	case "":
	case "me":
		f.FromMe = &yes
	case "others":
		f.FromMe = &no
	default:
		words, phone, err := nameQuery(from)
		if err != nil {
			return nil, out, err
		}
		f.Senders = []string{}
		for jid, folded := range sn.folded {
			if !strings.HasSuffix(jid, "@g.us") && matches(folded, jid, words, phone) {
				f.Senders = append(f.Senders, jid)
			}
		}
		if phone != "" {
			f.Senders = append(f.Senders, phone+"@s.whatsapp.net")
		}
		if len(f.Senders) == 0 {
			return nil, out, fmt.Errorf("nobody is called %q; try whatsapp_search_contacts", from)
		}
		if len(f.Senders) > 500 {
			return nil, out, fmt.Errorf("too many people match %q; use a longer name", from)
		}
		f.FromMe = &no
	}
	rows, more, err := st.Search(ctx, f)
	if err != nil {
		return nil, out, err
	}
	out.More = more
	if out.Messages, err = a.hits(ctx, st, sn, rows); err != nil {
		return nil, out, err
	}
	if len(rows) == 0 && len(f.Terms) > 0 {
		out.Note = "Nothing found in the archive. Audios are only searchable once transcribed (whatsapp_transcribe_audios), and older messages may still be on the phone (whatsapp_request_history)."
	}
	return nil, out, nil
}

// --- whatsapp_search_contacts ---

type ContactHit struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Phone   string `json:"phone,omitempty"`
	HasChat bool   `json:"has_chat"`
}

type ContactsOut struct {
	Contacts []ContactHit `json:"contacts"`
	Note     string       `json:"note,omitempty"`
}

func (a *App) searchContacts(ctx context.Context, _ *mcp.CallToolRequest, in SearchIn) (*mcp.CallToolResult, ContactsOut, error) {
	out := ContactsOut{Contacts: []ContactHit{}}
	_, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, out, err
	}
	words, phone, err := nameQuery(in.Query)
	if err != nil {
		return nil, out, err
	}
	for jid, folded := range sn.folded {
		// A LID whose number is known is the same person listed twice.
		if strings.HasSuffix(jid, "@g.us") || sn.PN[jid] != "" || !matches(folded, jid, words, phone) {
			continue
		}
		h := ContactHit{ID: jid, Name: sn.Names[jid], HasChat: sn.ByID[jid] != nil}
		if user, ok := strings.CutSuffix(jid, "@s.whatsapp.net"); ok {
			h.Phone = "+" + user
		}
		out.Contacts = append(out.Contacts, h)
	}
	sort.Slice(out.Contacts, func(i, j int) bool {
		x, y := out.Contacts[i], out.Contacts[j]
		if x.HasChat != y.HasChat {
			return x.HasChat
		}
		if x.Name != y.Name {
			return x.Name < y.Name
		}
		return x.ID < y.ID
	})
	if n := len(out.Contacts); n > 50 {
		out.Contacts = out.Contacts[:50]
		out.Note = fmt.Sprintf("%d people match; showing 50.", n)
	} else if n == 0 {
		out.Note = "Nobody matches in the synced address book."
	}
	return nil, out, nil
}

// --- whatsapp_get_stats ---

type StatsIn struct {
	ChatID string `json:"chat_id,omitempty" jsonschema:"only this chat; default all"`
	Since  string `json:"since,omitempty" jsonschema:"date (2026-12-01), date-time, or age such as 24h, 7d, 2w"`
	Until  string `json:"until,omitempty" jsonschema:"same formats; a date includes that whole day"`
}

type Count struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

type StatsOut struct {
	Total    int     `json:"total"`
	Sent     int     `json:"sent"`
	Received int     `json:"received"`
	ByType   []Count `json:"by_type"`
	Top      []Count `json:"top" jsonschema:"most active people (one chat) or chats (all)"`
	ByPeriod []Count `json:"by_period" jsonschema:"by day up to about three months, else by month"`
	BusyHour []Count `json:"busiest_hours"`
}

func (a *App) stats(ctx context.Context, _ *mcp.CallToolRequest, in StatsIn) (*mcp.CallToolResult, StatsOut, error) {
	out := StatsOut{ByType: []Count{}, Top: []Count{}, ByPeriod: []Count{}, BusyHour: []Count{}}
	st, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, out, err
	}
	from, to, err := parsePeriod(in.Since, in.Until)
	if err != nil {
		return nil, out, err
	}
	where, args := ` FROM mcp_messages WHERE timestamp >= ?`, []any{from}
	if to != 0 {
		where, args = where+` AND timestamp <= ?`, append(args, to)
	}
	top := "chat_jid"
	if in.ChatID != "" {
		c, err := chatByID(sn, in.ChatID)
		if err != nil {
			return nil, out, err
		}
		where, args = where+` AND chat_jid = ?`, append(args, c.JID)
		top = "CASE WHEN from_me THEN 'me' ELSE sender_jid END"
	}
	var first, last int64
	if err := st.db.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(from_me), 0), COALESCE(MIN(timestamp), 0), COALESCE(MAX(timestamp), 0)`+where, args...).
		Scan(&out.Total, &out.Sent, &first, &last); err != nil {
		return nil, out, err
	}
	out.Received = out.Total - out.Sent
	group := func(dst *[]Count, expr, order string, name func(string) string) error {
		return st.each(ctx, `SELECT `+expr+` k, COUNT(*) n`+where+` GROUP BY k ORDER BY `+order, args, func(scan func(...any) error) error {
			var c Count
			if err := scan(&c.Name, &c.Count); err != nil {
				return err
			}
			c.Name = name(c.Name)
			*dst = append(*dst, c)
			return nil
		})
	}
	same := func(s string) string { return s }
	period := "%Y-%m-%d"
	if last-first > 95*24*3600 {
		period = "%Y-%m"
	}
	err = errors.Join(
		group(&out.ByType, "kind", "n DESC", same),
		group(&out.Top, top, "n DESC LIMIT 20", func(jid string) string {
			if jid == "me" {
				return "me"
			}
			return sn.name(jid, "")
		}),
		group(&out.ByPeriod, "strftime('"+period+"', timestamp, 'unixepoch', 'localtime')", "k", same),
		group(&out.BusyHour, "strftime('%H:00', timestamp, 'unixepoch', 'localtime')", "n DESC LIMIT 5", same))
	return nil, out, err
}

// --- whatsapp_wait_for_message ---

type WaitIn struct {
	ChatID  string `json:"chat_id,omitempty" jsonschema:"only this chat; default any"`
	Seconds int    `json:"seconds,omitempty" jsonschema:"how long to wait, default 45, max 50"`
}

type WaitOut struct {
	Received bool         `json:"received"`
	Messages []MessageHit `json:"messages"`
	Note     string       `json:"note"`
}

func (a *App) waitForMessage(ctx context.Context, _ *mcp.CallToolRequest, in WaitIn) (*mcp.CallToolResult, WaitOut, error) {
	out := WaitOut{Messages: []MessageHit{}, Note: dataNote}
	st, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, out, err
	}
	where, args := `WHERE m.rowid > ? AND NOT m.from_me AND m.timestamp >= ?`, []any{0, time.Now().Add(-time.Minute).Unix()}
	if in.ChatID != "" {
		c, err := chatByID(sn, in.ChatID)
		if err != nil {
			return nil, out, err
		}
		where, args = where+` AND m.chat_jid = ?`, append(args, c.JID)
	}
	var last int64
	if err := st.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(rowid), 0) FROM mcp_messages`).Scan(&last); err != nil {
		return nil, out, err
	}
	args[0] = last
	deadline := time.After(time.Duration(clamp(in.Seconds, 45, 50)) * time.Second)
	for {
		select {
		case <-ctx.Done():
			return nil, out, ctx.Err()
		case <-deadline:
			out.Note = "Nothing arrived. Call again to keep waiting."
			return nil, out, nil
		case <-time.After(300 * time.Millisecond):
		}
		if st = a.ensure(ctx); st == nil { // this process may have become the owner
			return nil, out, errNotPaired
		}
		rows, err := st.messages(ctx, where+` ORDER BY m.timestamp, m.rowid LIMIT 20`, args...)
		if err != nil {
			return nil, out, err
		}
		if len(rows) > 0 {
			if sn, err = st.Snapshot(ctx); err != nil {
				return nil, out, err
			}
			out.Received = true
			out.Messages, err = a.hits(ctx, st, sn, rows)
			return nil, out, err
		}
	}
}

// --- whatsapp_export_chat ---

type ExportIn struct {
	ChatID    string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats"`
	Format    string `json:"format,omitempty" jsonschema:"markdown (default) or json"`
	Since     string `json:"since,omitempty" jsonschema:"date (2026-12-01), date-time, or age such as 24h, 7d, 2w"`
	Until     string `json:"until,omitempty" jsonschema:"same formats; a date includes that whole day"`
	Directory string `json:"directory,omitempty" jsonschema:"existing folder to save in; default the exports folder of this server"`
}

type ExportOut struct {
	Path     string `json:"path"`
	Messages int    `json:"messages"`
}

var unsafeName = regexp.MustCompile(`[^\p{L}\p{N}]+`)

func (a *App) exportChat(ctx context.Context, _ *mcp.CallToolRequest, in ExportIn) (*mcp.CallToolResult, ExportOut, error) {
	st, sn, err := a.snapshot(ctx)
	if err != nil {
		return nil, ExportOut{}, err
	}
	chat, err := chatByID(sn, in.ChatID)
	if err != nil {
		return nil, ExportOut{}, err
	}
	p := Page{Limit: 1 << 30}
	if p.Since, p.Until, err = parsePeriod(in.Since, in.Until); err != nil {
		return nil, ExportOut{}, err
	}
	ext := ".md"
	switch in.Format {
	case "", "markdown", "md":
	case "json":
		ext = ".json"
	default:
		return nil, ExportOut{}, errors.New("format must be markdown or json")
	}
	dir := in.Directory
	if dir == "" {
		dir = filepath.Join(a.dataDir, "exports")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, ExportOut{}, err
		}
	} else {
		if rest, ok := strings.CutPrefix(dir, "~/"); ok {
			home, _ := os.UserHomeDir()
			dir = filepath.Join(home, rest)
		}
		if info, err := os.Stat(dir); err != nil || !info.IsDir() || !filepath.IsAbs(dir) {
			return nil, ExportOut{}, fmt.Errorf("%s is not an existing folder", in.Directory)
		}
	}
	rows, _, err := st.Page(ctx, chat.JID, p)
	if err != nil {
		return nil, ExportOut{}, err
	}
	var msgs []MessageOut
	for part := range slices.Chunk(rows, 500) { // SQLite limits the ids in one query
		out, err := a.render(ctx, st, sn, chat.JID, part)
		if err != nil {
			return nil, ExportOut{}, err
		}
		msgs = append(msgs, out...)
	}
	info := chatOut(sn, chat)
	var data []byte
	if ext == ".json" {
		if data, err = json.MarshalIndent(map[string]any{"chat": info, "messages": msgs}, "", "  "); err != nil {
			return nil, ExportOut{}, err
		}
	} else {
		var b strings.Builder
		fmt.Fprintf(&b, "# %s\n", info.Name)
		day := ""
		for i, m := range msgs {
			at := rows[i].Timestamp
			if d := at.Format(time.DateOnly); d != day {
				day = d
				fmt.Fprintf(&b, "\n## %s\n\n", d)
			}
			fmt.Fprintf(&b, "**%s** %s: %s", m.Author, at.Format("15:04"), strings.ReplaceAll(preview(rows[i]), "\n", "\n  "))
			if m.Text != "" && m.Transcript != "" {
				b.WriteString(" (" + m.Transcript + ")")
			}
			if len(m.Reactions) > 0 {
				b.WriteString(" [" + strings.Join(m.Reactions, ", ") + "]")
			}
			b.WriteString("\n\n")
		}
		data = []byte(b.String())
	}
	name := strings.Trim(unsafeName.ReplaceAllString(info.Name, "-"), "-")
	if name == "" {
		name = "chat"
	}
	path := filepath.Join(dir, "whatsapp-"+shorten(name, 60)+"-"+time.Now().Format("20060102-150405")+ext)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, ExportOut{}, err
	}
	_, err = f.Write(data)
	return nil, ExportOut{Path: path, Messages: len(msgs)}, errors.Join(err, f.Close())
}
