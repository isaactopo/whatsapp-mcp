package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

const (
	joel      = "34600111222@s.whatsapp.net"
	joelMarti = "34600333444@s.whatsapp.net"
	joelGroup = "120363000000000001@g.us"
	nuria     = "34600555666@s.whatsapp.net"
	pushOnly  = "34600777888@s.whatsapp.net"
	agenda    = "34600999000@s.whatsapp.net"
)

// seed builds a fictitious archive. paired adds a fake linked device so a process
// will take the connection lock (tests run with WHATSAPP_MCP_OFFLINE, nothing dials out).
func seed(t *testing.T, paired bool) string {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	db, err := openDB(filepath.Join(dir, "whatsapp.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := &Store{db: db}
	container := sqlstore.NewWithDB(db, "sqlite3", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if paired {
		dev := container.NewDevice()
		dev.ID = &types.JID{User: "34600000000", Device: 1, Server: types.DefaultUserServer}
		sig := make([]byte, 64)
		dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{0}, AccountSignature: sig,
			AccountSignatureKey: make([]byte, 32), DeviceSignature: sig}
		if err := dev.Save(ctx); err != nil {
			t.Fatal(err)
		}
	}
	base := time.Date(2026, 11, 20, 9, 0, 0, 0, time.UTC)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(st.SetChatName(ctx, joel, false, "Joel"))
	must(st.SetChatName(ctx, joelMarti, false, "Joel Martí"))
	must(st.SetChatName(ctx, joelGroup, true, "Equip Joel i Anna"))
	must(st.SetChatName(ctx, nuria, false, "Núria"))
	for i := 0; i < 30; i++ {
		ts := base.Add(time.Duration(i) * time.Minute)
		m := &StoredMessage{ChatJID: joel, ID: fmt.Sprintf("MSG%02d", i), SenderJID: joel, Timestamp: ts,
			PushName: "Joel", Kind: "text", Text: fmt.Sprintf("Missatge %d: què et sembla l'últim canvi?", i)}
		if i%3 == 0 {
			m.FromMe, m.SenderJID = true, "34600000000@s.whatsapp.net"
		}
		must(st.TouchChat(ctx, joel, false, ts))
		must(st.UpsertMessage(ctx, m))
		must(st.UpsertMessage(ctx, m)) // second sync of the same message
	}
	// A direct chat with no chat name: known only by the profile name on its messages.
	must(st.TouchChat(ctx, pushOnly, false, base))
	must(st.UpsertMessage(ctx, &StoredMessage{ChatJID: pushOnly, ID: "P1", SenderJID: pushOnly, Timestamp: base,
		PushName: "Joana Perfil", Kind: "text", Text: "Hola"}))
	// Media: an image and a voice note, stored with their (fake) download payload.
	img, _ := proto.Marshal(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg")}})
	voice, _ := proto.Marshal(&waE2E.Message{AudioMessage: &waE2E.AudioMessage{Mimetype: proto.String("audio/ogg; codecs=opus"), PTT: proto.Bool(true)}})
	must(st.UpsertMessage(ctx, &StoredMessage{ChatJID: pushOnly, ID: "PIC1", SenderJID: pushOnly, Timestamp: base.Add(time.Minute), Kind: "image", Raw: img}))
	// History first delivered this one without payload; the re-sync must fill it in.
	must(st.UpsertMessage(ctx, &StoredMessage{ChatJID: pushOnly, ID: "VOICE1", SenderJID: pushOnly, Timestamp: base.Add(2 * time.Minute), Kind: "voice"}))
	must(st.UpsertMessage(ctx, &StoredMessage{ChatJID: pushOnly, ID: "VOICE1", SenderJID: pushOnly, Timestamp: base.Add(2 * time.Minute), Kind: "voice", Raw: voice}))
	if paired {
		// And one known only through the address book whatsmeow keeps.
		must(st.TouchChat(ctx, agenda, false, base))
		_, err := db.ExecContext(ctx, `INSERT INTO whatsmeow_contacts (our_jid, their_jid, full_name) VALUES (?, ?, ?)`,
			"34600000000:1@s.whatsapp.net", agenda, "Jordi Agenda")
		must(err)
	}
	must(st.TouchChat(ctx, joelGroup, true, base))
	must(st.UpsertMessage(ctx, &StoredMessage{ChatJID: joelGroup, ID: "G1", SenderJID: nuria, Timestamp: base, Kind: "image"}))
	return dir
}

func call[T any](t *testing.T, s *mcp.ClientSession, tool string, args map[string]any) T {
	t.Helper()
	res, err := s.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	if res.IsError {
		t.Fatalf("%s: tool error: %+v", tool, res.Content)
	}
	raw, _ := json.Marshal(res.StructuredContent)
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%s: %v", tool, err)
	}
	return out
}

func TestTools(t *testing.T) {
	ctx := context.Background()
	a := &App{dataDir: seed(t, false), log: zerolog.Nop()}
	defer a.release()
	ct, st := mcp.NewInMemoryTransports()
	if _, err := newMCPServer(a).Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	s, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	tools, err := s.ListTools(ctx, nil)
	if err != nil || len(tools.Tools) != 29 {
		t.Fatalf("want 29 tools, got %d %v", len(tools.Tools), err)
	}

	// Ambiguous name: all three Joel chats come back, with type, most recent first.
	found := call[SearchOut](t, s, "whatsapp_search_chats", map[string]any{"query": "joel"})
	if len(found.Chats) != 3 || found.Note == "" {
		t.Fatalf("want 3 Joel candidates and a note, got %+v", found)
	}
	if found.Chats[0].ID != joel || found.Chats[0].Type != "direct" || found.Chats[0].Name != "Joel" {
		t.Fatalf("first candidate: %+v", found.Chats[0])
	}
	types := map[string]string{}
	for _, c := range found.Chats {
		types[c.ID] = c.Type
	}
	if types[joelGroup] != "group" || types[joelMarti] != "direct" {
		t.Fatalf("types: %v", types)
	}
	// Accent-insensitive, unique match.
	if one := call[SearchOut](t, s, "whatsapp_search_chats", map[string]any{"query": "nuria"}); len(one.Chats) != 1 || one.Chats[0].Name != "Núria" {
		t.Fatalf("nuria: %+v", one)
	}

	// Names fall back to the profile name; the JID's server suffix is not searchable; a phone number is.
	if p := call[SearchOut](t, s, "whatsapp_search_chats", map[string]any{"query": "joana"}); len(p.Chats) != 1 || p.Chats[0].ID != pushOnly {
		t.Fatalf("push name: %+v", p)
	}
	if n := call[SearchOut](t, s, "whatsapp_search_chats", map[string]any{"query": "net"}); len(n.Chats) != 0 {
		t.Fatalf("server suffix matched: %+v", n)
	}
	if n := call[SearchOut](t, s, "whatsapp_search_chats", map[string]any{"query": "600555"}); len(n.Chats) != 1 {
		t.Fatalf("phone number: %+v", n)
	}

	// Default limit 20, oldest first, ending at the newest message; dedupe left 30 rows.
	rec := call[RecentOut](t, s, "whatsapp_get_recent_messages", map[string]any{"chat_id": joel})
	if len(rec.Messages) != 20 || !rec.HasOlder || rec.Chat.Messages != 30 {
		t.Fatalf("want 20 of 30 messages with older ones, got %d (archived %d, older %v)", len(rec.Messages), rec.Chat.Messages, rec.HasOlder)
	}
	if rec.Messages[0].ID != "MSG10" || rec.Messages[19].ID != "MSG29" {
		t.Fatalf("order: first %s last %s", rec.Messages[0].ID, rec.Messages[19].ID)
	}
	if m := rec.Messages[19]; m.Text != "Missatge 29: què et sembla l'últim canvi?" || m.Author != "Joel" || m.FromMe || m.Direction != "received" || m.Type != "text" || m.Date == "" {
		t.Fatalf("received message: %+v", m)
	}
	if m := rec.Messages[17]; !m.FromMe || m.Direction != "sent" || m.Author != "me" {
		t.Fatalf("sent message: %+v", m)
	}
	if five := call[RecentOut](t, s, "whatsapp_get_recent_messages", map[string]any{"chat_id": joel, "limit": 5}); len(five.Messages) != 5 || five.Messages[4].ID != "MSG29" {
		t.Fatalf("limit 5: %+v", five.Messages)
	}

	// Media already on disk: the image comes back as MCP image content plus its local path,
	// and a cached transcript shows up inline in the conversation.
	media := filepath.Join(a.dataDir, "media")
	if err := os.MkdirAll(media, 0o700); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(media, mediaKey(pushOnly, "PIC1")+".jpg"), []byte("\xff\xd8\xff\xd9"), 0o600)
	os.WriteFile(a.transcriptPath(mediaKey(pushOnly, "VOICE1")), []byte("Bon dia, canvia el títol.\n"), 0o600)
	res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_get_media", Arguments: map[string]any{"chat_id": pushOnly, "message_id": "PIC1"}})
	if err != nil || res.IsError || len(res.Content) != 2 {
		t.Fatalf("get_media image: %v %+v", err, res)
	}
	if ic, ok := res.Content[1].(*mcp.ImageContent); !ok || ic.MIMEType != "image/jpeg" || len(ic.Data) != 4 {
		t.Fatalf("image content: %+v", res.Content[1])
	}
	rawOut, _ := json.Marshal(res.StructuredContent)
	var mo MediaOut
	if json.Unmarshal(rawOut, &mo); mo.Status != "ready" || mo.Type != "image" || filepath.Ext(mo.Path) != ".jpg" {
		t.Fatalf("media out: %s", rawOut)
	}
	conv := call[RecentOut](t, s, "whatsapp_get_recent_messages", map[string]any{"chat_id": pushOnly})
	if len(conv.Messages) != 3 || conv.Messages[0].Media || !conv.Messages[1].Media ||
		!conv.Messages[2].Media || conv.Messages[2].Transcript != "Bon dia, canvia el títol." {
		t.Fatalf("media flags and transcript: %+v", conv.Messages)
	}
	if res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_get_media", Arguments: map[string]any{"chat_id": pushOnly, "message_id": "P1"}}); err != nil || !res.IsError {
		t.Fatalf("text message has no media: %v %+v", err, res)
	}

	// Unknown chat is a tool error, not a crash.
	if res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_get_recent_messages", Arguments: map[string]any{"chat_id": "nope"}}); err != nil || !res.IsError {
		t.Fatalf("unknown chat: %v %+v", err, res)
	}

	// No linked device: reader, and it must not sit on the lock (login needs it).
	if stt := call[StatusOut](t, s, "whatsapp_status", nil); stt.Paired || stt.Role != "reader" || stt.Messages != 34 || a.lock != nil {
		t.Fatalf("status: %+v lock=%v", stt, a.lock)
	}
}

// The send tool must refuse safely: validation errors, no live connection, and it must
// never store a message it could not deliver.
func TestSendGuardrails(t *testing.T) {
	t.Setenv("WHATSAPP_MCP_OFFLINE", "1")
	ctx := context.Background()
	a := &App{dataDir: seed(t, true), log: zerolog.Nop()} // owner, but offline (no dial-out)
	defer a.release()
	ct, st := mcp.NewInMemoryTransports()
	if _, err := newMCPServer(a).Connect(ctx, st, nil); err != nil {
		t.Fatal(err)
	}
	s, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Empty text is rejected.
	if res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_send_message", Arguments: map[string]any{"chat_id": joel, "text": "   "}}); err != nil || !res.IsError {
		t.Fatalf("empty text: %v %+v", err, res)
	}
	// Missing chat_id is rejected.
	if res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_send_message", Arguments: map[string]any{"text": "hola"}}); err != nil || !res.IsError {
		t.Fatalf("missing chat_id: %v %+v", err, res)
	}
	// A chat_id that is not a user or group chat is rejected.
	if res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_send_message", Arguments: map[string]any{"chat_id": "not a jid", "text": "hola"}}); err != nil || !res.IsError {
		t.Fatalf("bad chat_id: %v %+v", err, res)
	}
	// Owner but offline: refuses to send, does not crash.
	if res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_send_message", Arguments: map[string]any{"chat_id": joel, "text": "hola"}}); err != nil || !res.IsError {
		t.Fatalf("offline send: %v %+v", err, res)
	}
	// Nothing that could not be delivered may reach the archive.
	if rec := call[RecentOut](t, s, "whatsapp_get_recent_messages", map[string]any{"chat_id": joel, "limit": 200}); len(rec.Messages) != 30 || rec.Messages[29].Text == "hola" {
		t.Fatalf("undelivered message leaked into archive: %d messages", len(rec.Messages))
	}
}

// Two real processes on one data dir, speaking MCP over stdio.
func TestTwoProcesses(t *testing.T) {
	ctx := context.Background()
	bin := filepath.Join(t.TempDir(), "whatsapp-mcp")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dir := seed(t, true)
	start := func() *mcp.ClientSession {
		cmd := exec.Command(bin)
		cmd.Env = append(os.Environ(), "WHATSAPP_MCP_DATA_DIR="+dir, "WHATSAPP_MCP_OFFLINE=1")
		s, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first, second := start(), start()
	defer second.Close()

	s1 := call[StatusOut](t, first, "whatsapp_status", nil)
	s2 := call[StatusOut](t, second, "whatsapp_status", nil)
	if !s1.Paired || s1.Role != "owner" || s2.Role != "reader" || s2.Connection != "held_by_another_process" {
		t.Fatalf("roles: first %+v, second %+v", s1, s2)
	}
	if c := call[SearchOut](t, second, "whatsapp_search_chats", map[string]any{"query": "jordi"}); len(c.Chats) != 1 || c.Chats[0].Name != "Jordi Agenda" {
		t.Fatalf("address book name: %+v", c)
	}
	args := map[string]any{"chat_id": joel}
	m1, _ := json.Marshal(call[RecentOut](t, first, "whatsapp_get_recent_messages", args))
	m2, _ := json.Marshal(call[RecentOut](t, second, "whatsapp_get_recent_messages", args))
	if string(m1) != string(m2) {
		t.Fatalf("owner and reader disagree:\n%s\n%s", m1, m2)
	}

	// Closing the owner must not break the reader; its next call takes over the lock.
	first.Close()
	if after := call[StatusOut](t, second, "whatsapp_status", nil); after.Role != "owner" {
		t.Fatalf("reader did not take over: %+v", after)
	}
	m3, _ := json.Marshal(call[RecentOut](t, second, "whatsapp_get_recent_messages", args))
	if string(m3) != string(m1) {
		t.Fatal("messages changed after takeover")
	}
}

// An archive created before media support gains the raw column without losing rows.
func TestMigrateOldArchive(t *testing.T) {
	ctx := context.Background()
	db, err := openDB(filepath.Join(t.TempDir(), "old.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE mcp_messages (chat_jid TEXT NOT NULL, id TEXT NOT NULL, sender_jid TEXT NOT NULL DEFAULT '',
		from_me INTEGER NOT NULL DEFAULT 0, timestamp INTEGER NOT NULL, kind TEXT NOT NULL, text TEXT NOT NULL DEFAULT '',
		push_name TEXT NOT NULL DEFAULT '', quoted_id TEXT NOT NULL DEFAULT '', edited INTEGER NOT NULL DEFAULT 0,
		deleted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (chat_jid, id));
		INSERT INTO mcp_messages (chat_jid, id, timestamp, kind) VALUES ('c', 'old', 1, 'voice')`); err != nil {
		t.Fatal(err)
	}
	st := &Store{db: db}
	for i := 0; i < 2; i++ { // idempotent
		if err := st.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.UpsertMessage(ctx, &StoredMessage{ChatJID: "c", ID: "old", Timestamp: time.Unix(1, 0), Kind: "voice", Raw: []byte{1}}); err != nil {
		t.Fatal(err)
	}
	if _, raw, err := st.Raw(ctx, "c", "old"); err != nil || len(raw) != 1 {
		t.Fatalf("raw not filled on re-sync: %v %v", raw, err)
	}
}

// Real local transcription and frame sampling, through the built binary launched with
// a bare environment like a desktop app would. Slow and needs mlx_whisper + ffmpeg:
// run with WHATSAPP_MCP_SLOW=1.
func TestRealMedia(t *testing.T) {
	if os.Getenv("WHATSAPP_MCP_SLOW") == "" {
		t.Skip("set WHATSAPP_MCP_SLOW=1")
	}
	ctx := context.Background()
	bin := filepath.Join(t.TempDir(), "whatsapp-mcp")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dir := seed(t, false)
	media := filepath.Join(dir, "media")
	os.MkdirAll(media, 0o700)
	sh := func(name string, args ...string) {
		t.Helper()
		if out, err := exec.Command(name, args...).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", name, err, out)
		}
	}
	aiff := filepath.Join(t.TempDir(), "v.aiff")
	sh("say", "-o", aiff, "Please change the title of the home page to welcome.")
	sh("ffmpeg", "-y", "-v", "error", "-i", aiff, "-c:a", "libopus", filepath.Join(media, mediaKey(pushOnly, "VOICE1")+".ogg"))
	// A "video" filed under the image message's id: test pattern plus the same speech.
	db, _ := openDB(filepath.Join(dir, "whatsapp.db"), false)
	vid, _ := proto.Marshal(&waE2E.Message{VideoMessage: &waE2E.VideoMessage{Mimetype: proto.String("video/mp4")}})
	if err := (&Store{db: db}).UpsertMessage(ctx, &StoredMessage{ChatJID: pushOnly, ID: "VID1", Timestamp: time.Now(), Kind: "video", Raw: vid}); err != nil {
		t.Fatal(err)
	}
	db.Close()
	sh("ffmpeg", "-y", "-v", "error", "-f", "lavfi", "-i", "testsrc=duration=4:size=640x360:rate=10", "-i", aiff,
		"-shortest", "-pix_fmt", "yuv420p", filepath.Join(media, mediaKey(pushOnly, "VID1")+".mp4"))

	cmd := exec.Command(bin)
	cmd.Env = []string{"HOME=" + os.Getenv("HOME"), "PATH=/usr/bin:/bin", "WHATSAPP_MCP_DATA_DIR=" + dir}
	s, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	get := func(id string) (MediaOut, *mcp.CallToolResult) {
		for {
			res, err := s.CallTool(ctx, &mcp.CallToolParams{Name: "whatsapp_get_media", Arguments: map[string]any{"chat_id": pushOnly, "message_id": id}})
			if err != nil || res.IsError {
				t.Fatalf("%s: %v %+v", id, err, res)
			}
			raw, _ := json.Marshal(res.StructuredContent)
			var out MediaOut
			json.Unmarshal(raw, &out)
			if out.Status == "ready" {
				return out, res
			}
		}
	}
	v, _ := get("VOICE1")
	t.Logf("voice: %q", v.Transcript)
	if !strings.Contains(strings.ToLower(v.Transcript), "title") {
		t.Fatalf("voice transcript: %+v", v)
	}
	m, res := get("VID1")
	t.Logf("video: %q, %d frames, note %q", m.Transcript, len(m.Frames), m.Note)
	if !strings.Contains(strings.ToLower(m.Transcript), "title") || len(m.Frames) == 0 || len(res.Content) != 1+len(m.Frames) {
		t.Fatalf("video: %+v", m)
	}
}
