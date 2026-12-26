package main

import (
	"archive/zip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	"google.golang.org/protobuf/proto"
)

// fakeWA stands in for WhatsApp: it records what would be sent. Methods a test does not
// expect panic through the nil interface.
type fakeWA struct {
	remote
	mu       sync.Mutex
	sent     []*waE2E.Message
	to       []types.JID
	patches  []appstate.PatchInfo
	read     []types.MessageID
	known    map[string]bool
	expired  bool
	vote     [][]byte
	onRetry  func(info *types.MessageInfo)
	onPeer   func()
	sendErr  error
	lidGroup bool
}

func (f *fakeWA) IsLoggedIn() bool { return true }
func (f *fakeWA) SendMessage(_ context.Context, to types.JID, m *waE2E.Message, _ ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return whatsmeow.SendResponse{}, f.sendErr
	}
	f.sent, f.to = append(f.sent, m), append(f.to, to)
	return whatsmeow.SendResponse{ID: fmt.Sprintf("SENT%d", len(f.sent)), Timestamp: time.Now()}, nil
}
func (f *fakeWA) SendPeerMessage(context.Context, *waE2E.Message) (whatsmeow.SendResponse, error) {
	go f.onPeer()
	return whatsmeow.SendResponse{}, nil
}
func (f *fakeWA) SendAppState(_ context.Context, p appstate.PatchInfo) error {
	f.patches = append(f.patches, p)
	return nil
}
func (f *fakeWA) MarkRead(_ context.Context, ids []types.MessageID, _ time.Time, _, _ types.JID, _ ...types.ReceiptType) error {
	f.read = append(f.read, ids...)
	return nil
}
func (f *fakeWA) Upload(_ context.Context, data []byte, _ whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	return whatsmeow.UploadResponse{URL: "https://x/y", DirectPath: "/y", MediaKey: make([]byte, 32), FileLength: uint64(len(data))}, nil
}
func (f *fakeWA) DownloadToFile(_ context.Context, m whatsmeow.DownloadableMessage, w whatsmeow.File) error {
	if f.expired && m.GetDirectPath() != "/fresh" {
		return whatsmeow.ErrMediaDownloadFailedWith410
	}
	_, err := w.Write([]byte("\xff\xd8\xff\xd9"))
	return err
}
func (f *fakeWA) SendMediaRetryReceipt(_ context.Context, info *types.MessageInfo, _ []byte) error {
	go f.onRetry(info)
	return nil
}
func (f *fakeWA) IsOnWhatsApp(_ context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error) {
	user := strings.TrimPrefix(phones[0], "+")
	return []types.IsOnWhatsAppResponse{{JID: types.NewJID(user, types.DefaultUserServer), IsIn: f.known[user]}}, nil
}
func (f *fakeWA) DecryptPollVote(context.Context, *events.Message) (*waE2E.PollVoteMessage, error) {
	return &waE2E.PollVoteMessage{SelectedOptions: f.vote}, nil
}
func (f *fakeWA) GetGroupInfo(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
	mode := types.AddressingModePN
	if f.lidGroup {
		mode = types.AddressingModeLID
	}
	n, _ := types.ParseJID(nuria)
	return &types.GroupInfo{JID: jid, GroupName: types.GroupName{Name: "Equip Joel i Anna"}, AddressingMode: mode,
		Participants: []types.GroupParticipant{{JID: n, PhoneNumber: n, IsAdmin: true}, {JID: types.NewJID("34600000000", types.DefaultUserServer)}}}, nil
}

// owner starts an App that owns a seeded archive and talks to a fake WhatsApp.
func owner(t *testing.T) (*App, *fakeWA, *mcp.ClientSession) {
	t.Helper()
	t.Setenv("WHATSAPP_MCP_OFFLINE", "1")
	a := &App{dataDir: seed(t, true), log: zerolog.Nop()}
	t.Cleanup(a.release)
	s := session(t, a)
	f := &fakeWA{known: map[string]bool{}}
	// Take the connection with the fake already in place: serveOwner reads it.
	if err := a.own(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.wa.api = f
	a.stopMedia = make(chan struct{})
	go a.serveOwner(a.wa, a.store, a.stopMedia)
	return a, f, s
}

func session(t *testing.T, a *App) *mcp.ClientSession {
	t.Helper()
	ct, st := mcp.NewInMemoryTransports()
	if _, err := newMCPServer(a).Connect(context.Background(), st, nil); err != nil {
		t.Fatal(err)
	}
	s, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(context.Background(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func fails(t *testing.T, s *mcp.ClientSession, tool string, args map[string]any, want string) {
	t.Helper()
	res, err := s.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: %v, want %q", tool, err, want)
		}
		return
	}
	text, _ := json.Marshal(res.Content)
	if !res.IsError || !strings.Contains(string(text), want) {
		t.Fatalf("%s %v: want error %q, got %s", tool, args, want, text)
	}
}

type obj = map[string]any

func last(t *testing.T, s *mcp.ClientSession, chat string) MessageOut {
	t.Helper()
	r := call[RecentOut](t, s, "whatsapp_get_recent_messages", obj{"chat_id": chat, "limit": 1})
	return r.Messages[0]
}

func TestActions(t *testing.T) {
	a, f, s := owner(t)

	// Plain text, a quote, and the archive copy with its status.
	out := call[SendOut](t, s, "whatsapp_send_message", obj{"chat_id": joel, "text": " Hola Joel "})
	if out.Status != "sent" || out.ChatName != "Joel" || f.sent[0].GetConversation() != "Hola Joel" {
		t.Fatalf("send: %+v %v", out, f.sent)
	}
	if m := last(t, s, joel); m.ID != out.MessageID || m.Status != "sent" || !m.FromMe || m.Text != "Hola Joel" {
		t.Fatalf("archived copy: %+v", m)
	}
	call[SendOut](t, s, "whatsapp_send_message", obj{"chat_id": joel, "text": "d'acord", "reply_to_message_id": "MSG29"})
	ci := f.sent[1].GetExtendedTextMessage().GetContextInfo()
	if ci.GetStanzaID() != "MSG29" || ci.GetParticipant() != joel || !strings.HasPrefix(ci.GetQuotedMessage().GetConversation(), "Missatge 29") {
		t.Fatalf("quote: %v", ci)
	}
	if m := last(t, s, joel); m.ReplyToID != "MSG29" || m.ReplyTo == "" {
		t.Fatalf("archived quote: %+v", m)
	}
	// Group mention.
	call[SendOut](t, s, "whatsapp_send_message", obj{"chat_id": joelGroup, "text": "mira @34600555666"})
	if got := f.sent[2].GetExtendedTextMessage().GetContextInfo().GetMentionedJID(); !slices.Equal(got, []string{nuria}) {
		t.Fatalf("mentions: %v", got)
	}
	if m := last(t, s, joelGroup); !slices.Equal(m.Mentions, []string{"@34600555666 = Núria"}) {
		t.Fatalf("mention names: %+v", m)
	}
	// Numbers: unknown ones are refused before sending, formatted ones work.
	fails(t, s, "whatsapp_send_message", obj{"chat_id": "+34 611 000 000", "text": "x"}, "not on WhatsApp")
	fails(t, s, "whatsapp_send_message", obj{"chat_id": "120363999@g.us", "text": "x"}, "unknown group")
	f.known["34611000001"] = true
	if o := call[SendOut](t, s, "whatsapp_send_message", obj{"chat_id": "+34 611-000-001", "text": "x"}); o.ChatID != "34611000001@s.whatsapp.net" {
		t.Fatalf("new number: %+v", o)
	}

	// Edit, react, star and delete.
	call[SendOut](t, s, "whatsapp_edit_message", obj{"chat_id": joel, "message_id": out.MessageID, "text": "Bon dia Joel"})
	call[SendOut](t, s, "whatsapp_react", obj{"chat_id": joel, "message_id": "MSG29", "emoji": "👍"})
	call[SendOut](t, s, "whatsapp_star_message", obj{"chat_id": joel, "message_id": "MSG29"})
	if r := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"starred": true}); len(r.Messages) != 1 || !slices.Equal(r.Messages[0].Reactions, []string{"👍 me"}) {
		t.Fatalf("star and reaction: %+v", r)
	}
	if r := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"query": "bon dia"}); len(r.Messages) != 1 || !r.Messages[0].Edited {
		t.Fatalf("edited text is searchable: %+v", r)
	}
	fails(t, s, "whatsapp_react", obj{"chat_id": joel, "message_id": "MSG29", "emoji": "ok"}, "emoji")
	fails(t, s, "whatsapp_edit_message", obj{"chat_id": joel, "message_id": "MSG29", "text": "x"}, "own text")
	fails(t, s, "whatsapp_edit_message", obj{"chat_id": joel, "message_id": "MSG27", "text": "x"}, "first 20 minutes")
	fails(t, s, "whatsapp_delete_message", obj{"chat_id": joel, "message_id": "MSG29"}, "own messages")
	call[SendOut](t, s, "whatsapp_delete_message", obj{"chat_id": joel, "message_id": out.MessageID})
	if k := f.sent[len(f.sent)-1].GetProtocolMessage(); k.GetType() != waE2E.ProtocolMessage_REVOKE || k.GetKey().GetID() != out.MessageID || !k.GetKey().GetFromMe() {
		t.Fatalf("revoke: %v", k)
	}
	if r := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"query": "bon dia"}); len(r.Messages) != 0 {
		t.Fatalf("deleted text still found: %+v", r)
	}

	// Poll with a vote from someone else and one from the user.
	p := call[SendOut](t, s, "whatsapp_send_poll", obj{"chat_id": joelGroup, "question": "Dia?", "options": []string{"Dilluns", "Dimarts"}})
	f.vote = whatsmeow.HashPollOptions([]string{"Dimarts"})
	g, _ := types.ParseJID(joelGroup)
	n, _ := types.ParseJID(nuria)
	a.wa.handleEvent(&events.Message{Info: types.MessageInfo{ID: "V1", Timestamp: time.Now(), MessageSource: types.MessageSource{Chat: g, Sender: n, IsGroup: true}},
		Message: &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{PollCreationMessageKey: &waCommon.MessageKey{ID: proto.String(p.MessageID)}}}})
	if m := last(t, s, joelGroup); m.Type != "poll" || fmt.Sprint(m.Votes) != "map[Dilluns:[] Dimarts:[Núria]]" {
		t.Fatalf("poll: %+v", m)
	}
	fails(t, s, "whatsapp_send_poll", obj{"chat_id": joel, "question": "?", "options": []string{"a", "a"}}, "different")

	// Forwarding media reuses its keys and drops the old quote.
	call[SendOut](t, s, "whatsapp_forward_message", obj{"chat_id": pushOnly, "message_id": "PIC1", "to_chat_id": joel})
	if m := f.sent[len(f.sent)-1].GetImageMessage(); !m.GetContextInfo().GetIsForwarded() {
		t.Fatalf("forward: %v", m)
	}
	call[SendOut](t, s, "whatsapp_send_location", obj{"chat_id": joel, "latitude": 41.38, "longitude": 2.17, "name": "BCN"})
	call[SendOut](t, s, "whatsapp_send_contact", obj{"chat_id": joel, "name": "Pau; X", "phone": "+34 600 1"})
	if v := f.sent[len(f.sent)-1].GetContactMessage().GetVcard(); !strings.Contains(v, `FN:Pau\; X`) || !strings.Contains(v, "waid=346001:+346001") {
		t.Fatalf("vcard: %q", v)
	}

	// Chat state.
	for _, act := range []string{"archive", "unpin", "mute", "mark_unread"} {
		call[SendOut](t, s, "whatsapp_update_chat", obj{"chat_id": joel, "action": act})
	}
	if len(f.patches) != 5 { // plus the star
		t.Fatalf("patches: %d", len(f.patches))
	}
	fails(t, s, "whatsapp_update_chat", obj{"chat_id": joel, "action": "explode"}, "unknown action")
	call[SendOut](t, s, "whatsapp_mark_read", obj{"chat_id": pushOnly})
	if len(f.read) != 3 {
		t.Fatalf("read: %v", f.read)
	}
	if g := call[GroupOut](t, s, "whatsapp_get_group", obj{"chat_id": joelGroup}); g.MemberCount != 2 || g.Members[0].Name != "Núria" || !g.Members[0].Admin || g.UserIsAdmin {
		t.Fatalf("group: %+v", g)
	}

	// A failed send must not reach the archive.
	f.sendErr = errors.New("boom")
	fails(t, s, "whatsapp_send_message", obj{"chat_id": joel, "text": "perdut"}, "boom")
	if r := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"query": "perdut"}); len(r.Messages) != 0 {
		t.Fatal("failed message archived")
	}
}

// Groups that hide numbers: quotes and reactions must name the sender by LID.
func TestLIDGroup(t *testing.T) {
	a, f, s := owner(t)
	f.lidGroup = true
	if _, err := a.store.db.Exec(`INSERT INTO whatsmeow_lid_map (lid, pn) VALUES ('999', '34600555666')`); err != nil {
		t.Fatal(err)
	}
	call[SendOut](t, s, "whatsapp_react", obj{"chat_id": joelGroup, "message_id": "G1", "emoji": "❤️"})
	if p := f.sent[0].GetReactionMessage().GetKey().GetParticipant(); p != "999@lid" {
		t.Fatalf("participant: %q", p)
	}
}

// A process that does not own the connection sends through the one that does.
func TestRelay(t *testing.T) {
	a, f, _ := owner(t)
	reader := &App{dataDir: a.dataDir, log: zerolog.Nop()}
	t.Cleanup(reader.release)
	s := session(t, reader)
	start := time.Now()
	out := call[SendOut](t, s, "whatsapp_send_message", obj{"chat_id": joel, "text": "des del lector"})
	t.Logf("relayed in %v", time.Since(start))
	if out.Status != "sent" || len(f.sent) != 1 || reader.wa != nil {
		t.Fatalf("relay: %+v", out)
	}
	if m := last(t, s, joel); m.Text != "des del lector" {
		t.Fatalf("reader sees it: %+v", m)
	}
	fails(t, s, "whatsapp_send_message", obj{"chat_id": "34611000000", "text": "x"}, "not on WhatsApp")
	// Media goes through the owner too, quickly.
	start = time.Now()
	mo := call[MediaOut](t, s, "whatsapp_get_media", obj{"chat_id": pushOnly, "message_id": "PIC1"})
	if took := time.Since(start); mo.Status != "ready" || took > 500*time.Millisecond {
		t.Fatalf("media: %+v in %v", mo, took)
	}
	if left, _ := os.ReadDir(reader.rpcDir()); len(left) != 0 {
		t.Fatalf("leftovers: %v", left)
	}
}

// An owner that never answers (an older version): nothing is sent later behind the
// user's back, and the request is withdrawn.
func TestRelayWithoutAnswer(t *testing.T) {
	defer func(d time.Duration) { claimWithin = d }(claimWithin)
	claimWithin = 300 * time.Millisecond
	t.Setenv("WHATSAPP_MCP_OFFLINE", "1")
	dir := seed(t, true)
	lock, _ := os.OpenFile(filepath.Join(dir, "connection.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	a := &App{dataDir: dir, log: zerolog.Nop()}
	t.Cleanup(a.release)
	fails(t, session(t, a), "whatsapp_send_message", obj{"chat_id": joel, "text": "x"}, "Nothing was done")
	if left, _ := os.ReadDir(a.rpcDir()); len(left) != 0 {
		t.Fatalf("request not withdrawn: %v", left)
	}
}

func TestIngest(t *testing.T) {
	a, _, s := owner(t)
	j, _ := types.ParseJID(joel)
	at := time.Now()
	event := func(id string, fromMe bool, m *waE2E.Message) *events.Message {
		at = at.Add(time.Second)
		return &events.Message{Info: types.MessageInfo{ID: id, Timestamp: at, PushName: "Joel",
			MessageSource: types.MessageSource{Chat: j, Sender: j, IsFromMe: fromMe}}, Message: m}
	}
	text := func(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }
	unread := func() int {
		return call[SearchOut](t, s, "whatsapp_search_chats", obj{"query": "34600111222"}).Chats[0].Unread
	}
	a.wa.handleEvent(event("N1", false, text("Reunió demà?")))
	a.wa.handleEvent(event("N2", false, text("Digue'm")))
	a.wa.handleEvent(event("N2", false, text("Digue'm"))) // redelivery
	if n := unread(); n != 2 {
		t.Fatalf("unread %d", n)
	}
	list := call[ListOut](t, s, "whatsapp_list_chats", obj{"unread": true, "unanswered": true})
	if len(list.Chats) != 1 || list.Chats[0].LastText != "Digue'm" || list.Chats[0].LastFrom != "Joel" {
		t.Fatalf("list: %+v", list)
	}
	// Read on the phone up to N1.
	a.wa.handleEvent(&events.Receipt{Type: types.ReceiptTypeReadSelf, MessageIDs: []string{"N1"}, MessageSource: types.MessageSource{Chat: j, Sender: j, IsFromMe: true}})
	if n := unread(); n != 1 {
		t.Fatalf("after partial read: %d", n)
	}
	a.wa.handleEvent(event("OUT", true, text("Sí")))
	if n := unread(); n != 0 {
		t.Fatalf("after answering: %d", n)
	}
	// Ticks only move forward.
	for _, ty := range []types.ReceiptType{types.ReceiptTypeRead, types.ReceiptTypeDelivered} {
		a.wa.handleEvent(&events.Receipt{Type: ty, MessageIDs: []string{"OUT"}, MessageSource: types.MessageSource{Chat: j, Sender: j}})
	}
	if m := last(t, s, joel); m.Status != "read" {
		t.Fatalf("status: %+v", m)
	}
	// Reaction, changed and removed; accents in search.
	for _, e := range []string{"❤️", "😂"} {
		a.wa.handleEvent(event("R", false, &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: &waCommon.MessageKey{ID: proto.String("OUT")}, Text: &e}}))
	}
	if m := last(t, s, joel); !slices.Equal(m.Reactions, []string{"😂 Joel"}) {
		t.Fatalf("reactions: %+v", m)
	}
	a.wa.handleEvent(event("R", false, &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: &waCommon.MessageKey{ID: proto.String("OUT")}, Text: proto.String("")}}))
	if m := last(t, s, joel); len(m.Reactions) != 0 {
		t.Fatalf("reaction not removed: %+v", m)
	}
	if r := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"query": "REUNIO", "from": "joel", "since": "1h"}); len(r.Messages) != 1 || r.Messages[0].ChatName != "Joel" {
		t.Fatalf("search: %+v", r)
	}
	a.wa.handleEvent(&events.CallOffer{BasicCallMeta: types.BasicCallMeta{CallCreator: j, CallID: "C1", Timestamp: at.Add(time.Second)}})
	if m := last(t, s, joel); m.Type != "call" {
		t.Fatalf("call: %+v", m)
	}

	// History: many messages, with reactions, statuses and an unread count.
	var hist []*waHistorySync.HistorySyncMsg
	for i := range 1200 {
		hist = append(hist, &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
			Key:              &waCommon.MessageKey{ID: proto.String(fmt.Sprintf("H%d", i)), FromMe: proto.Bool(i%2 == 0), RemoteJID: proto.String(nuria)},
			MessageTimestamp: proto.Uint64(uint64(1700000000 + i)), Message: text(fmt.Sprintf("antic %d", i)), Status: waWeb.WebMessageInfo_READ.Enum(),
			Reactions: []*waWeb.Reaction{{Key: &waCommon.MessageKey{FromMe: proto.Bool(true)}, Text: proto.String("🎉")}}}})
	}
	start := time.Now()
	a.wa.handleEvent(&events.HistorySync{Data: &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum(),
		Conversations: []*waHistorySync.Conversation{{ID: proto.String(nuria), UnreadCount: proto.Uint32(3), Messages: hist}}}})
	t.Logf("1200 history messages in %v", time.Since(start))
	r := call[RecentOut](t, s, "whatsapp_get_recent_messages", obj{"chat_id": nuria, "limit": 2})
	if r.Chat.Messages != 1200 || r.Chat.Unread != 3 || r.Messages[0].Status != "read" || r.Messages[1].Status != "" || !slices.Equal(r.Messages[0].Reactions, []string{"🎉 me"}) {
		t.Fatalf("history: %+v", r)
	}
	// Paging walks the chat without gaps or repeats, although timestamps can tie.
	seen, before := map[string]bool{}, ""
	for pages := 0; pages < 20; pages++ {
		args := obj{"chat_id": nuria, "limit": 100}
		if before != "" {
			args["before_message_id"] = before
		}
		p := call[RecentOut](t, s, "whatsapp_get_recent_messages", args)
		for _, m := range p.Messages {
			if seen[m.ID] {
				t.Fatalf("repeated %s", m.ID)
			}
			seen[m.ID] = true
		}
		before = p.Messages[0].ID
		if !p.HasOlder {
			break
		}
	}
	if len(seen) != 1200 {
		t.Fatalf("paged %d of 1200", len(seen))
	}
	ar := call[RecentOut](t, s, "whatsapp_get_recent_messages", obj{"chat_id": nuria, "limit": 5, "around_message_id": "H600"})
	if len(ar.Messages) != 5 || ar.Messages[2].ID != "H600" || !ar.HasNewer || !ar.HasOlder {
		t.Fatalf("around: %+v", ar)
	}
	d := call[RecentOut](t, s, "whatsapp_get_recent_messages", obj{"chat_id": joel, "since": "2026-11-20", "until": "2026-11-20", "limit": 200})
	if len(d.Messages) != 30 {
		t.Fatalf("day: %d", len(d.Messages))
	}
	fails(t, s, "whatsapp_get_recent_messages", obj{"chat_id": joel, "since": "ahir"}, "cannot read the date")
	st := call[StatsOut](t, s, "whatsapp_get_stats", obj{"chat_id": nuria})
	if st.Total != 1200 || st.Sent != 600 || st.Top[0].Count != 600 {
		t.Fatalf("stats: %+v", st)
	}
	ex := call[ExportOut](t, s, "whatsapp_export_chat", obj{"chat_id": nuria})
	md, _ := os.ReadFile(ex.Path)
	if ex.Messages != 1200 || !strings.Contains(string(md), "**Núria**") || !strings.Contains(string(md), "antic 1199") {
		t.Fatalf("export: %+v %.300s", ex, md)
	}
	if c := call[ContactsOut](t, s, "whatsapp_search_contacts", obj{"query": "agenda jordi"}); len(c.Contacts) != 1 || c.Contacts[0].Phone != "+34600999000" {
		t.Fatalf("contacts: %+v", c)
	}
}

func TestRequestHistoryAndWait(t *testing.T) {
	a, f, s := owner(t)
	j, _ := types.ParseJID(joel)
	f.onPeer = func() {
		time.Sleep(100 * time.Millisecond)
		a.wa.handleEvent(&events.HistorySync{Data: &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_ON_DEMAND.Enum(),
			Conversations: []*waHistorySync.Conversation{{ID: proto.String(joel), Messages: []*waHistorySync.HistorySyncMsg{{Message: &waWeb.WebMessageInfo{
				Key: &waCommon.MessageKey{ID: proto.String("OLD")}, MessageTimestamp: proto.Uint64(1600000000), Message: &waE2E.Message{Conversation: proto.String("vell")}}}}}}}})
	}
	if h := call[HistoryOut](t, s, "whatsapp_request_history", obj{"chat_id": joel}); h.Status != "received" || h.Added != 1 {
		t.Fatalf("history: %+v", h)
	}
	go func() {
		time.Sleep(400 * time.Millisecond)
		a.wa.handleEvent(&events.Message{Info: types.MessageInfo{ID: "W1", Timestamp: time.Now(), MessageSource: types.MessageSource{Chat: j, Sender: j}},
			Message: &waE2E.Message{Conversation: proto.String("ja")}})
	}()
	if w := call[WaitOut](t, s, "whatsapp_wait_for_message", obj{"chat_id": joel, "seconds": 5}); !w.Received || w.Messages[0].Text != "ja" {
		t.Fatalf("wait: %+v", w)
	}
}

// Media WhatsApp already dropped is uploaded again by the user's phone.
func TestExpiredMedia(t *testing.T) {
	a, f, s := owner(t)
	f.expired = true
	f.onRetry = func(info *types.MessageInfo) {
		plain, _ := proto.Marshal(&waMmsRetry.MediaRetryNotification{StanzaID: &info.ID, DirectPath: proto.String("/fresh"), Result: waMmsRetry.MediaRetryNotification_SUCCESS.Enum()})
		iv := make([]byte, 12)
		enc, err := gcmutil.Encrypt(hkdfutil.SHA256(nil, nil, []byte("WhatsApp Media Retry Notification"), 32), iv, plain, []byte(info.ID))
		if err != nil {
			t.Error(err)
		}
		a.wa.handleEvent(&events.MediaRetry{Ciphertext: enc, IV: iv, MessageID: info.ID})
	}
	if mo := call[MediaOut](t, s, "whatsapp_get_media", obj{"chat_id": pushOnly, "message_id": "PIC1"}); mo.Status != "ready" {
		t.Fatalf("media: %+v", mo)
	}
	f.onRetry = func(info *types.MessageInfo) {
		a.wa.handleEvent(&events.MediaRetry{Error: &events.MediaRetryError{Code: 2}, MessageID: info.ID})
	}
	fails(t, s, "whatsapp_get_media", obj{"chat_id": pushOnly, "message_id": "VOICE1"}, "ask the sender to resend it")
}

func TestSendFile(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("needs ffmpeg")
	}
	a, f, s := owner(t)
	dir := t.TempDir()
	ff := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("ffmpeg", append([]string{"-y", "-v", "error"}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("ffmpeg: %s", out)
		}
	}
	png, wav, mp4 := filepath.Join(dir, "a.png"), filepath.Join(dir, "a.wav"), filepath.Join(dir, "a.mp4")
	ff("-f", "lavfi", "-i", "testsrc=size=320x200:duration=1", "-frames:v", "1", png)
	ff("-f", "lavfi", "-i", "sine=duration=2", wav)
	ff("-f", "lavfi", "-i", "testsrc=size=320x200:duration=2", "-pix_fmt", "yuv420p", mp4)
	send := func(args obj) *waE2E.Message {
		t.Helper()
		args["chat_id"] = joel
		call[SendOut](t, s, "whatsapp_send_file", args)
		return f.sent[len(f.sent)-1]
	}
	if m := send(obj{"path": png, "caption": "Mira"}).GetImageMessage(); m.GetWidth() != 320 || m.GetCaption() != "Mira" || len(m.GetJPEGThumbnail()) == 0 {
		t.Fatalf("image: %v", m)
	}
	if m := send(obj{"path": mp4}).GetVideoMessage(); m.GetSeconds() != 2 || m.GetHeight() != 200 {
		t.Fatalf("video: %v", m)
	}
	if m := send(obj{"path": wav, "as": "voice", "reply_to_message_id": "MSG29"}).GetAudioMessage(); !m.GetPTT() || m.GetSeconds() != 2 || m.GetContextInfo().GetStanzaID() != "MSG29" {
		t.Fatalf("voice: %v", m)
	}
	if m := send(obj{"path": png, "as": "document"}).GetDocumentMessage(); m.GetFileName() != "a.png" || m.GetMimetype() != "image/png" {
		t.Fatalf("document: %v", m)
	}
	if r := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"query": "a.png"}); len(r.Messages) != 1 || r.Messages[0].FileName != "a.png" {
		t.Fatalf("file name search: %+v", r)
	}
	// What must never leave: the session, hidden folders, links to either.
	secret := filepath.Join(dir, ".ssh")
	os.Mkdir(secret, 0o700)
	os.WriteFile(filepath.Join(secret, "id"), []byte("k"), 0o600)
	os.Symlink(a.dbPath(), filepath.Join(dir, "innocent.txt"))
	fails(t, s, "whatsapp_send_file", obj{"chat_id": joel, "path": a.dbPath()}, "own data")
	fails(t, s, "whatsapp_send_file", obj{"chat_id": joel, "path": filepath.Join(dir, "innocent.txt")}, "own data")
	fails(t, s, "whatsapp_send_file", obj{"chat_id": joel, "path": filepath.Join(secret, "id")}, "hidden location")
}

// Transcripts through a fake Whisper: one model load for many files, words searchable.
func TestTranscribe(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("needs ffmpeg")
	}
	a, _, s := owner(t)
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("needs python3")
	}
	bin := t.TempDir()
	os.WriteFile(filepath.Join(bin, "mlx_whisper"), []byte("#!"+py+"\n"), 0o755)
	os.WriteFile(filepath.Join(bin, "mlx_whisper.py"), []byte(`
import os
open(os.path.join(os.path.dirname(__file__), "loads"), "a").write("x")
def transcribe(path, path_or_hf_repo, language):
    print("Detecting language: noise on stdout")
    if path.endswith(".bad"): raise ValueError("broken")
    return {"text": " Canvia el títol "}
`), 0o600)
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	t.Setenv("PYTHONPATH", bin)
	ctx := context.Background()
	media := a.mediaDir()
	add := func(id, kind, ext string, m *waE2E.Message) string {
		raw, _ := proto.Marshal(m)
		if err := a.store.UpsertMessage(ctx, &StoredMessage{ChatJID: pushOnly, ID: id, SenderJID: pushOnly, Timestamp: time.Now(), Kind: kind, Raw: raw}); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(media, mediaKey(pushOnly, id)+ext)
	}
	audio := &waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true)}}
	os.WriteFile(add("A1", "voice", ".ogg", audio), []byte("x"), 0o600)
	os.WriteFile(add("A2", "voice", ".ogg", audio), []byte("x"), 0o600)
	os.WriteFile(add("A3", "voice", ".bad", audio), []byte("x"), 0o600)
	os.WriteFile(filepath.Join(media, mediaKey(pushOnly, "VOICE1")+".ogg"), []byte("x"), 0o600)
	r := call[TranscribeOut](t, s, "whatsapp_transcribe_audios", obj{"chat_id": pushOnly})
	if r.Status != "ready" || len(r.Transcribed) != 3 || r.Pending != 1 || len(r.Errors) != 1 {
		t.Fatalf("batch: %+v", r)
	}
	if loads, _ := os.ReadFile(filepath.Join(bin, "loads")); len(loads) != 1 {
		t.Fatalf("model loaded %d times", len(loads))
	}
	if h := call[SearchMessagesOut](t, s, "whatsapp_search_messages", obj{"query": "titol canvia"}); len(h.Messages) != 3 {
		t.Fatalf("search transcripts: %+v", h)
	}
	// A silent video: frames, no Whisper, and no error or repeated work.
	vid := add("VID", "video", ".mp4", &waE2E.Message{VideoMessage: &waE2E.VideoMessage{}})
	if out, err := exec.Command("ffmpeg", "-y", "-v", "error", "-f", "lavfi", "-i", "testsrc=size=640x360:duration=10", "-pix_fmt", "yuv420p", vid).CombinedOutput(); err != nil {
		t.Fatalf("%s", out)
	}
	v := call[MediaOut](t, s, "whatsapp_get_media", obj{"chat_id": pushOnly, "message_id": "VID"})
	if v.Status != "ready" || len(v.Frames) != maxFrames || strings.Contains(v.Note, "Partial") {
		t.Fatalf("silent video: %+v", v)
	}
	if loads, _ := os.ReadFile(filepath.Join(bin, "loads")); len(loads) != 1 {
		t.Fatal("Whisper ran on a silent video")
	}
}

func TestDocuments(t *testing.T) {
	dir := t.TempDir()
	office := func(name string, parts map[string]string) string {
		path := filepath.Join(dir, name)
		f, _ := os.Create(path)
		z := zip.NewWriter(f)
		for n, body := range parts {
			w, _ := z.Create(n)
			w.Write([]byte(body))
		}
		z.Close()
		f.Close()
		return path
	}
	csv := filepath.Join(dir, "a.csv")
	os.WriteFile(csv, []byte("nom,preu\nPa,2€\n"), 0o600)
	for path, want := range map[string]string{
		csv: "nom,preu\nPa,2€",
		office("a.docx", map[string]string{"word/document.xml": `<w:document xmlns:w="w"><w:p><w:r><w:t>Hola</w:t></w:r></w:p><w:p><w:r><w:t>Món</w:t></w:r></w:p></w:document>`}): "Hola\nMón",
		office("a.xlsx", map[string]string{"xl/sharedStrings.xml": `<sst><si><t>Total</t></si></sst>`,
			"xl/worksheets/sheet1.xml": `<worksheet><row><c t="s"><v>0</v></c><c><v>42</v></c></row></worksheet>`}): "--- sheet 1 ---\nTotal\t42",
		office("a.pptx", map[string]string{"ppt/slides/slide10.xml": `<a><t>Deu</t></a>`, "ppt/slides/slide2.xml": `<a><t>Dos</t></a>`}): "--- slide 1 ---\nDos\n--- slide 2 ---\nDeu",
	} {
		if got, err := documentText(context.Background(), path); err != nil || got != want {
			t.Errorf("%s: %q %v", filepath.Base(path), got, err)
		}
	}
	bin := filepath.Join(dir, "a.zip")
	os.WriteFile(bin, []byte{'P', 'K', 0, 1, 2, 0xff}, 0o600)
	if _, err := documentText(context.Background(), bin); err == nil {
		t.Error("binary read as text")
	}
}

func TestReadOnly(t *testing.T) {
	t.Setenv("WHATSAPP_MCP_READONLY", "1")
	a := &App{dataDir: seed(t, false), log: zerolog.Nop()}
	t.Cleanup(a.release)
	tools, err := session(t, a).ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range tools.Tools {
		if !x.Annotations.ReadOnlyHint && x.Name != "whatsapp_export_chat" {
			t.Errorf("%s is served in read-only mode", x.Name)
		}
	}
	if len(tools.Tools) != 14 {
		t.Errorf("%d tools", len(tools.Tools))
	}
}
