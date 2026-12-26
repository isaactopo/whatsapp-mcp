package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Realistic archive: 522 chats, 11k messages by default (BENCH_MSGS overrides).
func benchDir(b *testing.B) string {
	n := 11273
	fmt.Sscan(os.Getenv("BENCH_MSGS"), &n)
	ctx := context.Background()
	dir := b.TempDir()
	db, err := openDB(filepath.Join(dir, "whatsapp.db"), false)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	b.Setenv("WHATSAPP_MCP_OFFLINE", "1")
	container := sqlstore.NewWithDB(db, "sqlite3", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		b.Fatal(err)
	}
	dev := container.NewDevice() // linked, so the process owns the connection as in real use
	dev.ID = &types.JID{User: "34600000000", Device: 1, Server: types.DefaultUserServer}
	sig := make([]byte, 64)
	dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{0}, AccountSignature: sig,
		AccountSignatureKey: make([]byte, 32), DeviceSignature: sig}
	if err := dev.Save(ctx); err != nil {
		b.Fatal(err)
	}
	st := &Store{db: db}
	if err := st.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	db.Exec("BEGIN")
	base := time.Now().Add(-365 * 24 * time.Hour)
	for i := 0; i < n; i++ {
		c := i * 7919 % 522
		jid := fmt.Sprintf("34600%06d@s.whatsapp.net", c)
		ts := base.Add(time.Duration(i) * time.Minute)
		_ = st.TouchChat(ctx, jid, false, ts)
		_ = st.SetChatName(ctx, jid, false, fmt.Sprintf("Contacte %d", c))
		var raw []byte
		if i%5 == 0 {
			raw = make([]byte, 700)
		}
		if err := st.UpsertMessage(ctx, &StoredMessage{ChatJID: jid, ID: fmt.Sprintf("M%d", i), SenderJID: jid, Timestamp: ts,
			PushName: "Perfil", Kind: "text", Text: fmt.Sprintf("Missatge número %d sobre la reunió i el pressupost de l'aplicació", i), Raw: raw}); err != nil {
			b.Fatal(err)
		}
	}
	db.Exec("COMMIT")
	return dir
}

func BenchmarkTools(b *testing.B) {
	ctx := context.Background()
	a := &App{dataDir: benchDir(b), log: zerolog.Nop()}
	defer a.release()
	a.ensure(ctx)
	b.Run("search_chats", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, o, err := a.searchChats(ctx, nil, SearchIn{Query: "contacte 51"}); err != nil || len(o.Chats) == 0 {
				b.Fatal(err)
			}
		}
	})
	b.Run("recent", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, _, err := a.recentMessages(ctx, nil, RecentIn{ChatID: "34600000007@s.whatsapp.net"}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("status", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			a.status(ctx, nil, struct{}{})
		}
	})
	// A message arrives between calls, so nothing cached is valid.
	w, err := openDB(a.dbPath(), false)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	b.Run("recent_after_new_message", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			if err := (&Store{db: w}).SetMeta(ctx, "x", fmt.Sprint(i)); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if _, _, err := a.recentMessages(ctx, nil, RecentIn{ChatID: "34600000007@s.whatsapp.net"}); err != nil {
				b.Fatal(err)
			}
		}
	})
	for name, in := range map[string]SearchMessagesIn{
		"search_common_word": {Query: "reunio"},
		"search_no_result":   {Query: "zzz"},
	} {
		b.Run(name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, _, err := a.searchMessages(ctx, nil, in); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkHistory1000(b *testing.B) {
	ctx := context.Background()
	db, err := openDB(filepath.Join(b.TempDir(), "whatsapp.db"), false)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	w, err := newWA(ctx, db, &Store{db: db}, zerolog.Nop())
	if err != nil {
		b.Fatal(err)
	}
	w.Client.Store.ID = &types.JID{User: "34600000000", Server: types.DefaultUserServer}
	jid := "34600000001@s.whatsapp.net"
	for i := 0; i < b.N; i++ {
		var msgs []*waHistorySync.HistorySyncMsg
		for j := 0; j < 1000; j++ {
			msgs = append(msgs, &waHistorySync.HistorySyncMsg{Message: &waWeb.WebMessageInfo{
				Key:              &waCommon.MessageKey{ID: proto.String(fmt.Sprintf("%d-%d", i, j)), RemoteJID: &jid, FromMe: proto.Bool(false)},
				MessageTimestamp: proto.Uint64(uint64(1700000000 + j)), Message: &waE2E.Message{Conversation: proto.String("Un missatge qualsevol")}}})
		}
		w.ingestHistory(ctx, &waHistorySync.HistorySync{Conversations: []*waHistorySync.Conversation{{ID: &jid, Messages: msgs}}})
	}
}
