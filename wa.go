package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// WA owns the linked-device connection and mirrors what it receives into the Store.
// Everything it sends (actions.go) is an explicit tool call; it never sends presence, and
// read receipts only through whatsapp_mark_read.
type WA struct {
	Client      *whatsmeow.Client
	api         remote // Client, or a fake in tests
	store       *Store
	log         zerolog.Logger
	onLoggedOut func()

	connecting      atomic.Bool
	lastHistoryEvt  atomic.Int64 // unix nanos of the last history chunk
	historyMessages atomic.Int64
	loggedIn        chan struct{} // signalled on every connection
	retries         sync.Map      // message id -> chan *events.MediaRetry
	lidGroups       sync.Map      // group jid -> bool: participants are addressed by LID
}

func init() {
	// Shown in the phone's "Linked devices" list.
	store.SetOSInfo("WhatsApp MCP", [3]uint32{1, 0, 0})
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
}

func newWA(ctx context.Context, db *sql.DB, st *Store, log zerolog.Logger) (*WA, error) {
	container := sqlstore.NewWithDB(db, "sqlite3", waLog.Zerolog(log))
	if err := container.Upgrade(ctx); err != nil {
		return nil, fmt.Errorf("upgrade whatsmeow store: %w", err)
	}
	if err := st.Migrate(ctx); err != nil {
		return nil, fmt.Errorf("migrate archive: %w", err)
	}
	device, err := container.GetFirstDevice(ctx)
	if err != nil {
		return nil, fmt.Errorf("load device: %w", err)
	}
	client := whatsmeow.NewClient(device, waLog.Zerolog(log))
	w := &WA{Client: client, api: client, store: st, log: log, loggedIn: make(chan struct{}, 1)}
	w.Client.AddEventHandler(w.handleEvent)
	return w, nil
}

func (w *WA) paired() bool { return w.Client.Store.ID != nil }

// connect is safe to call repeatedly; it is a no-op while connected or connecting.
func (w *WA) connect() {
	if w.Client.IsConnected() || !w.connecting.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer w.connecting.Store(false)
		if err := w.Client.Connect(); err != nil {
			w.log.Warn().Err(err).Msg("connect failed; retrying in a few seconds")
		}
	}()
}

func (w *WA) synced(ctx context.Context) {
	_ = w.store.SetMeta(ctx, "last_sync", time.Now().Format(time.RFC3339))
}

// resolveChatJID turns a chat_id (from whatsapp_search_chats) or a phone number, with or
// without +, spaces and dashes, into the JID to send to. Only people and groups.
func resolveChatJID(chatID string) (types.JID, error) {
	chatID = strings.TrimSpace(chatID)
	if chatID == "" {
		return types.EmptyJID, errors.New("chat_id is required")
	}
	if phone := phoneDigits(chatID); phone != "" {
		return types.NewJID(phone, types.DefaultUserServer), nil
	}
	jid, err := types.ParseJID(chatID)
	if err != nil {
		return types.EmptyJID, fmt.Errorf("invalid chat_id %q: %w", chatID, err)
	}
	if jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.GroupServer && jid.Server != types.HiddenUserServer) {
		return types.EmptyJID, fmt.Errorf("chat_id %q is not a user or group chat", chatID)
	}
	return jid, nil
}

// phoneDigits returns the digits of a phone number as people write it, or "".
func phoneDigits(s string) string {
	s = strings.NewReplacer(" ", "", "-", "", "(", "", ")", "", ".", "").Replace(strings.TrimSpace(s))
	s = strings.TrimPrefix(strings.TrimPrefix(s, "+"), "00")
	if !isDigits(s) {
		return ""
	}
	return s
}

func isDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return len(s) > 0
}

func (w *WA) handleEvent(rawEvt any) {
	ctx := context.Background()
	switch evt := rawEvt.(type) {
	case *events.Message:
		if write := w.prepare(ctx, evt, true); write != nil {
			w.save(ctx, evt.Info.ID, write)
		}
	case *events.HistorySync:
		w.ingestHistory(ctx, evt.Data)
	case *events.Receipt:
		w.ingestReceipt(ctx, evt)
	case *events.MediaRetry:
		if ch, ok := w.retries.Load(evt.MessageID); ok {
			select {
			case ch.(chan *events.MediaRetry) <- evt:
			default:
			}
		}
	case *events.MarkChatAsRead:
		n := 1
		if evt.Action.GetRead() {
			n = 0
		}
		chat := w.canonical(ctx, evt.JID, types.EmptyJID).String()
		if n == 0 || !evt.FromFullSync {
			_ = w.store.SetUnread(ctx, chat, n)
		}
	case *events.Star:
		_ = w.store.SetStarred(ctx, w.canonical(ctx, evt.ChatJID, types.EmptyJID).String(), evt.MessageID, evt.Action.GetStarred())
	case *events.CallOffer:
		w.ingestCall(ctx, evt.BasicCallMeta)
	case *events.CallOfferNotice:
		w.ingestCall(ctx, evt.BasicCallMeta)
	case *events.GroupInfo:
		if evt.Name != nil {
			_ = w.store.SetChatName(ctx, evt.JID.String(), true, evt.Name.Name)
		}
	case *events.JoinedGroup:
		_ = w.store.SetChatName(ctx, evt.JID.String(), true, evt.GroupName.Name)
	case *events.Connected:
		select {
		case w.loggedIn <- struct{}{}:
		default:
		}
		w.synced(ctx)
		go w.refreshGroups()
	case *events.OfflineSyncCompleted:
		w.synced(ctx)
	case *events.LoggedOut:
		w.log.Error().Str("reason", evt.Reason.String()).Msg("logged out by WhatsApp; run `whatsapp-mcp login` again")
		if w.onLoggedOut != nil {
			go w.onLoggedOut()
		}
	}
}

func (w *WA) refreshGroups() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	groups, err := w.api.GetJoinedGroups(ctx)
	if err != nil {
		return
	}
	_ = w.store.Batch(ctx, func(s *Store) error {
		for _, g := range groups {
			w.lidGroups.Store(g.JID.String(), g.AddressingMode == types.AddressingModeLID)
			if err := s.SetChatName(ctx, g.JID.String(), true, g.Name); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w *WA) me() types.JID {
	if w.Client.Store.ID == nil {
		return types.EmptyJID
	}
	return w.Client.Store.ID.ToNonAD()
}

// canonical drops the device suffix and maps LID ("hidden user") addresses to
// phone-number JIDs when known, so one person's DMs don't split into two chats.
func (w *WA) canonical(ctx context.Context, jid, alt types.JID) types.JID {
	jid = jid.ToNonAD()
	if jid.Server != types.HiddenUserServer {
		return jid
	}
	if alt.Server == types.DefaultUserServer {
		return alt.ToNonAD()
	}
	if w.Client.Store.LIDs != nil {
		if pn, err := w.Client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			return pn.ToNonAD()
		}
	}
	return jid
}

// save commits what one live event changes, together with the sync time.
func (w *WA) save(ctx context.Context, id string, write func(*Store) error) {
	err := w.store.Batch(ctx, func(s *Store) error {
		if err := write(s); err != nil {
			return err
		}
		return s.SetMeta(ctx, "last_sync", time.Now().Format(time.RFC3339))
	})
	if err != nil {
		w.log.Warn().Err(err).Str("id", id).Msg("failed to store event")
	}
}

// prepare resolves everything that needs whatsmeow (names, decryption) and returns the
// archive writes, or nil when there is nothing to keep. live is false for history.
func (w *WA) prepare(ctx context.Context, evt *events.Message, live bool) func(*Store) error {
	info := evt.Info
	if info.Chat.Server == types.BroadcastServer || info.Chat.Server == types.NewsletterServer || evt.Message == nil {
		return nil // status updates, broadcasts and channels are not chat history
	}
	var chatAlt types.JID
	if !info.IsGroup {
		chatAlt = info.SenderAlt
		if info.IsFromMe {
			chatAlt = info.RecipientAlt
		}
	}
	chat := w.canonical(ctx, info.Chat, chatAlt).String()
	sender := w.canonical(ctx, info.Sender, info.SenderAlt)
	if me := w.me(); info.IsFromMe && !me.IsEmpty() {
		sender = me
	}

	msg := evt.Message
	if pm := msg.GetProtocolMessage(); pm != nil {
		target := pm.GetKey().GetID()
		switch pm.GetType() {
		case waE2E.ProtocolMessage_REVOKE:
			return func(s *Store) error {
				return s.MarkDeleted(ctx, chat, target, sender.String(), info.IsFromMe, info.Timestamp)
			}
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			text := extractContent(pm.GetEditedMessage()).Text
			return func(s *Store) error { return s.ApplyEdit(ctx, chat, target, text) }
		}
		return nil
	}
	if sm := msg.GetSecretEncryptedMessage(); sm != nil {
		if sm.GetSecretEncType() != waE2E.SecretEncryptedMessage_MESSAGE_EDIT {
			return nil
		}
		dec, err := w.api.DecryptSecretEncryptedMessage(ctx, evt)
		if err != nil {
			w.log.Warn().Err(err).Msg("cannot decrypt message edit")
			return nil
		}
		if e := dec.GetProtocolMessage().GetEditedMessage(); e != nil {
			dec = e
		}
		text := extractContent(dec).Text
		return func(s *Store) error { return s.ApplyEdit(ctx, chat, sm.GetTargetMessageKey().GetID(), text) }
	}
	reaction := msg.GetReactionMessage()
	if msg.GetEncReactionMessage() != nil {
		var err error
		if reaction, err = w.api.DecryptReaction(ctx, evt); err != nil {
			return nil
		}
		if reaction.Key == nil {
			reaction.Key = msg.GetEncReactionMessage().GetTargetMessageKey()
		}
	}
	if reaction != nil {
		return func(s *Store) error {
			return s.SetReaction(ctx, chat, reaction.GetKey().GetID(), sender.String(), reaction.GetText(), info.Timestamp)
		}
	}
	if pu := msg.GetPollUpdateMessage(); pu != nil {
		vote, err := w.api.DecryptPollVote(ctx, evt)
		if err != nil {
			w.log.Warn().Err(err).Msg("cannot decrypt poll vote")
			return nil
		}
		return func(s *Store) error {
			return s.SetPollVote(ctx, chat, pu.GetPollCreationMessageKey().GetID(), sender.String(), hexes(vote.GetSelectedOptions()), info.Timestamp)
		}
	}

	content := extractContent(msg)
	if content.Kind == "" {
		return nil // key distribution and other plumbing
	}
	m := &StoredMessage{
		ChatJID: chat, ID: info.ID, SenderJID: sender.String(), FromMe: info.IsFromMe,
		Timestamp: info.Timestamp, PushName: info.PushName,
		Kind: content.Kind, Text: content.Text, QuotedID: content.QuotedID,
		FileName: content.FileName, Size: content.Size, Seconds: content.Seconds,
	}
	if content.Downloadable {
		m.Raw, _ = proto.Marshal(msg)
	}
	var extra []func(*Store) error
	if web := evt.SourceWebMsg; web != nil {
		m.Starred = web.GetStarred()
		if m.FromMe {
			m.Status = max(0, int(web.GetStatus())-1) // SERVER_ACK=2 -> sent=1, and so on
		}
		who := func(k *waCommon.MessageKey) string {
			if k.GetFromMe() {
				return w.me().String()
			}
			if p, err := types.ParseJID(k.GetParticipant()); err == nil && !p.IsEmpty() {
				return w.canonical(ctx, p, types.EmptyJID).String()
			}
			return chat
		}
		for _, r := range web.GetReactions() {
			by, emoji, ts := who(r.GetKey()), r.GetText(), time.UnixMilli(r.GetSenderTimestampMS())
			extra = append(extra, func(s *Store) error { return s.SetReaction(ctx, chat, info.ID, by, emoji, ts) })
		}
		for _, p := range web.GetPollUpdates() {
			by, opts, ts := who(p.GetPollUpdateMessageKey()), hexes(p.GetVote().GetSelectedOptions()), time.UnixMilli(p.GetSenderTimestampMS())
			extra = append(extra, func(s *Store) error { return s.SetPollVote(ctx, chat, info.ID, by, opts, ts) })
		}
	} else if m.FromMe {
		m.Status = 1
	}
	wire := info.Chat.ToNonAD().String()
	return func(s *Store) error {
		isNew := live && !s.Exists(ctx, chat, m.ID)
		if err := s.TouchChat(ctx, chat, info.IsGroup, m.Timestamp); err != nil {
			return err
		}
		if err := s.SetWireJID(ctx, chat, wire); err != nil {
			return err
		}
		if err := s.UpsertMessage(ctx, m); err != nil {
			return err
		}
		for _, fn := range extra {
			if err := fn(s); err != nil {
				return err
			}
		}
		switch {
		case !isNew:
			return nil
		case m.FromMe: // answering from any device implies having read the chat
			return s.SetUnread(ctx, chat, 0)
		default:
			return s.AddUnread(ctx, chat)
		}
	}
}

func hexes(hashes [][]byte) []string {
	out := make([]string, len(hashes))
	for i, h := range hashes {
		out[i] = hex.EncodeToString(h)
	}
	return out
}

func (w *WA) ingestReceipt(ctx context.Context, evt *events.Receipt) {
	status := 0
	switch evt.Type {
	case types.ReceiptTypeDelivered:
		status = 2
	case types.ReceiptTypeRead, types.ReceiptTypeReadSelf:
		status = 3
	case types.ReceiptTypePlayed:
		status = 4
	default:
		return
	}
	var alt types.JID
	if !evt.IsGroup {
		alt = evt.SenderAlt
		if evt.IsFromMe {
			alt = evt.RecipientAlt
		}
	}
	chat := w.canonical(ctx, evt.Chat, alt).String()
	if evt.IsFromMe { // read on another of the user's devices
		if status == 3 {
			for _, id := range evt.MessageIDs {
				if m, err := w.store.Message(ctx, chat, id); err == nil {
					_ = w.store.ReadUpTo(ctx, chat, m.Timestamp)
				}
			}
		}
		return
	}
	if err := w.store.Batch(ctx, func(s *Store) error { return s.SetStatus(ctx, chat, evt.MessageIDs, status) }); err != nil {
		w.log.Warn().Err(err).Msg("failed to store receipt")
	}
}

func (w *WA) ingestCall(ctx context.Context, c types.BasicCallMeta) {
	from := w.canonical(ctx, c.CallCreator, c.CallCreatorAlt)
	chat, group := from, false
	if !c.GroupJID.IsEmpty() {
		chat, group = c.GroupJID, true
	}
	if me := w.me(); from.IsEmpty() || from == me {
		return
	}
	w.save(ctx, c.CallID, func(s *Store) error {
		if err := s.TouchChat(ctx, chat.String(), group, c.Timestamp); err != nil {
			return err
		}
		return s.UpsertMessage(ctx, &StoredMessage{ChatJID: chat.String(), ID: c.CallID, SenderJID: from.String(),
			Timestamp: c.Timestamp, Kind: "call", Text: "Incoming call"})
	})
}

func (w *WA) ingestHistory(ctx context.Context, data *waHistorySync.HistorySync) {
	const batch = 500 // short transactions: the live connection shares the write lock
	var n int
	var writes []func(*Store) error
	flush := func() {
		if len(writes) == 0 {
			return
		}
		err := w.store.Batch(ctx, func(s *Store) error {
			for _, fn := range writes {
				if err := fn(s); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			w.log.Warn().Err(err).Msg("failed to store history batch")
		}
		writes = writes[:0]
	}
	onDemand := data.GetSyncType() == waHistorySync.HistorySync_ON_DEMAND
	for _, conv := range data.GetConversations() {
		rawChat, err := types.ParseJID(conv.GetID())
		if err != nil {
			continue
		}
		alt, _ := types.ParseJID(conv.GetPnJID())
		jid := w.canonical(ctx, rawChat, alt)
		if jid.Server == types.BroadcastServer || jid.Server == types.NewsletterServer {
			continue
		}
		chat, isGroup := jid.String(), jid.Server == types.GroupServer
		name := conv.GetName()
		if name == "" {
			name = conv.GetDisplayName()
		}
		last, unread := conv.GetConversationTimestamp(), int(conv.GetUnreadCount())
		if unread == 0 && conv.GetMarkedAsUnread() {
			unread = 1
		}
		writes = append(writes, func(s *Store) error {
			if err := s.SetChatName(ctx, chat, isGroup, name); err != nil {
				return err
			}
			if last > 0 {
				if err := s.TouchChat(ctx, chat, isGroup, time.Unix(int64(last), 0)); err != nil {
					return err
				}
			}
			if onDemand {
				return nil // old messages: the current unread count stands
			}
			return s.SetUnread(ctx, chat, unread)
		})
		for _, hm := range conv.GetMessages() {
			evt, err := w.Client.ParseWebMessage(rawChat, hm.GetMessage())
			if err != nil {
				continue
			}
			// DM events carry the phone number so the chat resolves without a lookup.
			if !isGroup && !alt.IsEmpty() {
				evt.Info.SenderAlt, evt.Info.RecipientAlt = alt, alt
			}
			if write := w.prepare(ctx, evt, false); write != nil {
				writes = append(writes, write)
				n++
			}
			if len(writes) >= batch {
				flush()
			}
		}
	}
	flush()
	w.historyMessages.Add(int64(n))
	w.lastHistoryEvt.Store(time.Now().UnixNano())
	w.synced(ctx)
}
