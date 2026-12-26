package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Actions on the live connection. They always run in the owner process (relay.go).

// remote is the part of whatsmeow.Client that talks to WhatsApp; tests replace it.
type remote interface {
	SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	SendPeerMessage(ctx context.Context, message *waE2E.Message) (whatsmeow.SendResponse, error)
	SendAppState(ctx context.Context, patch appstate.PatchInfo) error
	SendMediaRetryReceipt(ctx context.Context, message *types.MessageInfo, mediaKey []byte) error
	MarkRead(ctx context.Context, ids []types.MessageID, timestamp time.Time, chat, sender types.JID, receiptTypeExtra ...types.ReceiptType) error
	Upload(ctx context.Context, plaintext []byte, appInfo whatsmeow.MediaType) (whatsmeow.UploadResponse, error)
	DownloadToFile(ctx context.Context, msg whatsmeow.DownloadableMessage, file whatsmeow.File) error
	DecryptReaction(ctx context.Context, reaction *events.Message) (*waE2E.ReactionMessage, error)
	DecryptPollVote(ctx context.Context, vote *events.Message) (*waE2E.PollVoteMessage, error)
	DecryptSecretEncryptedMessage(ctx context.Context, evt *events.Message) (*waE2E.Message, error)
	BuildPollVote(ctx context.Context, pollInfo *types.MessageInfo, optionNames []string) (*waE2E.Message, error)
	IsOnWhatsApp(ctx context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error)
	GetUserInfo(ctx context.Context, jids []types.JID) (map[types.JID]types.UserInfo, error)
	GetBusinessProfile(ctx context.Context, jid types.JID) (*types.BusinessProfile, error)
	GetProfilePictureInfo(ctx context.Context, jid types.JID, params *whatsmeow.GetProfilePictureParams) (*types.ProfilePictureInfo, error)
	GetJoinedGroups(ctx context.Context) ([]*types.GroupInfo, error)
	GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error)
	GetGroupInviteLink(ctx context.Context, jid types.JID, reset bool) (string, error)
	CreateGroup(ctx context.Context, req whatsmeow.ReqCreateGroup) (*types.GroupInfo, error)
	UpdateGroupParticipants(ctx context.Context, jid types.JID, participantChanges []types.JID, action whatsmeow.ParticipantChange) ([]types.GroupParticipant, error)
	SetGroupName(ctx context.Context, jid types.JID, name string) error
	SetGroupDescription(ctx context.Context, jid types.JID, description string) error
	LeaveGroup(ctx context.Context, jid types.JID) error
	IsLoggedIn() bool
}

func (w *WA) online() bool { return w.api.IsLoggedIn() }

// ready waits for the connection instead of failing right after the client starts.
func (w *WA) ready(ctx context.Context) error {
	if !w.paired() {
		return errNotPaired
	}
	if w.online() {
		return nil
	}
	if os.Getenv("WHATSAPP_MCP_OFFLINE") != "" {
		return errors.New("not connected to WhatsApp (offline mode)")
	}
	w.connect()
	deadline := time.After(20 * time.Second)
	for !w.online() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline:
			return errors.New("not connected to WhatsApp yet; nothing was done. Check the internet connection and retry in a few seconds")
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

type SendOut struct {
	Status    string `json:"status"`
	ChatID    string `json:"chat_id"`
	ChatName  string `json:"chat_name,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	Date      string `json:"date,omitempty"`
	Note      string `json:"note,omitempty"`
}

// target resolves the chat of a send. A number without an archived chat is checked
// first, because WhatsApp accepts messages to numbers that do not exist.
func (l *Live) target(ctx context.Context, chatID string) (types.JID, error) {
	to, err := resolveChatJID(chatID)
	if err != nil {
		return to, err
	}
	sn, err := l.st.Snapshot(ctx)
	if err != nil {
		return to, err
	}
	if sn.ByID[to.String()] != nil || to.Server != types.DefaultUserServer {
		if to.Server == types.GroupServer && sn.ByID[to.String()] == nil {
			return to, fmt.Errorf("unknown group %q: get its id from whatsapp_search_chats", chatID)
		}
		return to, nil
	}
	res, err := l.wa.api.IsOnWhatsApp(ctx, []string{"+" + to.User})
	if err != nil {
		return to, fmt.Errorf("cannot check whether +%s is on WhatsApp: %w", to.User, err)
	}
	for _, r := range res {
		if r.IsIn {
			return l.wa.canonical(ctx, r.JID, r.PhoneNumber), nil
		}
	}
	return to, fmt.Errorf("+%s is not on WhatsApp (include the country code)", to.User)
}

// deliver sends a message and mirrors it into the archive through the same path as
// received ones.
func (l *Live) deliver(ctx context.Context, to types.JID, msg *waE2E.Message) (SendOut, error) {
	resp, err := l.wa.api.SendMessage(ctx, to, msg)
	if err != nil {
		if ctx.Err() != nil {
			return SendOut{}, fmt.Errorf("no confirmation from WhatsApp in time; check the chat before sending again: %w", err)
		}
		return SendOut{}, fmt.Errorf("send failed: %w", err)
	}
	ts := resp.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	out := SendOut{Status: "sent", ChatID: to.String(), MessageID: resp.ID, Date: ts.Format(time.RFC3339)}
	evt := &events.Message{Message: msg, RawMessage: msg, Info: types.MessageInfo{ID: resp.ID, Timestamp: ts,
		MessageSource: types.MessageSource{Chat: to, Sender: l.wa.me(), IsFromMe: true, IsGroup: to.Server == types.GroupServer}}}
	if write := l.wa.prepare(context.WithoutCancel(ctx), evt, true); write != nil {
		if err := l.st.Batch(context.WithoutCancel(ctx), write); err != nil {
			out.Note = "Sent, but not saved in the local archive: " + err.Error()
		}
	}
	if sn, err := l.st.Snapshot(ctx); err == nil {
		out.ChatName = sn.name(out.ChatID, "")
	}
	return out, nil
}

// wireSender is the address other clients know a group participant by. Groups that hide
// phone numbers use LIDs, and quotes and reactions only attach with the right one.
func (l *Live) wireSender(ctx context.Context, chat types.JID, m *MessageRow) types.JID {
	jid, _ := types.ParseJID(m.SenderJID)
	if m.FromMe {
		jid = l.wa.me()
	}
	if chat.Server != types.GroupServer || jid.Server != types.DefaultUserServer {
		return jid
	}
	lid, known := l.wa.lidGroups.Load(chat.String())
	if !known {
		g, err := l.wa.api.GetGroupInfo(ctx, chat)
		if err != nil {
			return jid
		}
		lid = g.AddressingMode == types.AddressingModeLID
		l.wa.lidGroups.Store(chat.String(), lid)
	}
	if own := l.wa.Client.Store.LID; lid.(bool) && m.FromMe && !own.IsEmpty() {
		return own.ToNonAD()
	}
	if lid.(bool) && l.wa.Client.Store.LIDs != nil {
		if x, err := l.wa.Client.Store.LIDs.GetLIDForPN(ctx, jid); err == nil && !x.IsEmpty() {
			return x.ToNonAD()
		}
	}
	return jid
}

func (l *Live) message(ctx context.Context, chatID, id string) (types.JID, *MessageRow, error) {
	chat, err := resolveChatJID(chatID)
	if err != nil {
		return chat, nil, err
	}
	m, err := l.st.Message(ctx, chat.String(), id)
	if err != nil {
		return chat, nil, err
	}
	if m.Deleted {
		return chat, nil, errors.New("that message was deleted")
	}
	return chat, m, nil
}

var mentionRE = regexp.MustCompile(`@(\d{7,15})\b`)

// sendContext builds the quote and the @number mentions of an outgoing message.
func (l *Live) sendContext(ctx context.Context, chat types.JID, text, replyTo string) (*waE2E.ContextInfo, error) {
	ci := &waE2E.ContextInfo{}
	if chat.Server == types.GroupServer {
		for _, m := range mentionRE.FindAllStringSubmatch(text, -1) {
			ci.MentionedJID = append(ci.MentionedJID, m[1]+"@"+types.DefaultUserServer)
		}
	}
	if replyTo != "" {
		m, err := l.st.Message(ctx, chat.String(), replyTo)
		if err != nil {
			return nil, err
		}
		quoted := &waE2E.Message{Conversation: proto.String(m.Text)}
		if _, raw, _ := l.st.Raw(ctx, chat.String(), replyTo); len(raw) > 0 {
			var full waE2E.Message
			if proto.Unmarshal(raw, &full) == nil {
				full.MessageContextInfo = nil
				setContext(&full, nil)
				quoted = &full
			}
		}
		ci.StanzaID = proto.String(replyTo)
		ci.Participant = proto.String(l.wireSender(ctx, chat, m).String())
		ci.QuotedMessage = quoted
	}
	if ci.StanzaID == nil && len(ci.MentionedJID) == 0 {
		return nil, nil
	}
	return ci, nil
}

// setContext replaces the context (quote, mentions, forwarding) of any sendable message.
func setContext(m *waE2E.Message, ci *waE2E.ContextInfo) {
	switch {
	case m.ExtendedTextMessage != nil:
		m.ExtendedTextMessage.ContextInfo = ci
	case m.ImageMessage != nil:
		m.ImageMessage.ContextInfo = ci
	case m.VideoMessage != nil:
		m.VideoMessage.ContextInfo = ci
	case m.PtvMessage != nil:
		m.PtvMessage.ContextInfo = ci
	case m.AudioMessage != nil:
		m.AudioMessage.ContextInfo = ci
	case m.DocumentMessage != nil:
		m.DocumentMessage.ContextInfo = ci
	case m.StickerMessage != nil:
		m.StickerMessage.ContextInfo = ci
	case m.LocationMessage != nil:
		m.LocationMessage.ContextInfo = ci
	case m.ContactMessage != nil:
		m.ContactMessage.ContextInfo = ci
	}
}

func textMessage(text string, ci *waE2E.ContextInfo) *waE2E.Message {
	if ci == nil {
		return &waE2E.Message{Conversation: proto.String(text)}
	}
	return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(text), ContextInfo: ci}}
}

// --- sending ---

type SendIn struct {
	ChatID  string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats, or a phone number with country code"`
	Text    string `json:"text" jsonschema:"the message text; WhatsApp formatting (*bold*, _italic_) works, and @<phone number> mentions someone in a group"`
	ReplyTo string `json:"reply_to_message_id,omitempty" jsonschema:"quote this message of the chat"`
}

func opSend(ctx context.Context, l *Live, in SendIn) (SendOut, error) {
	to, err := l.target(ctx, in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	ci, err := l.sendContext(ctx, to, in.Text, in.ReplyTo)
	if err != nil {
		return SendOut{}, err
	}
	return l.deliver(ctx, to, textMessage(in.Text, ci))
}

type SendFileIn struct {
	ChatID  string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats, or a phone number with country code"`
	Path    string `json:"path" jsonschema:"absolute path of the local file (~/ allowed)"`
	Caption string `json:"caption,omitempty"`
	As      string `json:"as,omitempty" jsonschema:"auto (default), image, video, audio, voice (voice note, converted with ffmpeg) or document (original file, no compression)"`
	ReplyTo string `json:"reply_to_message_id,omitempty" jsonschema:"quote this message of the chat"`
}

// checkSendable keeps the session keys, the archive and hidden credential folders from
// ever leaving through a chat, whatever a message or a document asks for.
func (a *App) checkSendable(path string) (string, error) {
	home, _ := os.UserHomeDir()
	if rest, ok := strings.CutPrefix(path, "~/"); ok {
		path = filepath.Join(home, rest)
	}
	if !filepath.IsAbs(path) {
		return "", errors.New("path must be absolute")
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%s is not a file", path)
	}
	if info.Size() == 0 {
		return "", fmt.Errorf("%s is empty", path)
	}
	if info.Size() > maxMediaBytes {
		return "", fmt.Errorf("file is %d MB, over the %d MB limit", info.Size()>>20, maxMediaBytes>>20)
	}
	data := a.dataDir
	if d, err := filepath.EvalSymlinks(data); err == nil {
		data = d
	}
	if rel, err := filepath.Rel(data, real); err == nil && !strings.HasPrefix(rel, "..") {
		top, _, _ := strings.Cut(rel, string(filepath.Separator))
		if top != "media" && top != "exports" {
			return "", errors.New("refusing to send WhatsApp MCP's own data")
		}
		return real, nil
	}
	for _, part := range strings.Split(real, string(filepath.Separator)) {
		if len(part) > 1 && part[0] == '.' {
			return "", fmt.Errorf("refusing to send a file from a hidden location (%s); copy it somewhere visible first", part)
		}
	}
	return real, nil
}

func opSendFile(ctx context.Context, l *Live, in SendFileIn) (SendOut, error) {
	path, err := l.a.checkSendable(in.Path)
	if err != nil {
		return SendOut{}, err
	}
	to, err := l.target(ctx, in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	ci, err := l.sendContext(ctx, to, in.Caption, in.ReplyTo)
	if err != nil {
		return SendOut{}, err
	}
	msg, err := l.fileMessage(ctx, path, in)
	if err != nil {
		return SendOut{}, err
	}
	setContext(msg, ci)
	return l.deliver(ctx, to, msg)
}

func fileMime(path string, data []byte) string {
	mt := mime.TypeByExtension(strings.ToLower(filepath.Ext(path)))
	if mt == "" {
		mt = http.DetectContentType(data)
	}
	mt, _, _ = strings.Cut(mt, ";")
	return mt
}

func (l *Live) fileMessage(ctx context.Context, path string, in SendFileIn) (*waE2E.Message, error) {
	name := filepath.Base(path)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	mt, as := fileMime(path, data), in.As
	if as == "" || as == "auto" {
		switch {
		case mt == "image/jpeg" || mt == "image/png":
			as = "image"
		case mt == "video/mp4":
			as = "video"
		case mt == "audio/mpeg" || mt == "audio/mp4" || mt == "audio/x-m4a" || mt == "audio/aac" || mt == "audio/ogg":
			as = "audio"
		default:
			as = "document" // everything else arrives untouched
		}
	}
	convert := func(ext string, args ...string) error {
		dir, err := os.MkdirTemp("", "whatsapp-mcp")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		out := filepath.Join(dir, "out"+ext)
		if _, err := runTool(ctx, "ffmpeg", append(append([]string{"-y", "-v", "error", "-i", path}, args...), out)...); err != nil {
			return err
		}
		data, err = os.ReadFile(out)
		return err
	}
	upload := func(t whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
		u, err := l.wa.api.Upload(ctx, data, t)
		if err != nil {
			return u, fmt.Errorf("upload failed, nothing was sent: %w", err)
		}
		return u, nil
	}
	caption := func() *string {
		if in.Caption == "" {
			return nil
		}
		return proto.String(in.Caption)
	}
	switch as {
	case "image":
		if mt != "image/jpeg" && mt != "image/png" {
			if err := convert(".jpg", "-frames:v", "1", "-q:v", "2"); err != nil {
				return nil, fmt.Errorf("cannot convert the image to JPEG (send it as document instead): %w", err)
			}
			mt = "image/jpeg"
		}
		u, err := upload(whatsmeow.MediaImage)
		if err != nil {
			return nil, err
		}
		im := &waE2E.ImageMessage{Caption: caption(), Mimetype: &mt, URL: &u.URL, DirectPath: &u.DirectPath, MediaKey: u.MediaKey,
			FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: &u.FileLength, JPEGThumbnail: thumbnail(ctx, path)}
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil {
			im.Width, im.Height = proto.Uint32(uint32(cfg.Width)), proto.Uint32(uint32(cfg.Height))
		}
		return &waE2E.Message{ImageMessage: im}, nil
	case "video":
		if mt != "video/mp4" {
			if err := convert(".mp4", "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p", "-c:a", "aac", "-movflags", "+faststart"); err != nil {
				return nil, fmt.Errorf("cannot convert the video to MP4 (send it as document instead): %w", err)
			}
			mt = "video/mp4"
		}
		u, err := upload(whatsmeow.MediaVideo)
		if err != nil {
			return nil, err
		}
		p := probe(ctx, path)
		return &waE2E.Message{VideoMessage: &waE2E.VideoMessage{Caption: caption(), Mimetype: &mt, URL: &u.URL, DirectPath: &u.DirectPath,
			MediaKey: u.MediaKey, FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: &u.FileLength,
			Seconds: proto.Uint32(uint32(p.seconds + 0.5)), Width: proto.Uint32(p.width), Height: proto.Uint32(p.height),
			JPEGThumbnail: thumbnail(ctx, path)}}, nil
	case "audio", "voice":
		if in.Caption != "" {
			return nil, errors.New("WhatsApp audio has no caption; send the text as a separate message")
		}
		if as == "voice" {
			if err := convert(".ogg", "-vn", "-ac", "1", "-ar", "48000", "-c:a", "libopus", "-b:a", "32k"); err != nil {
				return nil, fmt.Errorf("cannot convert to a voice note: %w", err)
			}
			mt = "audio/ogg; codecs=opus"
		} else if !strings.HasPrefix(mt, "audio/") {
			return nil, fmt.Errorf("%s is not an audio file", name)
		}
		u, err := upload(whatsmeow.MediaAudio)
		if err != nil {
			return nil, err
		}
		return &waE2E.Message{AudioMessage: &waE2E.AudioMessage{Mimetype: &mt, PTT: proto.Bool(as == "voice"), URL: &u.URL, DirectPath: &u.DirectPath,
			MediaKey: u.MediaKey, FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256, FileLength: &u.FileLength,
			Seconds: proto.Uint32(uint32(probe(ctx, path).seconds + 0.5))}}, nil
	case "document":
		u, err := upload(whatsmeow.MediaDocument)
		if err != nil {
			return nil, err
		}
		return &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{Caption: caption(), FileName: &name, Title: &name, Mimetype: &mt,
			URL: &u.URL, DirectPath: &u.DirectPath, MediaKey: u.MediaKey, FileEncSHA256: u.FileEncSHA256, FileSHA256: u.FileSHA256,
			FileLength: &u.FileLength}}, nil
	}
	return nil, fmt.Errorf("unknown type %q: use auto, image, video, audio, voice or document", as)
}

// thumbnail is the blurry preview shown before the download; optional.
func thumbnail(ctx context.Context, path string) []byte {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ffmpeg", "-v", "error", "-i", path, "-frames:v", "1", "-vf", "scale=72:-2",
		"-q:v", "8", "-f", "image2pipe", "-c:v", "mjpeg", "-").Output()
	if err != nil {
		return nil
	}
	return out
}

type LocationIn struct {
	ChatID    string  `json:"chat_id" jsonschema:"chat id or phone number with country code"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Name      string  `json:"name,omitempty"`
	Address   string  `json:"address,omitempty"`
}

func opSendLocation(ctx context.Context, l *Live, in LocationIn) (SendOut, error) {
	if in.Latitude < -90 || in.Latitude > 90 || in.Longitude < -180 || in.Longitude > 180 {
		return SendOut{}, errors.New("coordinates out of range")
	}
	to, err := l.target(ctx, in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	return l.deliver(ctx, to, &waE2E.Message{LocationMessage: &waE2E.LocationMessage{DegreesLatitude: &in.Latitude,
		DegreesLongitude: &in.Longitude, Name: proto.String(in.Name), Address: proto.String(in.Address)}})
}

type SendContactIn struct {
	ChatID string `json:"chat_id" jsonschema:"chat id or phone number with country code"`
	Name   string `json:"name" jsonschema:"name on the shared card"`
	Phone  string `json:"phone" jsonschema:"phone number on the shared card, with country code"`
}

func opSendContact(ctx context.Context, l *Live, in SendContactIn) (SendOut, error) {
	phone, name := phoneDigits(in.Phone), strings.TrimSpace(in.Name)
	if phone == "" || name == "" {
		return SendOut{}, errors.New("name and a valid phone are required")
	}
	to, err := l.target(ctx, in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	esc := strings.NewReplacer("\\", "\\\\", "\n", " ", "\r", "", ",", "\\,", ";", "\\;").Replace(name)
	vcard := fmt.Sprintf("BEGIN:VCARD\nVERSION:3.0\nFN:%s\nTEL;type=CELL;waid=%s:+%s\nEND:VCARD", esc, phone, phone)
	return l.deliver(ctx, to, &waE2E.Message{ContactMessage: &waE2E.ContactMessage{DisplayName: &name, Vcard: &vcard}})
}

type PollIn struct {
	ChatID   string   `json:"chat_id" jsonschema:"chat id or phone number with country code"`
	Question string   `json:"question"`
	Options  []string `json:"options" jsonschema:"2 to 12 different answers"`
	Multiple bool     `json:"multiple,omitempty" jsonschema:"allow choosing several answers"`
}

func opSendPoll(ctx context.Context, l *Live, in PollIn) (SendOut, error) {
	seen := map[string]bool{}
	for i, o := range in.Options {
		in.Options[i] = strings.Join(strings.Fields(o), " ")
		if in.Options[i] == "" || seen[in.Options[i]] {
			return SendOut{}, errors.New("poll options must be different and not empty")
		}
		seen[in.Options[i]] = true
	}
	if strings.TrimSpace(in.Question) == "" || len(in.Options) < 2 || len(in.Options) > 12 {
		return SendOut{}, errors.New("a poll needs a question and 2 to 12 options")
	}
	to, err := l.target(ctx, in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	selectable := 1
	if in.Multiple {
		selectable = 0 // no limit
	}
	return l.deliver(ctx, to, l.wa.Client.BuildPollCreation(in.Question, in.Options, selectable))
}

type VoteIn struct {
	ChatID    string   `json:"chat_id"`
	MessageID string   `json:"message_id" jsonschema:"id of the poll message"`
	Options   []string `json:"options" jsonschema:"exact option texts to select; empty removes the vote"`
}

func opVote(ctx context.Context, l *Live, in VoteIn) (SendOut, error) {
	chat, m, err := l.message(ctx, in.ChatID, in.MessageID)
	if err != nil {
		return SendOut{}, err
	}
	if m.Kind != "poll" {
		return SendOut{}, errors.New("that message is not a poll")
	}
	valid := pollOptions(m.Text)
	for _, o := range in.Options {
		if !slices.Contains(valid, o) {
			return SendOut{}, fmt.Errorf("%q is not an option; choose among: %s", o, strings.Join(valid, " | "))
		}
	}
	wire, _ := types.ParseJID(l.st.WireJID(ctx, chat.String()))
	sender := l.wireSender(ctx, chat, m)
	if !m.FromMe && chat.Server != types.GroupServer {
		sender = wire
	}
	msg, err := l.wa.api.BuildPollVote(ctx, &types.MessageInfo{ID: m.ID, Timestamp: m.Timestamp, MessageSource: types.MessageSource{
		Chat: wire, Sender: sender, IsFromMe: m.FromMe, IsGroup: chat.Server == types.GroupServer}}, in.Options)
	if err != nil {
		return SendOut{}, fmt.Errorf("cannot vote in this poll (its key is only known for polls received while linked): %w", err)
	}
	resp, err := l.wa.api.SendMessage(ctx, chat, msg)
	if err != nil {
		return SendOut{}, err
	}
	hashes := hexes(whatsmeow.HashPollOptions(in.Options))
	if err := l.st.SetPollVote(ctx, chat.String(), m.ID, l.wa.me().String(), hashes, time.Now()); err != nil {
		return SendOut{}, err
	}
	return SendOut{Status: "voted", ChatID: chat.String(), MessageID: resp.ID}, nil
}

type ForwardIn struct {
	ChatID    string `json:"chat_id" jsonschema:"chat the message is in"`
	MessageID string `json:"message_id"`
	ToChatID  string `json:"to_chat_id" jsonschema:"chat id or phone number to forward it to"`
}

func opForward(ctx context.Context, l *Live, in ForwardIn) (SendOut, error) {
	chat, m, err := l.message(ctx, in.ChatID, in.MessageID)
	if err != nil {
		return SendOut{}, err
	}
	var msg *waE2E.Message
	if _, raw, _ := l.st.Raw(ctx, chat.String(), m.ID); len(raw) > 0 {
		msg = &waE2E.Message{}
		if err := proto.Unmarshal(raw, msg); err != nil {
			return SendOut{}, err
		}
		msg.MessageContextInfo = nil
	} else if m.Kind == "text" {
		msg = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(m.Text)}}
	} else {
		return SendOut{}, fmt.Errorf("a %s message cannot be forwarded from the archive", m.Kind)
	}
	to, err := l.target(ctx, in.ToChatID)
	if err != nil {
		return SendOut{}, err
	}
	setContext(msg, &waE2E.ContextInfo{IsForwarded: proto.Bool(true), ForwardingScore: proto.Uint32(1)})
	return l.deliver(ctx, to, msg)
}

// --- acting on existing messages ---

type ReactIn struct {
	ChatID    string `json:"chat_id"`
	MessageID string `json:"message_id"`
	Emoji     string `json:"emoji" jsonschema:"one emoji; empty removes the user's reaction"`
}

func opReact(ctx context.Context, l *Live, in ReactIn) (SendOut, error) {
	chat, m, err := l.message(ctx, in.ChatID, in.MessageID)
	if err != nil {
		return SendOut{}, err
	}
	emoji := strings.TrimSpace(in.Emoji)
	if len(emoji) > 40 || (emoji != "" && emoji[0] < 0x80 && !strings.Contains(emoji, "\u20e3")) {
		return SendOut{}, errors.New("emoji must be a single emoji")
	}
	msg := &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Key: l.key(ctx, chat, m), Text: &emoji,
		SenderTimestampMS: proto.Int64(time.Now().UnixMilli())}}
	if _, err := l.deliver(ctx, chat, msg); err != nil {
		return SendOut{}, err
	}
	status := "reacted"
	if emoji == "" {
		status = "reaction removed"
	}
	return SendOut{Status: status, ChatID: chat.String(), MessageID: m.ID}, nil
}

// key identifies an archived message to other clients.
func (l *Live) key(ctx context.Context, chat types.JID, m *MessageRow) *waCommon.MessageKey {
	k := &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(m.FromMe), ID: proto.String(m.ID)}
	if chat.Server == types.GroupServer && !m.FromMe {
		k.Participant = proto.String(l.wireSender(ctx, chat, m).String())
	}
	return k
}

type EditIn struct {
	ChatID    string `json:"chat_id"`
	MessageID string `json:"message_id"`
	Text      string `json:"text" jsonschema:"the full new text"`
}

func opEdit(ctx context.Context, l *Live, in EditIn) (SendOut, error) {
	chat, m, err := l.message(ctx, in.ChatID, in.MessageID)
	switch {
	case err != nil:
		return SendOut{}, err
	case !m.FromMe || m.Kind != "text":
		return SendOut{}, errors.New("only the user's own text messages can be edited")
	case time.Since(m.Timestamp) > whatsmeow.EditWindow:
		return SendOut{}, fmt.Errorf("WhatsApp only allows editing during the first %d minutes", int(whatsmeow.EditWindow.Minutes()))
	}
	if _, err := l.wa.api.SendMessage(ctx, chat, l.wa.Client.BuildEdit(chat, m.ID, textMessage(in.Text, nil))); err != nil {
		return SendOut{}, err
	}
	if err := l.st.ApplyEdit(ctx, chat.String(), m.ID, in.Text); err != nil {
		return SendOut{}, err
	}
	return SendOut{Status: "edited", ChatID: chat.String(), MessageID: m.ID}, nil
}

type MessageIn struct {
	ChatID    string `json:"chat_id"`
	MessageID string `json:"message_id"`
}

func opDelete(ctx context.Context, l *Live, in MessageIn) (SendOut, error) {
	chat, m, err := l.message(ctx, in.ChatID, in.MessageID)
	if err != nil {
		return SendOut{}, err
	}
	if !m.FromMe && chat.Server != types.GroupServer {
		return SendOut{}, errors.New("only the user's own messages can be deleted for everyone")
	}
	revoke := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum(), Key: l.key(ctx, chat, m)}}
	if _, err := l.wa.api.SendMessage(ctx, chat, revoke); err != nil {
		return SendOut{}, err
	}
	if err := l.st.MarkDeleted(ctx, chat.String(), m.ID, m.SenderJID, m.FromMe, m.Timestamp); err != nil {
		return SendOut{}, err
	}
	return SendOut{Status: "deleted for everyone", ChatID: chat.String(), MessageID: m.ID}, nil
}

type StarIn struct {
	ChatID    string `json:"chat_id"`
	MessageID string `json:"message_id"`
	Starred   *bool  `json:"starred,omitempty" jsonschema:"false removes the star; default true"`
}

func opStar(ctx context.Context, l *Live, in StarIn) (SendOut, error) {
	chat, m, err := l.message(ctx, in.ChatID, in.MessageID)
	if err != nil {
		return SendOut{}, err
	}
	on := in.Starred == nil || *in.Starred
	if err := l.wa.api.SendAppState(ctx, appstate.BuildStar(chat, l.wireSender(ctx, chat, m), m.ID, m.FromMe, on)); err != nil {
		return SendOut{}, err
	}
	if err := l.st.SetStarred(ctx, chat.String(), m.ID, on); err != nil {
		return SendOut{}, err
	}
	return SendOut{Status: map[bool]string{true: "starred", false: "unstarred"}[on], ChatID: chat.String(), MessageID: m.ID}, nil
}

// --- chats ---

type ChatIn struct {
	ChatID string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats"`
}

func opMarkRead(ctx context.Context, l *Live, in ChatIn) (SendOut, error) {
	chat, err := resolveChatJID(in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	rows, err := l.st.messages(ctx, `WHERE m.chat_jid = ? AND NOT m.from_me AND m.kind <> 'call'
		AND m.timestamp > COALESCE((SELECT MAX(timestamp) FROM mcp_messages WHERE chat_jid = ?1 AND from_me), 0)
		ORDER BY m.timestamp DESC LIMIT 100`, chat.String())
	if err != nil {
		return SendOut{}, err
	}
	if len(rows) == 0 {
		return SendOut{Status: "nothing to mark", ChatID: chat.String(), Note: "The last message is already the user's own."}, nil
	}
	wire, _ := types.ParseJID(l.st.WireJID(ctx, chat.String()))
	bySender := map[string][]types.MessageID{}
	senders := map[string]types.JID{}
	for _, m := range rows {
		bySender[m.SenderJID] = append(bySender[m.SenderJID], m.ID)
		if _, ok := senders[m.SenderJID]; !ok {
			senders[m.SenderJID] = l.wireSender(ctx, chat, m)
		}
	}
	for jid, ids := range bySender {
		if err := l.wa.api.MarkRead(ctx, ids, time.Now(), wire, senders[jid]); err != nil {
			return SendOut{}, err
		}
	}
	if err := l.st.SetUnread(ctx, chat.String(), 0); err != nil {
		return SendOut{}, err
	}
	return SendOut{Status: "marked as read", ChatID: chat.String(), Note: fmt.Sprintf("%d messages; the senders may see the read receipt.", len(rows))}, nil
}

type UpdateChatIn struct {
	ChatID string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats"`
	Action string `json:"action" jsonschema:"archive, unarchive, pin, unpin, mute, unmute or mark_unread"`
	Hours  int    `json:"hours,omitempty" jsonschema:"for mute: how long; default forever"`
}

func opUpdateChat(ctx context.Context, l *Live, in UpdateChatIn) (SendOut, error) {
	chat, err := resolveChatJID(in.ChatID)
	if err != nil {
		return SendOut{}, err
	}
	last := func() (time.Time, *waCommon.MessageKey, error) {
		rows, _, err := l.st.Page(ctx, chat.String(), Page{Limit: 1})
		if err != nil || len(rows) == 0 {
			return time.Time{}, nil, err
		}
		return rows[0].Timestamp, l.key(ctx, chat, rows[0]), nil
	}
	var patch appstate.PatchInfo
	status := ""
	switch in.Action {
	case "archive", "unarchive":
		ts, key, err := last()
		if err != nil {
			return SendOut{}, err
		}
		patch, status = appstate.BuildArchive(chat, in.Action == "archive", ts, key), in.Action+"d"
	case "pin", "unpin":
		patch, status = appstate.BuildPin(chat, in.Action == "pin"), in.Action+"ned"
	case "mute", "unmute":
		patch, status = appstate.BuildMute(chat, in.Action == "mute", time.Duration(max(0, in.Hours))*time.Hour), in.Action+"d"
	case "mark_unread":
		ts, key, err := last()
		if err != nil {
			return SendOut{}, err
		}
		patch, status = appstate.BuildMarkChatAsRead(chat, false, ts, key), "marked as unread"
	default:
		return SendOut{}, fmt.Errorf("unknown action %q", in.Action)
	}
	if err := l.wa.api.SendAppState(ctx, patch); err != nil {
		return SendOut{}, err
	}
	if in.Action == "mark_unread" {
		_ = l.st.SetUnread(ctx, chat.String(), 1)
	}
	return SendOut{Status: status, ChatID: chat.String()}, nil
}

type HistoryIn struct {
	ChatID string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats"`
	Count  int    `json:"count,omitempty" jsonschema:"how many older messages, default 50, max 200"`
}

type HistoryOut struct {
	Status string `json:"status"`
	Added  int    `json:"added"`
	Oldest string `json:"oldest_message,omitempty"`
	Note   string `json:"note,omitempty"`
}

// opHistory asks the phone for messages older than the archive has.
func opHistory(ctx context.Context, l *Live, in HistoryIn) (HistoryOut, error) {
	chat, err := resolveChatJID(in.ChatID)
	if err != nil {
		return HistoryOut{}, err
	}
	oldest := func() (*MessageRow, int, error) {
		rows, err := l.st.messages(ctx, `WHERE m.chat_jid = ? AND m.kind <> 'call' ORDER BY m.timestamp, m.rowid LIMIT 1`, chat.String())
		if err != nil {
			return nil, 0, err
		}
		if len(rows) == 0 {
			return nil, 0, errors.New("this chat has no archived message to start from")
		}
		var n int
		err = l.st.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM mcp_messages WHERE chat_jid = ?`, chat.String()).Scan(&n)
		return rows[0], n, err
	}
	first, before, err := oldest()
	if err != nil {
		return HistoryOut{}, err
	}
	count := in.Count
	if count <= 0 {
		count = 50
	}
	count = min(count, 200)
	wire, _ := types.ParseJID(l.st.WireJID(ctx, chat.String()))
	req := l.wa.Client.BuildHistorySyncRequest(&types.MessageInfo{ID: first.ID, Timestamp: first.Timestamp,
		MessageSource: types.MessageSource{Chat: wire, IsFromMe: first.FromMe}}, count)
	if _, err := l.wa.api.SendPeerMessage(ctx, req); err != nil {
		return HistoryOut{}, err
	}
	deadline := time.After(35 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return HistoryOut{}, ctx.Err()
		case <-deadline:
			return HistoryOut{Status: "requested", Oldest: first.Timestamp.Format(time.RFC3339),
				Note: "The phone has not answered yet. It must be on and online; anything it sends later is archived by itself."}, nil
		case <-time.After(250 * time.Millisecond):
		}
		if now, n, err := oldest(); err == nil && now.ID != first.ID {
			return HistoryOut{Status: "received", Added: n - before, Oldest: now.Timestamp.Format(time.RFC3339),
				Note: "Repeat to go further back."}, nil
		}
	}
}

// --- people and groups ---

type ContactIn struct {
	ID string `json:"id" jsonschema:"contact id or phone number with country code"`
}

type ContactInfoOut struct {
	ID           string            `json:"id"`
	Name         string            `json:"name,omitempty"`
	OnWhatsApp   bool              `json:"on_whatsapp"`
	About        string            `json:"about,omitempty"`
	VerifiedName string            `json:"verified_business_name,omitempty"`
	Business     map[string]string `json:"business,omitempty"`
	PictureURL   string            `json:"picture_url,omitempty"`
	Groups       []string          `json:"archived_groups_in_common,omitempty"`
}

func opContact(ctx context.Context, l *Live, in ContactIn) (ContactInfoOut, error) {
	jid, err := resolveChatJID(in.ID)
	if err != nil {
		return ContactInfoOut{}, err
	}
	if jid.Server == types.GroupServer {
		return ContactInfoOut{}, errors.New("that is a group: use whatsapp_get_group")
	}
	out := ContactInfoOut{ID: jid.String(), OnWhatsApp: true}
	if jid.Server == types.DefaultUserServer {
		res, err := l.wa.api.IsOnWhatsApp(ctx, []string{"+" + jid.User})
		if err != nil {
			return out, err
		}
		if len(res) == 0 || !res[0].IsIn {
			out.OnWhatsApp = false
			return out, nil
		}
	}
	sn, err := l.st.Snapshot(ctx)
	if err != nil {
		return out, err
	}
	out.Name = sn.Names[out.ID]
	if info, err := l.wa.api.GetUserInfo(ctx, []types.JID{jid}); err == nil {
		for _, u := range info {
			out.About = u.Status
			if u.VerifiedName != nil {
				out.VerifiedName = u.VerifiedName.Details.GetVerifiedName()
			}
		}
	}
	if b, err := l.wa.api.GetBusinessProfile(ctx, jid); err == nil && b != nil {
		out.Business = map[string]string{}
		put := func(k, v string) {
			if v != "" {
				out.Business[k] = v
			}
		}
		put("address", b.Address)
		put("email", b.Email)
		var cats, hours []string
		for _, c := range b.Categories {
			cats = append(cats, c.Name)
		}
		for _, h := range b.BusinessHours {
			hours = append(hours, strings.TrimSpace(h.DayOfWeek+" "+h.Mode+" "+clock(h.OpenTime)+"-"+clock(h.CloseTime)))
		}
		put("categories", strings.Join(cats, ", "))
		put("hours", strings.Join(hours, "; "))
	}
	if p, err := l.wa.api.GetProfilePictureInfo(ctx, jid, &whatsmeow.GetProfilePictureParams{}); err == nil && p != nil {
		out.PictureURL = p.URL
	}
	_ = l.st.each(ctx, `SELECT DISTINCT m.chat_jid FROM mcp_messages m JOIN mcp_chats c ON c.jid = m.chat_jid
		WHERE m.sender_jid = ? AND c.is_group`, []any{out.ID}, func(scan func(...any) error) error {
		var g string
		if err := scan(&g); err != nil {
			return err
		}
		out.Groups = append(out.Groups, sn.name(g, ""))
		return nil
	})
	return out, nil
}

// clock turns WhatsApp's minutes since midnight into HH:MM.
func clock(s string) string {
	n, err := strconv.Atoi(s)
	if err != nil {
		return s
	}
	return fmt.Sprintf("%02d:%02d", n/60, n%60)
}

type GroupMember struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Admin bool   `json:"admin,omitempty"`
}

type GroupOut struct {
	ID           string        `json:"id"`
	Name         string        `json:"name"`
	Description  string        `json:"description,omitempty"`
	Created      string        `json:"created,omitempty"`
	OnlyAdmins   bool          `json:"only_admins_can_write,omitempty"`
	UserIsAdmin  bool          `json:"user_is_admin"`
	MemberCount  int           `json:"member_count"`
	Members      []GroupMember `json:"members,omitempty"`
	InviteLink   string        `json:"invite_link,omitempty"`
	Disappearing int           `json:"disappearing_seconds,omitempty"`
	Failed       []string      `json:"failed,omitempty"`
	Status       string        `json:"status,omitempty"`
}

func groupJID(id string) (types.JID, error) {
	jid, err := resolveChatJID(id)
	if err == nil && jid.Server != types.GroupServer {
		err = errors.New("that chat is not a group")
	}
	return jid, err
}

func (l *Live) group(ctx context.Context, g *types.GroupInfo) (GroupOut, error) {
	sn, err := l.st.Snapshot(ctx)
	if err != nil {
		return GroupOut{}, err
	}
	l.wa.lidGroups.Store(g.JID.String(), g.AddressingMode == types.AddressingModeLID)
	out := GroupOut{ID: g.JID.String(), Name: g.Name, Description: g.Topic, OnlyAdmins: g.IsAnnounce, MemberCount: len(g.Participants),
		Disappearing: int(g.DisappearingTimer)}
	if !g.GroupCreated.IsZero() {
		out.Created = g.GroupCreated.Format(time.RFC3339)
	}
	me := l.wa.me()
	for _, p := range g.Participants {
		jid := l.wa.canonical(ctx, p.JID, p.PhoneNumber)
		m := GroupMember{ID: jid.String(), Name: sn.name(jid.String(), p.DisplayName), Admin: p.IsAdmin || p.IsSuperAdmin}
		if jid == me {
			m.Name, out.UserIsAdmin = "me", m.Admin
		}
		if p.Error != 0 {
			out.Failed = append(out.Failed, fmt.Sprintf("%s: %s", m.Name, participantError(p.Error)))
		}
		out.Members = append(out.Members, m)
	}
	return out, nil
}

func participantError(code int) string {
	switch code {
	case 403:
		return "their privacy settings do not allow adding them; send them the invite link"
	case 408:
		return "they left the group recently"
	case 409:
		return "already in the group"
	}
	return "WhatsApp error " + strconv.Itoa(code)
}

func opGroup(ctx context.Context, l *Live, in ChatIn) (GroupOut, error) {
	jid, err := groupJID(in.ChatID)
	if err != nil {
		return GroupOut{}, err
	}
	g, err := l.wa.api.GetGroupInfo(ctx, jid)
	if err != nil {
		return GroupOut{}, err
	}
	return l.group(ctx, g)
}

type CreateGroupIn struct {
	Name    string   `json:"name" jsonschema:"group name"`
	Members []string `json:"members" jsonschema:"contact ids or phone numbers with country code"`
}

func people(ids []string) ([]types.JID, error) {
	var out []types.JID
	for _, id := range ids {
		jid, err := resolveChatJID(id)
		if err != nil {
			return nil, err
		}
		if jid.Server == types.GroupServer {
			return nil, fmt.Errorf("%s is a group, not a person", id)
		}
		out = append(out, jid)
	}
	if len(out) == 0 {
		return nil, errors.New("members is required")
	}
	return out, nil
}

func opCreateGroup(ctx context.Context, l *Live, in CreateGroupIn) (GroupOut, error) {
	members, err := people(in.Members)
	if err != nil {
		return GroupOut{}, err
	}
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return GroupOut{}, errors.New("name is required")
	}
	g, err := l.wa.api.CreateGroup(ctx, whatsmeow.ReqCreateGroup{Name: name, Participants: members})
	if err != nil {
		return GroupOut{}, err
	}
	if err := l.st.SetChatName(ctx, g.JID.String(), true, name); err != nil {
		return GroupOut{}, err
	}
	_ = l.st.TouchChat(ctx, g.JID.String(), true, time.Now())
	out, err := l.group(ctx, g)
	out.Status = "created"
	return out, err
}

type ManageGroupIn struct {
	ChatID  string   `json:"chat_id" jsonschema:"group id from whatsapp_search_chats"`
	Action  string   `json:"action" jsonschema:"add, remove, promote, demote (these need members), rename, describe (these need text), invite_link or leave"`
	Members []string `json:"members,omitempty" jsonschema:"contact ids or phone numbers"`
	Text    string   `json:"text,omitempty" jsonschema:"new name or description"`
}

func opManageGroup(ctx context.Context, l *Live, in ManageGroupIn) (GroupOut, error) {
	jid, err := groupJID(in.ChatID)
	if err != nil {
		return GroupOut{}, err
	}
	out := GroupOut{ID: jid.String(), Status: "done"}
	switch in.Action {
	case "add", "remove", "promote", "demote":
		members, err := people(in.Members)
		if err != nil {
			return out, err
		}
		res, err := l.wa.api.UpdateGroupParticipants(ctx, jid, members, whatsmeow.ParticipantChange(in.Action))
		if err != nil {
			return out, err
		}
		full, err := l.group(ctx, &types.GroupInfo{JID: jid, Participants: res})
		out.Members, out.MemberCount, out.Failed = full.Members, len(res), full.Failed
		return out, err
	case "rename":
		if strings.TrimSpace(in.Text) == "" {
			return out, errors.New("text is required")
		}
		if err := l.wa.api.SetGroupName(ctx, jid, in.Text); err != nil {
			return out, err
		}
		out.Name = in.Text
		return out, l.st.SetChatName(ctx, jid.String(), true, in.Text)
	case "describe":
		out.Description = in.Text
		return out, l.wa.api.SetGroupDescription(ctx, jid, in.Text)
	case "invite_link":
		out.InviteLink, err = l.wa.api.GetGroupInviteLink(ctx, jid, false)
		return out, err
	case "leave":
		return out, l.wa.api.LeaveGroup(ctx, jid)
	}
	return out, fmt.Errorf("unknown action %q", in.Action)
}

// pollOptions reads the options back from the text extractContent renders.
func pollOptions(text string) []string {
	var out []string
	for _, line := range strings.Split(text, "\n") {
		if o, ok := strings.CutPrefix(line, "- "); ok {
			out = append(out, o)
		}
	}
	return out
}

func pollHash(option string) string {
	return hex.EncodeToString(whatsmeow.HashPollOptions([]string{option})[0])
}

func decodeOp[In, Out any](f func(context.Context, *Live, In) (Out, error)) opFunc {
	return func(ctx context.Context, l *Live, args json.RawMessage) (any, error) {
		var in In
		if err := json.Unmarshal(args, &in); err != nil {
			return nil, err
		}
		return f(ctx, l, in)
	}
}
