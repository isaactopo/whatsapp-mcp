package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Media lives in <data dir>/media, one set of files per message, named by a hash of
// chat and message id:
//
//	<key>.<ext>             the downloaded file
//	<key>-transcript.txt    local Whisper transcript (audio, video)
//	<key>-frame-N.jpg       sampled video frames
//	<key>.error             why the download failed
//	want/<key>              a pending download request
//
// Only the owner process can download (it holds the WhatsApp connection), so every
// process asks the same way: it drops a request in want/ and waits for the file. The
// owner watches that folder (relay.go). No sockets involved.

const (
	maxMediaBytes = 100 << 20
	maxFrames     = 6
	whisperModel  = "mlx-community/whisper-large-v3-turbo"
	// Stay under the default tool timeout of MCP clients (60s in Codex); work continues
	// in the background and the next call returns the cached result.
	answerWithin = 45 * time.Second
)

func mediaKey(chat, id string) string {
	h := sha256.Sum256([]byte(chat + "\n" + id))
	return hex.EncodeToString(h[:12])
}

func (a *App) mediaDir() string { return filepath.Join(a.dataDir, "media") }
func (a *App) transcriptPath(key string) string {
	return filepath.Join(a.mediaDir(), key+"-transcript.txt")
}
func (a *App) errorPath(key string) string { return filepath.Join(a.mediaDir(), key+".error") }
func (a *App) wantPath(key string) string  { return filepath.Join(a.mediaDir(), "want", key) }

// mediaFile returns the downloaded file for key, or "".
func (a *App) mediaFile(key string) string {
	matches, _ := filepath.Glob(filepath.Join(a.mediaDir(), key+".*"))
	for _, m := range matches {
		rest := strings.TrimPrefix(filepath.Base(m), key)
		if !strings.HasPrefix(rest, ".error") && rest != ".part" {
			return m
		}
	}
	return ""
}

func (a *App) frames(key string) []string {
	f, _ := filepath.Glob(filepath.Join(a.mediaDir(), key+"-frame-*.jpg"))
	slices.Sort(f)
	return f
}

// --- owner side: download what was requested ---

// downloadable returns the media part of a message, video notes included.
func downloadable(m *waE2E.Message) (part whatsmeow.DownloadableMessage, setPath func(string)) {
	switch {
	case m.ImageMessage != nil:
		return m.ImageMessage, func(p string) { m.ImageMessage.DirectPath = &p }
	case m.VideoMessage != nil:
		return m.VideoMessage, func(p string) { m.VideoMessage.DirectPath = &p }
	case m.PtvMessage != nil:
		return m.PtvMessage, func(p string) { m.PtvMessage.DirectPath = &p }
	case m.AudioMessage != nil:
		return m.AudioMessage, func(p string) { m.AudioMessage.DirectPath = &p }
	case m.DocumentMessage != nil:
		return m.DocumentMessage, func(p string) { m.DocumentMessage.DirectPath = &p }
	case m.StickerMessage != nil:
		return m.StickerMessage, func(p string) { m.StickerMessage.DirectPath = &p }
	}
	return nil, nil
}

func (a *App) download(wa *WA, st *Store, key string) error {
	req, err := os.ReadFile(a.wantPath(key))
	if err != nil {
		return err
	}
	chat, id, _ := strings.Cut(string(req), "\n")
	if mediaKey(chat, id) != key {
		return errors.New("malformed media request")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	_, raw, err := st.Raw(ctx, chat, id)
	if err != nil || len(raw) == 0 {
		return errors.New("this message has no downloadable media in the archive")
	}
	var msg waE2E.Message
	if err := proto.Unmarshal(raw, &msg); err != nil {
		return err
	}
	c := extractContent(&msg)
	if c.Size > maxMediaBytes {
		return fmt.Errorf("media is %d MB, over the %d MB limit", c.Size>>20, maxMediaBytes>>20)
	}
	part, setPath := downloadable(&msg)
	if part == nil {
		return errors.New("this message has no downloadable media")
	}
	// Straight to disk: a 100 MB video never sits in memory.
	tmp := filepath.Join(a.mediaDir(), key+".part")
	fetch := func() error {
		f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		err = wa.api.DownloadToFile(ctx, part, f)
		return errors.Join(err, f.Close())
	}
	defer os.Remove(tmp)
	err = fetch()
	if errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
		errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410) {
		// WhatsApp drops old media from its servers, but the user's phone can upload it again.
		path, rerr := a.reupload(ctx, wa, st, chat, id, part.GetMediaKey())
		if rerr != nil {
			return fmt.Errorf("WhatsApp no longer has this file and the phone could not upload it again (%v); ask the sender to resend it", rerr)
		}
		setPath(path)
		if err = fetch(); err == nil {
			if raw, merr := proto.Marshal(&msg); merr == nil {
				_ = st.SetRaw(ctx, chat, id, raw)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("download failed: %w", err)
	}
	return os.Rename(tmp, filepath.Join(a.mediaDir(), key+mediaExt(c)))
}

// reupload asks the user's own phone to upload expired media again. The sender is not involved.
func (a *App) reupload(ctx context.Context, wa *WA, st *Store, chat, id string, mediaKey []byte) (string, error) {
	m, err := st.Message(ctx, chat, id)
	if err != nil {
		return "", err
	}
	ch := make(chan *events.MediaRetry, 1)
	wa.retries.Store(id, ch)
	defer wa.retries.Delete(id)
	jid, _ := types.ParseJID(chat)
	wire, _ := types.ParseJID(st.WireJID(ctx, chat))
	sender := (&Live{a, wa, st}).wireSender(ctx, jid, m)
	info := &types.MessageInfo{ID: id, Timestamp: m.Timestamp, MessageSource: types.MessageSource{
		Chat: wire, Sender: sender, IsFromMe: m.FromMe, IsGroup: jid.Server == types.GroupServer}}
	if err := wa.api.SendMediaRetryReceipt(ctx, info, mediaKey); err != nil {
		return "", err
	}
	select {
	case evt := <-ch:
		res, err := whatsmeow.DecryptMediaRetryNotification(evt, mediaKey)
		if err != nil {
			return "", err
		}
		if res.GetResult() != waMmsRetry.MediaRetryNotification_SUCCESS || res.GetDirectPath() == "" {
			return "", errors.New("it is no longer on the phone")
		}
		return res.GetDirectPath(), nil
	case <-time.After(30 * time.Second):
		return "", errors.New("the phone did not answer")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func mediaExt(c Content) string {
	if ext := strings.ToLower(filepath.Ext(c.FileName)); len(ext) > 1 && len(ext) <= 6 && ext != ".error" && ext != ".part" && !strings.ContainsAny(ext, "/\\") {
		return ext
	}
	mt := strings.TrimSpace(strings.Split(c.Mime, ";")[0])
	switch mt {
	case "image/jpeg":
		return ".jpg"
	case "image/webp":
		return ".webp"
	case "audio/ogg":
		return ".ogg"
	case "video/mp4":
		return ".mp4"
	case "audio/mp4":
		return ".m4a"
	}
	if exts, _ := mime.ExtensionsByType(mt); len(exts) > 0 {
		return exts[0]
	}
	return ".bin"
}

// --- any process: request, wait, transcribe, sample frames ---

// job is a piece of background work shared by every call that needs it.
type job struct {
	done chan struct{}
	err  error // valid once done is closed
}

// background runs fn once per key even if several calls ask for it, detached from any
// request so a client timeout does not kill the work.
func (a *App) background(key string, fn func() error) *job {
	j := &job{done: make(chan struct{})}
	if prev, loaded := a.jobs.LoadOrStore(key, j); loaded {
		return prev.(*job)
	}
	go func() {
		defer close(j.done)
		defer a.jobs.Delete(key)
		j.err = fn()
	}()
	return j
}

func runTool(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	// The Whisper model is already on disk; never let the tool phone home.
	cmd.Env = append(os.Environ(), "HF_HUB_OFFLINE=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return "", fmt.Errorf("%s is not installed (see README)", name)
		}
		lines := strings.Split(strings.TrimSpace(string(out)), "\n")
		return "", fmt.Errorf("%s: %v: %s", name, err, lines[len(lines)-1])
	}
	return string(out), nil
}

type probed struct {
	seconds       float64
	width, height uint32
	audio         bool
	ok            bool
}

func probe(ctx context.Context, file string) (p probed) {
	out, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-show_entries",
		"format=duration:stream=codec_type,width,height", "-of", "json", file).Output()
	if err != nil {
		return p
	}
	var r struct {
		Format  struct{ Duration string }
		Streams []struct {
			Type          string `json:"codec_type"`
			Width, Height uint32
		}
	}
	if json.Unmarshal(out, &r) != nil {
		return p
	}
	p.ok = true
	p.seconds, _ = strconv.ParseFloat(r.Format.Duration, 64)
	for _, s := range r.Streams {
		if s.Type == "audio" {
			p.audio = true
		} else if s.Type == "video" && p.width == 0 {
			p.width, p.height = s.Width, s.Height
		}
	}
	return p
}

// whisperScript transcribes many files with one model load, which is most of the cost of
// a short voice note. The mlx_whisper command cannot: given several files it writes them
// all to the same name.
const whisperScript = `
import json, sys
import mlx_whisper
model, language = sys.argv[1], sys.argv[2] or None
for path in sys.argv[3:]:
    try:
        r = {"path": path, "text": mlx_whisper.transcribe(path, path_or_hf_repo=model, language=language)["text"].strip()}
    except Exception as e:
        r = {"path": path, "error": f"{type(e).__name__}: {e}"}
    print("\x1e" + json.dumps(r), flush=True)
`

// whisperPython finds the interpreter mlx_whisper was installed with.
func whisperPython() (string, error) {
	path, err := exec.LookPath("mlx_whisper")
	if err != nil {
		return "", errors.New("mlx_whisper is not installed (see README)")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	line, _ := r.ReadString('\n')
	py, ok := strings.CutPrefix(strings.TrimSpace(line), "#!")
	if !ok {
		return "", errors.New("mlx_whisper is not a Python script")
	}
	if py == "/bin/sh" { // the form installers use for long paths: '''exec' '<python>' "$0" "$@"
		line, _ = r.ReadString('\n')
		for _, part := range strings.FieldsFunc(line, func(r rune) bool { return r == '\'' || r == '"' }) {
			if filepath.IsAbs(part) {
				py = part
				break
			}
		}
	}
	if _, err := os.Stat(py); err != nil {
		return "", fmt.Errorf("cannot find the Python of mlx_whisper: %w", err)
	}
	return py, nil
}

type clip struct{ file, key, chat, id string }

// transcribe runs Whisper on the clips and saves each transcript as soon as it is ready.
// One run at a time per process: the model takes more than 1 GB of memory.
func (a *App) transcribe(clips []clip, language string) error {
	a.whisper.Lock()
	defer a.whisper.Unlock()
	py, err := whisperPython()
	if err != nil {
		return err
	}
	args := []string{"-c", whisperScript, whisperModel, language}
	byFile := map[string]clip{}
	for _, c := range clips {
		args = append(args, c.file)
		byFile[c.file] = c
	}
	cmd := exec.Command(py, args...)
	cmd.Env = append(os.Environ(), "HF_HUB_OFFLINE=1")
	var stderr tail
	cmd.Stderr = &stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	var failed []error
	sc := bufio.NewScanner(pipe)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		_, line, ok := strings.Cut(sc.Text(), "\x1e")
		if !ok {
			continue // progress and warnings
		}
		var r struct{ Path, Text, Error string }
		if json.Unmarshal([]byte(line), &r) != nil {
			continue
		}
		c := byFile[r.Path]
		delete(byFile, r.Path)
		if r.Error != "" {
			failed = append(failed, errors.New("transcription failed: "+r.Error))
			continue
		}
		failed = append(failed, a.saveTranscript(c, r.Text))
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("mlx_whisper: %v: %s", err, stderr.last())
	}
	if len(byFile) > 0 {
		failed = append(failed, errors.New("mlx_whisper returned no transcript"))
	}
	return errors.Join(failed...)
}

// tail keeps the end of a program's error output.
type tail struct {
	mu  sync.Mutex
	buf []byte
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > 4096 {
		t.buf = append([]byte(nil), t.buf[len(t.buf)-4096:]...)
	}
	return len(p), nil
}

func (t *tail) last() string {
	lines := strings.Split(strings.TrimSpace(string(t.buf)), "\n")
	return lines[len(lines)-1]
}

// saveTranscript writes the file that marks the work as done, and the archive column
// that makes the words searchable. A reader opens the database just for that write.
func (a *App) saveTranscript(c clip, text string) error {
	if err := writeAtomic(a.transcriptPath(c.key), []byte(text+"\n")); err != nil {
		return err
	}
	return a.withWriter(func(st *Store) error {
		return st.SetTranscript(context.Background(), c.chat, c.id, text)
	})
}

// sampleFrames takes evenly spread frames by seeking to each one, so the time depends on
// the number of frames and not on the length of the video.
func (a *App) sampleFrames(file, key string, p probed) error {
	const scale = "scale='min(1280,iw)':'min(1280,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2"
	n := maxFrames
	if p.seconds < 1 {
		n = 1
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	slots := make(chan struct{}, 3)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			at := strconv.FormatFloat(p.seconds*(float64(i)+0.5)/float64(n), 'f', 3, 64)
			if n == 1 {
				at = "0"
			}
			_, errs[i] = runTool(context.Background(), "ffmpeg", "-y", "-v", "error", "-ss", at, "-i", file, "-an",
				"-frames:v", "1", "-vf", scale, "-q:v", "5", filepath.Join(a.mediaDir(), fmt.Sprintf("%s-frame-%d.jpg", key, i+1)))
		}()
	}
	wg.Wait()
	if len(a.frames(key)) > 0 {
		return nil
	}
	return errors.Join(errs...)
}

// fetch returns the downloaded file of a message, asking the owner for it if needed.
// It returns "" when it is still on its way at the deadline.
func (a *App) fetch(ctx context.Context, chat, id string, deadline <-chan struct{}) (string, error) {
	key := mediaKey(chat, id)
	if f := a.mediaFile(key); f != "" {
		return f, nil
	}
	if err := os.MkdirAll(filepath.Join(a.mediaDir(), "want"), 0o700); err != nil {
		return "", err
	}
	_ = os.Remove(a.errorPath(key))
	if err := os.WriteFile(a.wantPath(key), []byte(chat+"\n"+id), 0o600); err != nil {
		return "", err
	}
	for {
		if f := a.mediaFile(key); f != "" {
			return f, nil
		}
		if msg, err := os.ReadFile(a.errorPath(key)); err == nil {
			return "", errors.New(string(msg))
		}
		select {
		case <-deadline:
			return "", nil
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func isAudio(kind string) bool { return kind == "voice" || kind == "audio" }
func isVideo(kind string) bool { return kind == "video" || kind == "gif" || kind == "video_note" }

// --- whatsapp_get_media ---

type MediaIn struct {
	ChatID    string `json:"chat_id" jsonschema:"chat id from whatsapp_search_chats"`
	MessageID string `json:"message_id" jsonschema:"message id from whatsapp_get_recent_messages"`
	Language  string `json:"language,omitempty" jsonschema:"optional spoken language code (ca, es, en...) to redo a transcript whose language was misdetected"`
}

type MediaOut struct {
	Type       string   `json:"type"`
	Status     string   `json:"status" jsonschema:"ready, or processing (call again in a few seconds)"`
	Path       string   `json:"path,omitempty" jsonschema:"local file"`
	FileName   string   `json:"file_name,omitempty"`
	Transcript string   `json:"transcript,omitempty"`
	Frames     []string `json:"frames,omitempty" jsonschema:"local files of the sampled video frames, also attached as images"`
	Text       string   `json:"document_text,omitempty" jsonschema:"text of a document (PDF, Word, Excel, PowerPoint, plain text)"`
	Note       string   `json:"note,omitempty"`
}

func (a *App) getMedia(ctx context.Context, _ *mcp.CallToolRequest, in MediaIn) (*mcp.CallToolResult, MediaOut, error) {
	st := a.ensure(ctx)
	if st == nil {
		return nil, MediaOut{}, errNotPaired
	}
	m, err := st.Message(ctx, in.ChatID, in.MessageID)
	if err != nil {
		return nil, MediaOut{}, err
	}
	kind := m.Kind
	if !m.HasMedia {
		return nil, MediaOut{}, fmt.Errorf("this %s message has no media available (text, deleted, or archived before media support)", kind)
	}
	key := mediaKey(in.ChatID, in.MessageID)
	out := MediaOut{Type: kind, Status: "processing", FileName: m.FileName, Note: "Still working locally; call again in a few seconds."}
	timer, cancel := context.WithTimeout(context.Background(), answerWithin)
	defer cancel()
	deadline := timer.Done()

	// 1. The file itself, downloaded by the owner process.
	file, err := a.fetch(ctx, in.ChatID, in.MessageID, deadline)
	if err != nil || file == "" {
		return nil, out, err
	}
	out.Path = file

	// 2. Derived data, cached next to it.
	var notes []string
	if isVideo(kind) || isAudio(kind) {
		if in.Language != "" {
			_ = os.Remove(a.transcriptPath(key))
		}
		_, terr := os.Stat(a.transcriptPath(key))
		needText := terr != nil && kind != "gif"
		needFrames := isVideo(kind) && len(a.frames(key)) == 0
		if needText || needFrames {
			j := a.background(key, func() error {
				p := probe(context.Background(), file)
				c := clip{file, key, in.ChatID, in.MessageID}
				var ferr, werr error
				var wg sync.WaitGroup
				if needFrames {
					wg.Add(1)
					go func() { defer wg.Done(); ferr = a.sampleFrames(file, key, p) }()
				}
				if needText {
					if p.ok && !p.audio {
						werr = a.saveTranscript(c, "") // silent video: remember there is nothing to hear
					} else {
						werr = a.transcribe([]clip{c}, in.Language)
					}
				}
				wg.Wait()
				return errors.Join(ferr, werr)
			})
			select {
			case <-j.done:
			case <-deadline:
				return nil, out, nil
			case <-ctx.Done():
				return nil, out, ctx.Err()
			}
			if j.err != nil {
				notes = append(notes, "Partial result: "+j.err.Error())
			}
		}
		t, _ := os.ReadFile(a.transcriptPath(key))
		out.Transcript = strings.TrimSpace(string(t))
		out.Frames = a.frames(key)
	}
	imageType := ""
	switch {
	case kind == "image" || kind == "sticker":
		imageType = fileMime(file, nil)
	case kind == "document":
		if mt := fileMime(file, nil); mt == "image/jpeg" || mt == "image/png" || mt == "image/webp" || mt == "image/gif" {
			imageType = mt
			break
		}
		text, err := documentText(ctx, file)
		if err != nil {
			notes = append(notes, "Text not extracted: "+err.Error()+". The file is at path.")
		}
		out.Text = text
	}

	out.Status = "ready"
	out.Note = strings.Join(append(notes, dataNote), " ")
	text, _ := json.Marshal(out)
	res := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(text)}}}
	attach := func(path, mt string) {
		// Larger images than this are rejected by most clients; the path still works.
		if info, err := os.Stat(path); err != nil || info.Size() > 5<<20 {
			return
		}
		if data, err := os.ReadFile(path); err == nil {
			res.Content = append(res.Content, &mcp.ImageContent{Data: data, MIMEType: mt})
		}
	}
	for _, f := range out.Frames {
		attach(f, "image/jpeg")
	}
	if imageType != "" {
		attach(file, imageType)
	}
	return res, out, nil
}

// --- whatsapp_transcribe_audios ---

type TranscribeIn struct {
	ChatID   string `json:"chat_id,omitempty" jsonschema:"only this chat; default all"`
	Since    string `json:"since,omitempty" jsonschema:"date (2026-12-01), date-time, or age such as 24h, 7d, 2w"`
	Limit    int    `json:"limit,omitempty" jsonschema:"most recent pending audios to do, default 20, max 50"`
	Language string `json:"language,omitempty" jsonschema:"spoken language code, if all are in the same one"`
}

type TranscribeOut struct {
	Status      string       `json:"status" jsonschema:"ready, or processing (call again to get the rest)"`
	Transcribed []MessageHit `json:"transcribed"`
	Pending     int          `json:"pending"`
	Errors      []string     `json:"errors,omitempty"`
	Note        string       `json:"note,omitempty"`
}

func (a *App) transcribeAudios(ctx context.Context, _ *mcp.CallToolRequest, in TranscribeIn) (*mcp.CallToolResult, TranscribeOut, error) {
	out := TranscribeOut{Transcribed: []MessageHit{}, Note: dataNote}
	st := a.ensure(ctx)
	if st == nil {
		return nil, out, errNotPaired
	}
	since, err := parseTime(in.Since, false)
	if err != nil {
		return nil, out, err
	}
	limit := clamp(in.Limit, 20, 50)
	where, args := `WHERE m.kind IN ('voice', 'audio') AND m.raw IS NOT NULL AND m.transcript = '' AND m.timestamp >= ?`, []any{since}
	if in.ChatID != "" {
		where += ` AND m.chat_jid = ?`
		args = append(args, in.ChatID)
	}
	rows, err := st.messages(ctx, where+` ORDER BY m.timestamp DESC`, args...)
	if err != nil {
		return nil, out, err
	}
	var todo []*MessageRow
	for _, m := range rows {
		if _, err := os.Stat(a.transcriptPath(mediaKey(m.ChatJID, m.ID))); err != nil && len(todo) < limit {
			todo = append(todo, m)
		}
	}
	if len(todo) == 0 {
		out.Status = "ready"
		out.Note = "No audio is waiting for a transcript."
		return nil, out, nil
	}
	timer, cancel := context.WithTimeout(context.Background(), answerWithin)
	defer cancel()
	j := a.background("batch:"+in.ChatID, func() error {
		var mu sync.Mutex
		var clips []clip
		var errs []error
		var wg sync.WaitGroup
		slots := make(chan struct{}, 4)
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		for _, m := range todo {
			wg.Add(1)
			go func() {
				defer wg.Done()
				slots <- struct{}{}
				defer func() { <-slots }()
				f, err := a.fetch(stop, m.ChatJID, m.ID, nil)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					errs = append(errs, fmt.Errorf("%s: %w", m.ID, err))
					return
				}
				clips = append(clips, clip{f, mediaKey(m.ChatJID, m.ID), m.ChatJID, m.ID})
			}()
		}
		wg.Wait()
		if len(clips) > 0 {
			errs = append(errs, a.transcribe(clips, in.Language))
		}
		return errors.Join(errs...)
	})
	out.Status = "ready"
	select {
	case <-j.done:
		if j.err != nil {
			out.Errors = strings.Split(j.err.Error(), "\n")
		}
	case <-timer.Done():
		out.Status = "processing"
	case <-ctx.Done():
		return nil, out, ctx.Err()
	}
	sn, err := st.Snapshot(ctx)
	if err != nil {
		return nil, out, err
	}
	var done []*MessageRow
	for _, m := range todo {
		if t, err := os.ReadFile(a.transcriptPath(mediaKey(m.ChatJID, m.ID))); err == nil {
			m.Transcript = strings.TrimSpace(string(t))
			done = append(done, m)
		} else {
			out.Pending++
		}
	}
	out.Transcribed, err = a.hits(ctx, st, sn, done)
	return nil, out, err
}
