// whatsapp-mcp: a local MCP server for the user's own WhatsApp messages.
//
// It links to the account as a companion device (like WhatsApp Web) using whatsmeow,
// mirrors live messages and history syncs into a local SQLite archive, and serves that
// archive over MCP on stdio. It reads the archive and, on explicit request, acts on the
// account (send, react, groups...). It opens no ports and talks to nothing but WhatsApp.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mdp/qrterminal/v3"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/rs/zerolog"
	qrcode "github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
)

const usage = `whatsapp-mcp: local WhatsApp MCP server (stdio)

  whatsapp-mcp           serve MCP on stdio (what MCP clients run)
  whatsapp-mcp login     link the WhatsApp account by scanning a QR code
                         (login --phone 34600111222 gives a code to type on the phone instead)
  whatsapp-mcp status    print pairing and archive state
  whatsapp-mcp logout    unlink the account (keeps the archive)

$WHATSAPP_MCP_READONLY=1 serves only the reading tools.
Data lives in ~/Library/Application Support/WhatsAppMCP (override: $WHATSAPP_MCP_DATA_DIR).
`

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	syscall.Umask(0o077) // private conversations: every file we create is owner-only
	// Desktop apps launch us with a bare PATH; ffmpeg and mlx_whisper live in these.
	home, _ := os.UserHomeDir()
	os.Setenv("PATH", os.Getenv("PATH")+":/opt/homebrew/bin:/usr/local/bin:"+filepath.Join(home, ".local", "bin"))
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Logs go to stderr: stdout is the MCP channel.
	log := zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, NoColor: true, TimeFormat: time.DateTime}).
		Level(zerolog.WarnLevel).With().Timestamp().Logger()
	a := &App{dataDir: dataDir(), log: log}
	if err := os.MkdirAll(a.dataDir, 0o700); err != nil {
		return err
	}
	defer a.release()

	switch cmd {
	case "serve":
		s := newMCPServer(a)
		go a.keep(ctx) // start catching up as soon as the client launches us
		return s.Run(ctx, &mcp.StdioTransport{})
	case "login":
		return a.login(ctx)
	case "logout":
		return a.logout(ctx)
	case "status":
		a.openReader(ctx)
		out, _ := json.MarshalIndent(a.statusOut(ctx), "", "  ")
		fmt.Println(string(out))
		return nil
	default:
		fmt.Fprint(os.Stderr, usage)
		return nil
	}
}

func dataDir() string {
	if d := os.Getenv("WHATSAPP_MCP_DATA_DIR"); d != "" {
		return d
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "Library", "Application Support", "WhatsAppMCP")
}

// App is one server process. Several can run at once (one per MCP client) on the same
// data dir: the one holding connection.lock is the owner (WhatsApp connection + SQLite
// writes); the others are readers of the same SQLite file.
type App struct {
	dataDir string
	log     zerolog.Logger

	mu        sync.Mutex
	store     *Store
	wa        *WA               // non-nil only while this process holds the lock
	stopMedia chan struct{}     // stops serveOwner
	jobs      sync.Map          // media key -> *job, a running transcription
	whisper   sync.Mutex        // one Whisper run at a time
	ops       map[string]opFunc // actions this process runs for the others (relay.go)
	lock      *os.File          // flock'ed while owner; the OS drops it if we die
}

func (a *App) dbPath() string { return filepath.Join(a.dataDir, "whatsapp.db") }

// own takes the connection lock and opens the database read-write. It leaves the App
// untouched and returns an error when another process holds the lock.
func (a *App) own(ctx context.Context) error {
	f, err := os.OpenFile(filepath.Join(a.dataDir, "connection.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return errors.New("another whatsapp-mcp process holds the WhatsApp connection; close the MCP clients and retry")
	}
	db, err := openDB(a.dbPath(), false)
	if err != nil {
		f.Close()
		return err
	}
	st := &Store{db: db}
	old := a.store
	wa, err := newWA(ctx, db, st, a.log)
	if err != nil {
		db.Close()
		f.Close()
		return err
	}
	wa.onLoggedOut = a.release
	if old != nil && a.wa == nil {
		// Was a reader: calls in flight may still be reading from the old handle.
		time.AfterFunc(time.Minute, old.Close)
		a.store = nil
	}
	a.closeLocked()
	a.store, a.wa, a.lock = st, wa, f
	return nil
}

func (a *App) closeLocked() {
	if a.stopMedia != nil {
		close(a.stopMedia)
		a.stopMedia = nil
	}
	if a.wa != nil {
		a.wa.Client.Disconnect()
	}
	if a.store != nil {
		a.store.Close()
	}
	if a.lock != nil {
		a.lock.Close() // releases the flock
	}
	a.store, a.wa, a.lock = nil, nil, nil
}

func (a *App) release() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closeLocked()
}

// openReader opens the shared archive read-only, if it exists yet.
func (a *App) openReader(ctx context.Context) {
	if a.store != nil {
		return
	}
	if _, err := os.Stat(a.dbPath()); err != nil {
		return
	}
	db, err := openDB(a.dbPath(), true)
	if err != nil {
		return
	}
	st := &Store{db: db}
	if st.Meta(ctx, "schema") != schemaVersion {
		// The owner runs an older version: add the new columns ourselves. It keeps
		// working, because every one of them has a default.
		if err := a.withWriter(func(w *Store) error { return w.Migrate(ctx) }); err != nil {
			a.log.Warn().Err(err).Msg("cannot update the archive")
			st.Close()
			return
		}
	}
	a.store = st
}

// withWriter opens the archive read-write for one short change.
func (a *App) withWriter(fn func(*Store) error) error {
	db, err := openDB(a.dbPath(), false)
	if err != nil {
		return err
	}
	st := &Store{db: db}
	defer st.Close()
	return fn(st)
}

// keep takes over the connection when the owner exits, even if nobody calls a tool, and
// reconnects after a failed start.
func (a *App) keep(ctx context.Context) {
	a.ensure(ctx)
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		a.mu.Lock()
		st := a.store
		a.mu.Unlock()
		// Without an account there is nothing to keep, and login needs the lock.
		if st != nil && st.Account(ctx) != "" {
			a.ensure(ctx)
		}
	}
}

// ensure runs at startup and before every tool call. It makes this process the owner
// if nobody else is (which is how a reader takes over after the owner exits) and
// returns the store to read from, or nil when there is no archive yet.
func (a *App) ensure(ctx context.Context) *Store {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.wa != nil && !a.wa.paired() { // logged out since we took the lock
		a.closeLocked()
	}
	if a.wa == nil && a.own(ctx) == nil {
		if !a.wa.paired() {
			// Not linked: don't sit on the lock, `whatsapp-mcp login` needs it.
			a.closeLocked()
		} else {
			a.stopMedia = make(chan struct{})
			go a.serveOwner(a.wa, a.store, a.stopMedia)
		}
	}
	if a.wa != nil {
		// WHATSAPP_MCP_OFFLINE is a test hook: own the lock without dialing WhatsApp.
		if os.Getenv("WHATSAPP_MCP_OFFLINE") == "" {
			a.wa.connect()
		}
		return a.store
	}
	a.openReader(ctx)
	return a.store
}

func (a *App) login(ctx context.Context) error {
	if err := a.own(ctx); err != nil {
		return err
	}
	wa := a.wa
	if wa.paired() {
		fmt.Fprintf(os.Stderr, "Already linked as %s. Run `whatsapp-mcp logout` first to link again.\n", wa.Client.Store.ID.ToNonAD())
		return nil
	}
	qrChan, err := wa.Client.GetQRChannel(ctx)
	if err != nil {
		return err
	}
	if err := wa.Client.Connect(); err != nil {
		return err
	}
	// --phone N links with an 8-character code typed on the phone instead of a QR scan.
	var phone string
	if len(os.Args) > 3 && os.Args[2] == "--phone" {
		phone = strings.TrimLeft(os.Args[3], "+")
	}
	codeShown := false
	qrPNG := filepath.Join(a.dataDir, "login-qr.png")
	defer os.Remove(qrPNG)
	for item := range qrChan {
		switch item.Event {
		case whatsmeow.QRChannelEventCode:
			if phone != "" {
				if !codeShown {
					code, err := wa.Client.PairPhone(ctx, phone, true, whatsmeow.PairClientChrome, "Chrome (Mac OS)")
					if err != nil {
						return fmt.Errorf("request pairing code: %w", err)
					}
					codeShown = true
					fmt.Fprintf(os.Stderr, "\nOn the phone: WhatsApp Business > Settings > Linked devices > Link a device > Link with phone number instead.\nCode (valid about 2 minutes): %s\n", code)
				}
				continue
			}
			fmt.Fprintln(os.Stderr, "\nOn the phone: WhatsApp Business > Settings > Linked devices > Link a device, then scan:")
			qrterminal.GenerateHalfBlock(item.Code, qrterminal.L, os.Stderr)
			if qrcode.WriteFile(item.Code, qrcode.Medium, 512, qrPNG) == nil {
				fmt.Fprintf(os.Stderr, "(also saved as %s; a new code replaces it every ~20s)\n", qrPNG)
			}
		case "success":
		case "timeout":
			return errors.New("pairing timed out; run login again")
		case "err-client-outdated":
			return errors.New("WhatsApp rejected the client version; run `go get go.mau.fi/whatsmeow@latest` and rebuild")
		default:
			if item.Error != nil {
				return fmt.Errorf("pairing failed (%s): %w", item.Event, item.Error)
			}
		}
	}
	if !wa.paired() {
		return errors.New("pairing did not complete")
	}
	fmt.Fprintf(os.Stderr, "\nLinked as %s.\n", wa.Client.Store.ID.ToNonAD())

	// The phone pushes the initial history right after linking; stay until it goes quiet.
	const idle = 90 * time.Second
	fmt.Fprintf(os.Stderr, "Receiving history (keep the phone online). Ends by itself after %s without new history; Ctrl-C is safe.\n", idle)
	start := time.Now()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	last := int64(-1)
	for {
		select {
		case <-ctx.Done():
		case <-tick.C:
			ref := start
			if t := wa.lastHistoryEvt.Load(); t > 0 {
				ref = time.Unix(0, t)
			}
			if n := wa.historyMessages.Load(); n != last {
				last = n
				fmt.Fprintf(os.Stderr, "%d history messages stored\n", n)
			}
			if time.Since(ref) < idle {
				continue
			}
		}
		s := a.store.Stats(context.Background())
		fmt.Fprintf(os.Stderr, "Done: %d messages in %d chats, from %s to %s.\n",
			s.Messages, s.Chats, s.Oldest.Format(time.DateOnly), s.Newest.Format(time.DateOnly))
		return nil
	}
}

func (a *App) logout(ctx context.Context) error {
	if err := a.own(ctx); err != nil {
		return err
	}
	if !a.wa.paired() {
		fmt.Fprintln(os.Stderr, "Not linked.")
		return nil
	}
	if err := a.wa.Client.Connect(); err != nil {
		return err
	}
	if err := a.wa.Client.Logout(ctx); err != nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "Unlinked. The archive in", a.dbPath(), "was kept; delete it yourself if you want it gone.")
	return nil
}
