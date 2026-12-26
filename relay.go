package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/google/uuid"
)

// Only the owner process holds the WhatsApp connection, but any MCP client may be asked
// to send. A reader hands the action over through <data dir>/rpc:
//
//	<id>.req   the request, written by the reader
//	<id>.run   the same file, renamed by the owner when it takes it
//	<id>.res   the answer
//
// Renaming is atomic, so a request the reader withdraws was certainly not executed, and
// one the owner took is never executed twice.

var claimWithin = 4 * time.Second // a variable for the tests

const (
	// Stay under the default tool timeout of MCP clients (60s in Codex).
	liveWithin = 50 * time.Second
)

type rpcRequest struct {
	Op       string          `json:"op"`
	Args     json.RawMessage `json:"args"`
	Deadline time.Time       `json:"deadline"`
}

type rpcResponse struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// Live is what an action needs: the connection and the archive of the owner process.
type Live struct {
	a  *App
	wa *WA
	st *Store
}

type opFunc func(ctx context.Context, l *Live, args json.RawMessage) (any, error)

func (a *App) rpcDir() string { return filepath.Join(a.dataDir, "rpc") }

var errNoOwner = errors.New("another MCP client holds the WhatsApp connection but does not answer; it is probably running an older whatsapp-mcp. Restart the other clients (Claude, Codex...) and retry. Nothing was done")

// runLive executes f here when this process is the owner, or hands it to the owner.
func runLive[In, Out any](ctx context.Context, a *App, op string, in In, f func(context.Context, *Live, In) (Out, error)) (Out, error) {
	var out Out
	ctx, cancel := context.WithTimeout(ctx, liveWithin)
	defer cancel()
	for attempt := 0; ; attempt++ {
		st := a.ensure(ctx)
		if st == nil || st.Account(ctx) == "" {
			return out, errNotPaired
		}
		a.mu.Lock()
		wa := a.wa
		a.mu.Unlock()
		if wa != nil {
			if err := wa.ready(ctx); err != nil {
				return out, err
			}
			return f(ctx, &Live{a, wa, st}, in)
		}
		raw, err := a.relay(ctx, op, in)
		if errors.Is(err, errNoOwner) && attempt == 0 {
			continue // the owner may have just exited: try to take its place
		}
		if err != nil {
			return out, err
		}
		return out, json.Unmarshal(raw, &out)
	}
}

// relay leaves a request for the owner and waits for its answer.
func (a *App) relay(ctx context.Context, op string, in any) (json.RawMessage, error) {
	args, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	body, _ := json.Marshal(rpcRequest{Op: op, Args: args, Deadline: deadline})
	if err := os.MkdirAll(a.rpcDir(), 0o700); err != nil {
		return nil, err
	}
	base := filepath.Join(a.rpcDir(), uuid.NewString())
	if err := writeAtomic(base+".req", body); err != nil {
		return nil, err
	}
	defer os.Remove(base + ".res")
	claimBy := time.Now().Add(claimWithin)
	for {
		if data, err := os.ReadFile(base + ".res"); err == nil {
			var res rpcResponse
			if err := json.Unmarshal(data, &res); err != nil {
				return nil, err
			}
			if res.Error != "" {
				return nil, errors.New(res.Error)
			}
			return res.Result, nil
		}
		if !claimBy.IsZero() && time.Now().After(claimBy) {
			if os.Remove(base+".req") == nil {
				return nil, errNoOwner
			}
			claimBy = time.Time{} // taken: from here on it may have been executed
		}
		select {
		case <-ctx.Done():
			if os.Remove(base+".req") == nil {
				return nil, errors.New("cancelled before it started; nothing was done")
			}
			return nil, fmt.Errorf("the action was started but did not confirm in time; check the chat before repeating it (%w)", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// serveOwner answers what other processes leave in rpc/ and media/want/ while this one
// owns the connection. It sleeps until the folders change.
func (a *App) serveOwner(wa *WA, st *Store, stop <-chan struct{}) {
	want := filepath.Join(a.mediaDir(), "want")
	_ = os.MkdirAll(want, 0o700)
	_ = os.MkdirAll(a.rpcDir(), 0o700)
	a.cleanRPC()

	var changed <-chan fsnotify.Event
	every := 10 * time.Second // safety net, and retries what waits for a connection
	if w, err := fsnotify.NewWatcher(); err == nil {
		defer w.Close()
		if w.Add(want) == nil && w.Add(a.rpcDir()) == nil {
			changed = w.Events
		}
	}
	if changed == nil {
		every = 500 * time.Millisecond
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	downloads := make(chan struct{}, 4)
	var running sync.Map
	for {
		a.takeRequests(wa, st)
		a.takeDownloads(wa, st, want, downloads, &running)
		select {
		case <-stop:
			return
		case _, ok := <-changed:
			if !ok {
				changed = nil
			}
		case <-tick.C:
		case <-wa.loggedIn:
		}
	}
}

func (a *App) cleanRPC() {
	entries, _ := os.ReadDir(a.rpcDir())
	for _, e := range entries {
		if info, err := e.Info(); err == nil && time.Since(info.ModTime()) > 5*time.Minute {
			_ = os.Remove(filepath.Join(a.rpcDir(), e.Name()))
		}
	}
}

func (a *App) takeRequests(wa *WA, st *Store) {
	entries, _ := os.ReadDir(a.rpcDir())
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), ".req")
		if !ok {
			continue
		}
		base := filepath.Join(a.rpcDir(), id)
		if os.Rename(base+".req", base+".run") != nil {
			continue // withdrawn
		}
		go func() {
			defer os.Remove(base + ".run")
			var res rpcResponse
			result, err := a.perform(base+".run", wa, st)
			if err == nil {
				res.Result, err = json.Marshal(result)
			}
			if err != nil {
				res = rpcResponse{Error: err.Error()}
			}
			data, _ := json.Marshal(res)
			_ = writeAtomic(base+".res", data)
		}()
	}
}

func (a *App) perform(path string, wa *WA, st *Store) (any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var req rpcRequest
	if err := json.Unmarshal(data, &req); err != nil {
		return nil, err
	}
	op := a.ops[req.Op]
	if op == nil {
		return nil, fmt.Errorf("the process that holds the WhatsApp connection does not know %q; restart the MCP clients so they all run the same version", req.Op)
	}
	ctx, cancel := context.WithDeadline(context.Background(), req.Deadline)
	defer cancel()
	if err := wa.ready(ctx); err != nil {
		return nil, err
	}
	return op(ctx, &Live{a, wa, st}, req.Args)
}

func (a *App) takeDownloads(wa *WA, st *Store, dir string, slots chan struct{}, running *sync.Map) {
	wants, _ := os.ReadDir(dir)
	if len(wants) == 0 || !wa.online() {
		return // keep the requests until we are connected
	}
	for _, w := range wants {
		key := w.Name()
		if _, busy := running.LoadOrStore(key, true); busy {
			continue
		}
		go func() {
			defer running.Delete(key)
			slots <- struct{}{}
			defer func() { <-slots }()
			if _, err := os.Stat(a.wantPath(key)); err != nil {
				return // finished between the listing and here
			}
			if err := a.download(wa, st, key); err != nil {
				_ = writeAtomic(a.errorPath(key), []byte(err.Error()))
			}
			_ = os.Remove(a.wantPath(key))
		}()
	}
}
