package chromedp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chromedp/cdproto"
	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/runtime"
	"github.com/chromedp/cdproto/target"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

// fakeCDP is a browser endpoint the test scripts, so the state the
// connection's loop meets is built, not waited for: it answers what an attach
// sends, holds the answer to a call the test names until the test sends it,
// and sends events on a session when told. Every write goes out on one
// socket in the order the test makes it.
type fakeCDP struct {
	url    string
	server *httptest.Server

	writeMu sync.Mutex
	conn    net.Conn

	mu         sync.Mutex
	nextTarget int
	holds      map[string]*fakeHold

	// closed is closed when the client's side of the socket has closed.
	closed chan struct{}
}

// fakeHold is one withheld answer: seen is closed when its call arrives, and
// the answer goes out when the test calls send.
type fakeHold struct {
	f      *fakeCDP
	seen   chan struct{}
	answer []byte
}

type fakeMessage struct {
	ID        int64           `json:"id,omitempty"`
	SessionID string          `json:"sessionId,omitempty"`
	Method    string          `json:"method,omitempty"`
	Params    json.RawMessage `json:"params,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
}

func newFakeCDP(t *testing.T) *fakeCDP {
	t.Helper()
	f := &fakeCDP{holds: map[string]*fakeHold{}, closed: make(chan struct{})}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, _, err := ws.UpgradeHTTP(r, w)
		if err != nil {
			return
		}
		f.writeMu.Lock()
		f.conn = conn
		f.writeMu.Unlock()
		defer close(f.closed)
		defer conn.Close()
		for {
			data, err := wsutil.ReadClientText(conn)
			if err != nil {
				return
			}
			var m fakeMessage
			if json.Unmarshal(data, &m) == nil && m.ID != 0 {
				f.answer(m)
			}
		}
	}))
	t.Cleanup(func() {
		f.writeMu.Lock()
		if f.conn != nil {
			f.conn.Close()
		}
		f.writeMu.Unlock()
		f.server.Close()
	})
	f.url = "ws" + strings.TrimPrefix(f.server.URL, "http")
	return f
}

// hold withholds the answer to the next call of method on sessionID ("" for
// a browser-level call).
func (f *fakeCDP) hold(method string, sessionID target.SessionID) *fakeHold {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := &fakeHold{f: f, seen: make(chan struct{})}
	f.holds[method+"|"+string(sessionID)] = h
	return h
}

// send writes the withheld answer now, after everything written before it.
func (h *fakeHold) send(t *testing.T) {
	t.Helper()
	waitClosed(t, h.seen, "the held call reached the endpoint")
	h.f.write(t, h.answer)
}

func (f *fakeCDP) answer(m fakeMessage) {
	f.mu.Lock()
	var result any = struct{}{}
	switch m.Method {
	case "Target.createTarget":
		f.nextTarget++
		result = map[string]any{"targetId": fmt.Sprintf("T%d", f.nextTarget)}
	case "Target.attachToTarget":
		var p struct {
			TargetID string `json:"targetId"`
		}
		_ = json.Unmarshal(m.Params, &p)
		result = map[string]any{"sessionId": "S-" + p.TargetID}
	case "Runtime.evaluate":
		result = map[string]any{"result": map[string]any{"type": "object", "className": "Window"}}
	case "Page.getFrameTree":
		result = map[string]any{"frameTree": map[string]any{"frame": map[string]any{"id": strings.TrimPrefix(m.SessionID, "S-"), "loaderId": "L", "url": "about:blank", "securityOrigin": "null", "mimeType": "text/html"}}}
	case "DOM.getDocument":
		result = map[string]any{"root": map[string]any{"nodeId": 1, "backendNodeId": 1, "nodeType": 9, "nodeName": "#document", "localName": "", "nodeValue": ""}}
	case "Test.echo":
		result = m.Params
	}
	raw, _ := json.Marshal(result)
	data, _ := json.Marshal(fakeMessage{ID: m.ID, SessionID: m.SessionID, Result: raw})
	key := m.Method + "|" + m.SessionID
	h := f.holds[key]
	delete(f.holds, key)
	f.mu.Unlock()
	if h != nil {
		h.answer = data
		close(h.seen)
		return
	}
	f.write(nil, data)
}

func (f *fakeCDP) write(t *testing.T, data []byte) {
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	// A connection whose loop has stopped reads nothing more; a bounded
	// write fails the test instead of hanging it.
	_ = f.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := wsutil.WriteServerText(f.conn, data); err != nil && t != nil {
		t.Fatalf("fake browser: write: %v", err)
	}
}

// console sends a Runtime.consoleAPICalled on sessionID whose one argument
// is value.
func (f *fakeCDP) console(t *testing.T, sessionID target.SessionID, value int) {
	f.write(t, fmt.Appendf(nil, `{"method":"Runtime.consoleAPICalled","sessionId":%q,"params":{"type":"log","args":[{"type":"number","value":%d}],"executionContextId":1,"timestamp":1}}`, sessionID, value))
}

// dropRecorder is a WithDropEndedTargetMessages callback that keeps every
// call.
type dropRecorder struct {
	mu       sync.Mutex
	sessions []target.SessionID
	firsts   []target.SessionID
}

func (r *dropRecorder) onDrop(sessionID target.SessionID, first bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions = append(r.sessions, sessionID)
	if first {
		r.firsts = append(r.firsts, sessionID)
	}
}

func (r *dropRecorder) snapshot() (sessions, firsts []target.SessionID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sessions), slices.Clone(r.firsts)
}

// fakeRoot connects to f through a remote allocator with opts and runs a
// first context, whose tab (T1, session S-T1) stays live for the test.
func fakeRoot(t *testing.T, f *fakeCDP, opts ...BrowserOption) context.Context {
	t.Helper()
	alloc, cancelAlloc := NewRemoteAllocator(context.Background(), f.url, NoModifyURL)
	root, cancelRoot := NewContext(alloc, WithBrowserOption(opts...))
	t.Cleanup(func() {
		cancelRoot()
		cancelAlloc()
	})
	runWithin(t, root, "the live tab's attach was answered")
	if got := FromContext(root).Target.SessionID; got != "S-T1" {
		t.Fatalf("live tab's session = %q, want S-T1", got)
	}
	return root
}

// attached runs a context attached to the page id on root's browser; end
// ends it (it is also ended at cleanup).
func attached(t *testing.T, root context.Context, id target.ID) (ctx context.Context, tgt *Target, end context.CancelFunc) {
	t.Helper()
	ctx, cancel := NewContext(root, WithTargetID(id))
	t.Cleanup(cancel)
	runWithin(t, ctx, "the page's attach was answered")
	return ctx, FromContext(ctx).Target, cancel
}

// runWithin runs ctx's first Run (its attach) and fails the test, naming
// what, unless it returns without error within 5 s. The bound is the test's,
// not the Run's: a deadline on a first Run's context would end the browser it
// allocates.
func runWithin(t *testing.T, ctx context.Context, what string) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("not within 5s: %s", what)
	}
}

// echo runs Test.echo with n on ctx's tab, bounded: the answer's n, or the
// error (context.DeadlineExceeded when the connection does not answer).
func echo(ctx context.Context, n int, bound time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	var res struct {
		N int `json:"n"`
	}
	err := Run(ctx, ActionFunc(func(ctx context.Context) error {
		return cdp.Execute(ctx, "Test.echo", map[string]int{"n": n}, &res)
	}))
	return res.N, err
}

// cancelAtDetach cancels ctx with Cancel and returns once chromedp's own
// cancellation goroutine has sent its Target.detachFromTarget, which it does
// only after ctx is done; the detach's answer is held until the test sends
// it. The returned channel gives Cancel's result.
func cancelAtDetach(t *testing.T, f *fakeCDP, ctx context.Context) (*fakeHold, <-chan error) {
	t.Helper()
	detach := f.hold("Target.detachFromTarget", "")
	cancelled := make(chan error, 1)
	go func() { cancelled <- Cancel(ctx) }()
	waitClosed(t, detach.seen, "the cancellation's detach reached the endpoint")
	return detach, cancelled
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("not within 10s: %s", what)
	}
}

func waitErr(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("not within 10s: %s", what)
		return nil
	}
}

// socketOpen reports whether the client's side of f's socket is still open.
func (f *fakeCDP) socketOpen() bool {
	select {
	case <-f.closed:
		return false
	default:
		return true
	}
}

// endKeptOpen ends ctx, an attached context, marked with KeepTargetOpen:
// its target's run ends and nothing detaches or closes the page, so no timer
// of chromedp's runs. It returns once ctx is done.
func endKeptOpen(ctx context.Context, cancel context.CancelFunc) {
	KeepTargetOpen(ctx)
	cancel()
	<-ctx.Done()
}

// parkedGoroutines counts, in a dump of every goroutine, those blocked in a
// select in the browser's reader handing a session message to the loop
// (browser.go's incomingQueue send, which holds one: the loop is not taking
// messages) and those blocked in a select in routeOrDrop. The rows that read
// it do not run in parallel, so every goroutine it counts is their own or a
// leftover of a test before them; they assert exactly one of each.
func parkedGoroutines() (readers, drops int) {
	buf := make([]byte, 4<<20)
	dump := string(buf[:goruntime.Stack(buf, true)])
	for _, g := range strings.Split(dump, "\n\n") {
		if !strings.Contains(g, "[select") {
			continue
		}
		if strings.Contains(g, "chromedp.(*Browser).run.func1(") {
			readers++
		}
		if strings.Contains(g, "chromedp.(*Browser).routeOrDrop(") {
			drops++
		}
	}
	return readers, drops
}

// parkBound bounds each poll of a dump-reading row: waitClosed's bound, the
// file's bound for a step that waits on nothing but the scheduler (every
// message the step needs is written before the poll begins).
const parkBound = 10 * time.Second

// pollUntil checks cond at once and on each tick of a 10 ms ticker until it
// holds or bound passes, and reports cond's last value.
func pollUntil(bound time.Duration, cond func() bool) bool {
	if cond() {
		return true
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(bound)
	defer deadline.Stop()
	for {
		select {
		case <-tick.C:
			if cond() {
				return true
			}
		case <-deadline.C:
			return cond()
		}
	}
}

// requireNoneParked requires, before a dump-reading row builds its browser,
// that no goroutine is parked: one would be a neighbour's leak.
func requireNoneParked(t *testing.T) {
	t.Helper()
	if readers, drops := parkedGoroutines(); readers != 0 || drops != 0 {
		t.Fatalf("premise (fixture) not met: before this row built its browser, a neighbour leaked %d readers blocked and %d in routeOrDrop", readers, drops)
	}
}

// requireParked polls, within parkBound, until the loop is parked with the
// reader blocked behind it (and, with inDrop, the loop in routeOrDrop), then
// requires exactly one such goroutine of each at the end of the poll:
// another test's leftover makes the row fail rather than meet its premise.
func requireParked(t *testing.T, inDrop bool) {
	t.Helper()
	readers, drops := 0, 0
	pollUntil(parkBound, func() bool {
		readers, drops = parkedGoroutines()
		return readers > 0 && (drops > 0 || !inDrop)
	})
	if readers != 1 || (inDrop && drops != 1) {
		t.Fatalf("premise (fixture) not met: want exactly one reader blocked behind the loop%s; the goroutine dump has %d readers blocked and %d in routeOrDrop", map[bool]string{true: " and exactly one loop in routeOrDrop", false: ""}[inDrop], readers, drops)
	}
}

// joinLoop waits, within parkBound, until b's connection is closed (its
// loop's deferred close: the loop has returned), its reader has returned,
// and nothing is parked: a dump-reading row leaves nothing for the next.
func joinLoop(t *testing.T, f *fakeCDP, b *Browser) {
	t.Helper()
	closed, lost, readers, drops := false, false, 0, 0
	pollUntil(parkBound, func() bool {
		closed, lost = isClosed(f.closed), isClosed(b.LostConnection)
		readers, drops = parkedGoroutines()
		return closed && lost && readers == 0 && drops == 0
	})
	if !closed || !lost || readers != 0 || drops != 0 {
		t.Errorf("the row's own loop was not joined within %s: connection closed=%v, reader returned=%v, %d readers blocked, %d in routeOrDrop", parkBound, closed, lost, readers, drops)
	}
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// waitDrops polls, within parkBound, until drops holds n calls, and returns
// what it holds then.
func waitDrops(drops *dropRecorder, n int) (sessions, firsts []target.SessionID) {
	pollUntil(parkBound, func() bool {
		sessions, firsts = drops.snapshot()
		return len(sessions) >= n
	})
	return sessions, firsts
}

// holdListener makes ctx's target's listener block inside its first
// console event until release is called, so the target's reader takes no
// more messages from its queue; entered is closed when it blocks.
func holdListener(ctx context.Context) (entered <-chan struct{}, release func()) {
	in, out := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	ListenTarget(ctx, func(ev any) {
		if _, ok := ev.(*runtime.EventConsoleAPICalled); ok {
			once.Do(func() {
				close(in)
				<-out
			})
		}
	})
	return in, func() { releaseOnce.Do(func() { close(out) }) }
}

// dropFlood is more events than a target's queue holds (1,024).
const dropFlood = 1100

// The built state: a context attached to a page ends (marked keep-open, as
// the driver's keep-open paths end theirs: nothing detaches the page), and
// the page then sends more events than its target's queue holds. Today's
// loop (option off) waits on that full queue for the life of the connection:
// the next command on another tab is not answered while the connection is
// still up, a freeze. With WithDropEndedTargetMessages the loop drops those
// events, every one reported for that session, and the connection answers.
func TestDropEndedTargetMessagesBuilt(t *testing.T) {
	t.Parallel()
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("option=%v", on), func(t *testing.T) {
			t.Parallel()
			f := newFakeCDP(t)
			drops := &dropRecorder{}
			var opts []BrowserOption
			if on {
				opts = append(opts, WithDropEndedTargetMessages(drops.onDrop))
			}
			root := fakeRoot(t, f, opts...)
			ctx, ended, end := attached(t, root, "P2")
			queue := cap(ended.messageQueue)
			if queue >= dropFlood {
				t.Fatalf("premise (fixture): the flood (%d) must exceed the target's queue (%d)", dropFlood, queue)
			}
			endKeptOpen(ctx, end)
			for i := range dropFlood {
				f.console(t, ended.SessionID, i)
			}
			if !on {
				// The premise, by value: the ended target's queue is full.
				full := false
				for deadline := time.Now().Add(5 * time.Second); !full && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					full = len(ended.messageQueue) == queue
				}
				if !full {
					t.Fatalf("premise (fixture) not met: the ended target's queue holds %d of %d", len(ended.messageQueue), queue)
				}
			}
			n, err := echo(root, 7, 3*time.Second)
			sessions, firsts := drops.snapshot()
			t.Logf("BUILT option=%v queue=%d queued=%d answered=%v n=%d socketOpen=%v drops=%d firsts=%v", on, queue, len(ended.messageQueue), err == nil, n, f.socketOpen(), len(sessions), firsts)
			if !on {
				// A freeze: the deadline's error, with the socket still up.
				if !errors.Is(err, context.DeadlineExceeded) || n != 0 {
					t.Fatalf("today's loop: the next command gave n=%d, err=%v; want no answer within 3s (context.DeadlineExceeded)", n, err)
				}
				if !f.socketOpen() {
					t.Fatal("today's loop: the socket closed, which is no freeze")
				}
				return
			}
			if err != nil || n != 7 {
				t.Fatalf("the next command: n=%d, err=%v; want 7, nil", n, err)
			}
			if len(ended.messageQueue) != 0 {
				t.Fatalf("%d events were queued for an ended target", len(ended.messageQueue))
			}
			want := slices.Repeat([]target.SessionID{"S-P2"}, dropFlood)
			if !slices.Equal(sessions, want) || !slices.Equal(firsts, []target.SessionID{"S-P2"}) {
				t.Fatalf("drops: %d (firsts %v); want %d on S-P2, one first", len(sessions), firsts, dropFlood)
			}
		})
	}
}

// Nothing live is dropped: beside the flooded ended target, a busy live tab
// receives every one of its 3,000 events, in order, by value, and its
// command's answer; drops are reported only for the ended target's session,
// and only for what arrives after its context ended: an event queued while
// it was live stays queued and is not reported. The ended context is marked
// keep-open, so nothing of chromedp's (no detach, no timer) runs during the
// flood: each step waits on the one before it.
func TestDropEndedTargetMessagesKeepsLiveTargets(t *testing.T) {
	t.Parallel()
	const liveEvents = 3000
	for _, queuedFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("queued_before_cancel=%v", queuedFirst), func(t *testing.T) {
			t.Parallel()
			f := newFakeCDP(t)
			drops := &dropRecorder{}
			root := fakeRoot(t, f, WithDropEndedTargetMessages(drops.onDrop))
			var liveMu sync.Mutex
			var live []int
			ListenTarget(root, func(ev any) {
				if ev, ok := ev.(*runtime.EventConsoleAPICalled); ok {
					var v int
					_ = json.Unmarshal(ev.Args[0].Value, &v)
					liveMu.Lock()
					live = append(live, v)
					liveMu.Unlock()
				}
			})
			ctx, ended, end := attached(t, root, "P2")
			var seenMu sync.Mutex
			var seen []int
			unblock := make(chan struct{})
			const queued = 5
			if queuedFirst {
				// The ended target's reader is held inside its listener on
				// its first event, so the next five stay in its queue.
				entered := make(chan struct{})
				ListenTarget(ctx, func(ev any) {
					if ev, ok := ev.(*runtime.EventConsoleAPICalled); ok {
						var v int
						_ = json.Unmarshal(ev.Args[0].Value, &v)
						seenMu.Lock()
						seen = append(seen, v)
						seenMu.Unlock()
						if v == 0 {
							close(entered)
							<-unblock
						}
					}
				})
				f.console(t, ended.SessionID, 0)
				waitClosed(t, entered, "the ended target's listener got its first event")
				for i := 1; i <= queued; i++ {
					f.console(t, ended.SessionID, i)
				}
				for deadline := time.Now().Add(5 * time.Second); len(ended.messageQueue) != queued; time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("premise (fixture) not met: %d events queued, want %d", len(ended.messageQueue), queued)
					}
				}
			}
			endKeptOpen(ctx, end)
			for i := range liveEvents {
				f.console(t, "S-T1", i)
				if i < dropFlood {
					f.console(t, ended.SessionID, 1000+i)
				}
			}
			n, err := echo(root, 9, 10*time.Second)
			close(unblock)
			if err != nil || n != 9 {
				t.Fatalf("the live tab's command: n=%d, err=%v; want 9, nil", n, err)
			}
			// The live tab's events go through its own reader, after the
			// loop; wait for the last before comparing.
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				liveMu.Lock()
				got := len(live)
				liveMu.Unlock()
				if got >= liveEvents || time.Now().After(deadline) {
					break
				}
			}
			liveMu.Lock()
			gotLive := slices.Clone(live)
			liveMu.Unlock()
			wantLive := make([]int, liveEvents)
			for i := range wantLive {
				wantLive[i] = i
			}
			if !slices.Equal(gotLive, wantLive) {
				t.Fatalf("the live tab got %d events (first difference at %d); want 0..%d in order", len(gotLive), firstDifference(gotLive, wantLive), liveEvents-1)
			}
			sessions, firsts := drops.snapshot()
			want := slices.Repeat([]target.SessionID{"S-P2"}, dropFlood)
			if !slices.Equal(sessions, want) || !slices.Equal(firsts, []target.SessionID{"S-P2"}) {
				t.Fatalf("drops: %d (firsts %v); want exactly %d, all on S-P2, one first", len(sessions), firsts, dropFlood)
			}
			seenMu.Lock()
			defer seenMu.Unlock()
			if queuedFirst && !slices.Equal(seen, []int{0}) {
				t.Fatalf("the ended target's listener saw %v; want [0]", seen)
			}
			t.Logf("LIVE queued_before_cancel=%v live=%d drops=%d firsts=%v ended_listener=%v", queuedFirst, len(gotLive), len(sessions), firsts, seen)
		})
	}
}

func firstDifference(a, b []int) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

// An answer in flight on the ended session: the command is sent while the
// context is live, the context ends, and the answer arrives after. Its
// caller gets context.Canceled, as today; with the option the answer is
// reported as that session's one drop. The cancellation's own detach, a
// browser-level answer, is still read.
func TestDropEndedTargetMessagesAnswerInFlight(t *testing.T) {
	t.Parallel()
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("option=%v", on), func(t *testing.T) {
			t.Parallel()
			f := newFakeCDP(t)
			drops := &dropRecorder{}
			var opts []BrowserOption
			if on {
				opts = append(opts, WithDropEndedTargetMessages(drops.onDrop))
			}
			root := fakeRoot(t, f, opts...)
			ctx, ended, _ := attached(t, root, "P2")
			slow := f.hold("Test.echo", ended.SessionID)
			execErr := make(chan error, 1)
			go func() {
				execErr <- Run(ctx, ActionFunc(func(ctx context.Context) error {
					return cdp.Execute(ctx, "Test.echo", map[string]int{"n": 3}, nil)
				}))
			}()
			waitClosed(t, slow.seen, "the command reached the endpoint")
			detach, cancelErr := cancelAtDetach(t, f, ctx)
			slow.send(t)
			detach.send(t)
			eErr := waitErr(t, execErr, "the command returned")
			cErr := waitErr(t, cancelErr, "Cancel returned")
			n, err := echo(root, 5, 3*time.Second)
			sessions, firsts := drops.snapshot()
			t.Logf("INFLIGHT option=%v execErr=%v cancelErr=%v answered=%v drops=%v firsts=%v", on, eErr, cErr, err == nil, sessions, firsts)
			if !errors.Is(eErr, context.Canceled) {
				t.Fatalf("the in-flight command: %v; want context.Canceled", eErr)
			}
			if cErr != nil {
				t.Fatalf("the cancellation's detach and close: %v", cErr)
			}
			if err != nil || n != 5 {
				t.Fatalf("the next command: n=%d, err=%v", n, err)
			}
			wantDrops, wantFirsts := []target.SessionID{"S-P2"}, []target.SessionID{"S-P2"}
			if !on {
				wantDrops, wantFirsts = nil, nil
			}
			if !slices.Equal(sessions, wantDrops) || !slices.Equal(firsts, wantFirsts) {
				t.Fatalf("drops %v firsts %v; want %v %v", sessions, firsts, wantDrops, wantFirsts)
			}
		})
	}
}

// The loop already waiting: a page that is still live has a full queue (its
// listener holds its first event, so its reader takes no more), and the loop
// is parked on the next send to it, with the reader blocked behind the loop.
// Then the page's run ends. With the option, the loop drops the message it
// was waiting to send (reported first) and the two behind it, and a command
// on another, live tab is answered. On today's loop the same order stays
// frozen: the command is not answered while the socket is up.
//
// Not parallel, nor its subtests: it reads a dump of every goroutine in the
// process (parkedGoroutines), and a sequential test never overlaps another.
func TestDropEndedTargetMessagesWhileTheLoopWaits(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("option=%v", on), func(t *testing.T) {
			f := newFakeCDP(t)
			drops := &dropRecorder{}
			var opts []BrowserOption
			if on {
				opts = append(opts, WithDropEndedTargetMessages(drops.onDrop))
			}
			requireNoneParked(t)
			// Registered before fakeRoot's, so it runs after the root is
			// cancelled: the row's own loop is joined before it returns.
			var b *Browser
			t.Cleanup(func() {
				if b != nil {
					joinLoop(t, f, b)
				}
			})
			root := fakeRoot(t, f, opts...)
			b = FromContext(root).Browser
			ctx, page, end := attached(t, root, "P2")
			entered, release := holdListener(ctx)
			t.Cleanup(release)
			// The fork's queue size (browser.go makes it), read off the page.
			queue := cap(page.messageQueue)
			f.console(t, page.SessionID, 0)
			waitClosed(t, entered, "premise (fixture): the page's listener holds its first event")
			// The queue's worth, then one the loop parks on, one in the
			// reader's hand-off, and one the reader holds.
			for i := 1; i <= queue+3; i++ {
				f.console(t, page.SessionID, i)
			}
			if !pollUntil(parkBound, func() bool { return len(page.messageQueue) == queue }) {
				t.Fatalf("premise (fixture) not met: the live page's queue holds %d of %d", len(page.messageQueue), queue)
			}
			requireParked(t, on)
			if got, _ := drops.snapshot(); len(got) != 0 {
				t.Fatalf("premise (fixture): %d drops before the page's run ended", len(got))
			}
			endKeptOpen(ctx, end)
			if !on {
				n, err := echo(root, 7, 3*time.Second)
				t.Logf("WAITS option=false answered=%v err=%v socketOpen=%v", err == nil, err, f.socketOpen())
				if !errors.Is(err, context.DeadlineExceeded) || n != 0 {
					t.Fatalf("today's loop: the command on the live tab gave n=%d, err=%v; want no answer within 3s (context.DeadlineExceeded)", n, err)
				}
				if !f.socketOpen() {
					t.Fatal("today's loop: the socket closed, which is no freeze")
				}
				return
			}
			sessions, firsts := waitDrops(drops, 3)
			t.Logf("WAITS option=true drops=%v firsts=%v", sessions, firsts)
			if !slices.Equal(sessions, []target.SessionID{"S-P2", "S-P2", "S-P2"}) || !slices.Equal(firsts, []target.SessionID{"S-P2"}) {
				t.Fatalf("drops %v firsts %v; want the waited-on message and the two behind it, all on S-P2, the first reported first", sessions, firsts)
			}
			if n, err := echo(root, 7, 3*time.Second); err != nil || n != 7 {
				t.Fatalf("the command on the live tab: n=%d, err=%v; want 7, nil", n, err)
			}
		})
	}
}

// The browser's own context ends while the loop waits on a live page's full
// queue: the loop returns (its connection is closed, as run's defer does),
// nothing is reported as dropped, and nothing is left parked. The page's
// target is added on a context of its own, not derived from the browser's:
// through an allocator every target's context derives from the one the
// browser's end follows, so this order is reachable only this way.
//
// Not parallel: it reads a dump of every goroutine in the process
// (parkedGoroutines), and a sequential test never overlaps another.
func TestDropEndedTargetMessagesBrowserEndsWhileTheLoopWaits(t *testing.T) {
	f := newFakeCDP(t)
	drops := &dropRecorder{}
	requireNoneParked(t)
	browserCtx, endBrowser := context.WithCancel(context.Background())
	defer endBrowser()
	b, err := NewBrowser(browserCtx, f.url, WithDropEndedTargetMessages(drops.onDrop))
	if err != nil {
		t.Fatal(err)
	}
	// After the deferred ends: the row's own loop is joined before it returns.
	t.Cleanup(func() { joinLoop(t, f, b) })
	pageCtx, endPage := context.WithCancel(context.Background())
	defer endPage()
	page, err := b.newExecutorForTarget(pageCtx, "P2", "S-P2")
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var once sync.Once
	page.listeners = append(page.listeners, cancelableListener{pageCtx, func(ev any) {
		if _, ok := ev.(*runtime.EventConsoleAPICalled); ok {
			once.Do(func() { close(entered); <-release })
		}
	}})
	go page.run(pageCtx)
	// The fork's queue size (browser.go makes it), read off the page.
	queue := cap(page.messageQueue)
	f.console(t, "S-P2", 0)
	waitClosed(t, entered, "premise (fixture): the page's listener holds its first event")
	// The queue's worth, then one the loop parks on, one in the reader's
	// hand-off, and one the reader holds.
	for i := 1; i <= queue+3; i++ {
		f.console(t, "S-P2", i)
	}
	if !pollUntil(parkBound, func() bool { return len(page.messageQueue) == queue }) {
		t.Fatalf("premise (fixture) not met: the live page's queue holds %d of %d", len(page.messageQueue), queue)
	}
	requireParked(t, true)
	endBrowser()
	closedByLoop := false
	select {
	case <-f.closed:
		closedByLoop = true
	case <-time.After(10 * time.Second):
	}
	sessions, _ := drops.snapshot()
	readers, inDrop := 0, 0
	pollUntil(parkBound, func() bool {
		readers, inDrop = parkedGoroutines()
		return readers == 0 && inDrop == 0
	})
	t.Logf("BROWSER-ENDS socketClosed=%v drops=%d stillBlockedReaders=%d stillInRouteOrDrop=%d", closedByLoop, len(sessions), readers, inDrop)
	if !closedByLoop {
		t.Fatal("the loop did not return when the browser's context ended: its connection was not closed within 10s")
	}
	if readers != 0 || inDrop != 0 {
		t.Fatalf("still parked after the browser's end: %d readers blocked, %d in routeOrDrop; want none", readers, inDrop)
	}
	if len(sessions) != 0 {
		t.Fatalf("%d drops reported for a live page", len(sessions))
	}
	if pageCtx.Err() != nil {
		t.Fatal("premise (fixture): the page's context ended")
	}
}

// A nil callback with the option on: a drop reports to nobody and does not
// panic, and the loop goes on.
func TestDropEndedTargetMessagesNilCallback(t *testing.T) {
	t.Parallel()
	b := &Browser{dropEnded: true}
	page := &Target{SessionID: "S-P2"}
	recovered := func() (r any) {
		defer func() { r = recover() }()
		b.dropFor(page, &cdproto.Message{SessionID: "S-P2"})
		return nil
	}()
	if recovered != nil {
		t.Fatalf("dropFor with no callback panicked: %v", recovered)
	}
	if !page.dropped {
		t.Fatal("the drop was not noted on its target")
	}
	f := newFakeCDP(t)
	root := fakeRoot(t, f, WithDropEndedTargetMessages(nil))
	ctx, ended, end := attached(t, root, "P2")
	endKeptOpen(ctx, end)
	for i := range dropFlood {
		f.console(t, ended.SessionID, i)
	}
	if n, err := echo(root, 7, 3*time.Second); err != nil || n != 7 {
		t.Fatalf("the next command after %d drops with no callback: n=%d, err=%v; want 7, nil", dropFlood, n, err)
	}
}

// A message for a page whose run is live is queued on it, not dropped, even
// with the option on: by value, on routeOrDrop itself.
func TestDropEndedTargetMessagesRouteKeepsALivePage(t *testing.T) {
	t.Parallel()
	drops := &dropRecorder{}
	b := &Browser{dropEnded: true, onDrop: drops.onDrop}
	live := make(chan struct{})
	page := &Target{SessionID: "S-P1", messageQueue: make(chan *cdproto.Message, 1), done: live}
	if !b.routeOrDrop(context.Background(), page, &cdproto.Message{SessionID: "S-P1", Method: "Runtime.consoleAPICalled"}) {
		t.Fatal("routeOrDrop reported the browser's context done")
	}
	sessions, _ := drops.snapshot()
	if len(page.messageQueue) != 1 || len(sessions) != 0 {
		t.Fatalf("a live page's message: queued %d, dropped %d; want 1 queued, 0 dropped", len(page.messageQueue), len(sessions))
	}
}
