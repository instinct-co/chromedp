package chromedp

import (
	"context"
	"sync"
	"testing"

	"github.com/chromedp/cdproto/target"
)

// A context may be cancelled while its first Run is still attaching to its
// target. The cancellation goroutine reads Target while the attach sets it;
// under -race this must not report a data race. The cancel fires from the
// browser's Target.attachedToTarget event for the page, which Chrome sends
// just before its reply to Target.attachToTarget, so it lands in the middle
// of the attach.
func TestCancelDuringTargetAttach(t *testing.T) {
	t.Parallel()
	for range 30 {
		id, err := target.CreateTarget("about:blank").Do(cdpBrowserExecutor(t))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := NewContext(browserCtxForTest(t), WithTargetID(id))
		lctx, stopListening := context.WithCancel(browserCtxForTest(t))
		var cancelled sync.WaitGroup
		cancelled.Add(1)
		var once sync.Once
		ListenBrowser(lctx, func(ev any) {
			if ev, ok := ev.(*target.EventAttachedToTarget); ok && ev.TargetInfo.TargetID == id {
				// Not on this goroutine: the cancellation must not be
				// ordered before the attach by the browser's event loop.
				once.Do(func() { go func() { defer cancelled.Done(); cancel() }() })
			}
		})
		_ = Run(ctx) // fails with context.Canceled whenever the cancel lands first
		once.Do(func() { cancelled.Done() })
		cancelled.Wait()
		stopListening()
		cancel()
		// A cancel that reads Target before the attach sets it leaves the
		// page open; close it so it does not leak into other tests.
		if targetOpen(t, browserCtxForTest(t), id) {
			_ = target.CloseTarget(id).Do(cdpBrowserExecutor(t))
		}
	}
}
