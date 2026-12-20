package spinwait_test

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/freshdresch/ctxsync/spinwait"
)

func Example() {
	policy := spinwait.Policy{Spins: 1000, Yields: 10}
	var ready atomic.Bool
	done := make(chan struct{})

	awaitReady := func() {
		if policy.Until(ready.Load) {
			return
		}
		// A closed channel stays closed, so a close before this receive is not lost.
		<-done
	}

	go func() {
		// This usually takes longer than the policy polls, so awaitReady blocks.
		time.Sleep(time.Millisecond)
		ready.Store(true)
		close(done)
	}()
	awaitReady()
	fmt.Println("ready")
	// Output: ready
}
