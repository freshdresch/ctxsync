package spinwait_test

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/freshdresch/ctxsync/spinwait"
)

func BenchmarkReadyAtOnce(b *testing.B) {
	policy := spinwait.Policy{Spins: 1000, Yields: 10}
	var ready atomic.Bool
	ready.Store(true)

	b.ReportAllocs()
	for b.Loop() {
		policy.Until(ready.Load)
	}
}

// BenchmarkRoundTrip measures two handoffs, one to another goroutine and one back.
func BenchmarkRoundTrip(b *testing.B) {
	policy := spinwait.Policy{Spins: 1000, Yields: 10}
	var partnersTurn atomic.Bool
	awaitTurn := func(partners bool) {
		isTurn := func() bool { return partnersTurn.Load() == partners }
		for !policy.Until(isTurn) {
			runtime.Gosched()
		}
	}

	finished := false
	var partner sync.WaitGroup
	partner.Go(func() {
		for {
			awaitTurn(true)
			if finished {
				return
			}
			partnersTurn.Store(false)
		}
	})

	b.ReportAllocs()
	for b.Loop() {
		partnersTurn.Store(true)
		awaitTurn(false)
	}

	finished = true
	partnersTurn.Store(true)
	partner.Wait()
}
