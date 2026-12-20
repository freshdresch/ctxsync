package spinwait_test

import (
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/freshdresch/ctxsync/spinwait"
)

func TestUntil(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(2))
	tests := []struct {
		name     string
		policy   spinwait.Policy
		holdsAt  int // the check at which the condition holds, or 0 for never
		expected int
	}{
		{"NeverHolds", spinwait.Policy{Spins: 5, Yields: 3}, 0, 9},
		{"HoldsDuringSpins", spinwait.Policy{Spins: 5, Yields: 3}, 3, 3},
		{"HoldsDuringYields", spinwait.Policy{Spins: 5, Yields: 3}, 8, 8},
		{"ZeroPolicy", spinwait.Policy{}, 0, 1},
		{"NegativeFields", spinwait.Policy{Spins: -1, Yields: -1}, 0, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The second call shows that the first left nothing behind.
			for call := range 2 {
				checks := 0
				held := tc.policy.Until(func() bool {
					checks++
					return checks == tc.holdsAt
				})
				assert.Equal(t, tc.holdsAt > 0, held, "call %d", call)
				assert.Equal(t, tc.expected, checks, "call %d", call)
			}
		})
	}
}

// TestOneProcessor goes down to one processor during a check and starts a goroutine, which then
// runs only if the wait gives up that processor.
func TestOneProcessor(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(2))
	policy := spinwait.Policy{Spins: 20, Yields: 1}
	tests := []struct {
		name            string
		startAt, readAt int
		expectedRan     bool
	}{
		{"OnlyYields", 1, 2, true},
		{"StartedSpinKeepsProcessor", 2, 12, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			matched := false
			// The scheduler can resume the wait first after a yield, or preempt a spin, so retry.
			for try := 0; try < 10 && !matched; try++ {
				runtime.GOMAXPROCS(2)
				var ran atomic.Bool
				checks := 0
				matched = policy.Until(func() bool {
					checks++
					if checks == tc.startAt {
						runtime.GOMAXPROCS(1)
						go ran.Store(true)
					}
					return checks == tc.readAt && ran.Load() == tc.expectedRan
				})
			}
			assert.True(t, matched)
		})
	}
}

func TestUntilAllocations(t *testing.T) {
	var ready atomic.Bool
	policy := spinwait.Policy{Spins: 10, Yields: 1}
	assert.Zero(t, testing.AllocsPerRun(100, func() { policy.Until(ready.Load) }))
}
