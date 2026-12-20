// Package spinwait polls briefly for something another running goroutine is about to do, before
// the caller blocks.
//
// Spinning pays when the awaited goroutine runs on another core and finishes within a few
// microseconds, such as at the end of a short lock hold or a queue handoff. It does not pay for
// ordinary network or disk IO, where the runtime parks the goroutine and the core does other work.
//
// A caller that gets false from [Policy.Until] blocks in its own way:
//
//	if policy.Until(ready.Load) {
//		return
//	}
//	// Block, such as on a channel that stays closed, or check again after registering as a waiter.
package spinwait

import "runtime"

// Policy says how long a wait polls before its caller should block. The zero Policy checks once,
// and a negative field counts as zero.
type Policy struct {
	// Spins is how many more times to check after the first check, without giving up the processor.
	// How long they take depends on the machine and on the cost of a check, so tune the count for
	// each use. Spinning beyond some tens of microseconds usually wastes a core. Spins has no
	// effect if GOMAXPROCS is 1.
	Spins int
	// Yields is how many more times to check after the spins, each after runtime.Gosched. They have
	// no bound in time, because on a busy machine one Gosched can take many milliseconds.
	Yields int
}

// Until can return while condition is still false, so callers must use the result. It polls
// condition and reports whether it held before the policy ran out. It panics if condition is nil.
// It promises no memory ordering, so the condition's own atomics or locks must provide it.
func (p Policy) Until(condition func() bool) bool {
	if condition() {
		return true
	}

	if p.Spins > 0 && runtime.GOMAXPROCS(0) > 1 {
		for range p.Spins {
			if condition() {
				return true
			}
		}
	}

	for range p.Yields {
		runtime.Gosched()
		if condition() {
			return true
		}
	}
	return false
}
