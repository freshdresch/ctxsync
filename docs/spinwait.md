# Spin-wait

Package `spinwait` polls briefly for something another running goroutine is about to do, before the caller blocks.

Spinning pays when the awaited goroutine runs on another core and finishes within a few microseconds, such as at the end of a short lock hold or a queue handoff. It does not pay for ordinary network or disk IO, where the runtime parks the goroutine and the core does other work.

`spinwait` is a package of its own because its waits take no context. If the condition does not hold after a limited number of checks, the caller blocks in its own way.

## Example

```go
import "github.com/freshdresch/ctxsync/spinwait"

var policy = spinwait.Policy{Spins: 1000, Yields: 10}

// awaitReady returns once ready is true. The other goroutine sets ready and then closes done.
func awaitReady(ready *atomic.Bool, done <-chan struct{}) {
	if policy.Until(ready.Load) {
		return
	}
	<-done
}
```

The signal can arrive between the last check and the block. Block on something that keeps the signal, such as a channel that stays closed, or check the condition again after you register as a waiter.

## API

| Field or method | Description |
|---|---|
| `Policy.Spins` | How many more times to check after the first check, without giving up the processor. |
| `Policy.Yields` | How many more times to check after the spins, each after a call of `runtime.Gosched`. |
| `Policy.Until(condition)` | Polls `condition` and reports whether it held before the policy ran out. It panics if `condition` is nil. It does not allocate. |

The zero `Policy` checks once. A negative field counts as zero.

## Rules

### The order of the checks

1. The first check comes at once.
2. Then come `Spins` checks, one right after the other, without giving up the processor.
3. Then come `Yields` checks, each after a call of `runtime.Gosched`.

`Until` returns true after the first check that holds, and makes no check after it. It returns false after the last check that does not, so always use the result. A panic or `runtime.Goexit` in the condition passes through.

### Nothing has a bound in time

The spins last as long as their checks, and the operating system can pause them. `runtime.Gosched` returns when the scheduler gets back to the goroutine. In one test with 20 busy goroutines on 2 processors, a single call took more than 100 ms. On a busy machine, few or no yields can be the better choice.

### Choosing Spins

Divide the usual length of the awaited work, which should be a few microseconds at most, by the cost of one check, and measure. The length of a spin depends on the machine and on the cost of a check, so a count is tuned for its use. A count that fits an atomic load is far too high for a check that takes a lock.

On an AMD Ryzen 7 5800X, 1000 spins on an `atomic.Bool` that stayed false took between 1.1 and 1.5 µs. Spinning beyond some tens of microseconds usually wastes a core. The package sets no upper limit.

### One processor

If `GOMAXPROCS` is 1, the awaited goroutine usually cannot run during a short spin, so `Spins` has no effect. `GOMAXPROCS` is read when a spin starts, so a policy can be a package variable and follows later changes. Each read takes the scheduler's lock for a moment.

### Waiting for several conditions

Check all of them in one function, so that they share the policy's checks:

```go
next := 0
allFree := policy.Until(func() bool {
	for next < len(slots) && slots[next].isFree() {
		next++
	}
	return next == len(slots)
})
```

If `allFree` is false, only the slots from `next` onward are left to wait for. This relies on a free slot staying free.

### Working between the spins and the yields

To do something between spinning and yielding, such as registering as a waiter, make two calls with two policies:

```go
spins := spinwait.Policy{Spins: 1000}
if spins.Until(ready.Load) {
	return
}

waiter := register()
defer waiter.unregister()
yields := spinwait.Policy{Yields: 10}
if yields.Until(ready.Load) {
	return
}
<-waiter.wakeup
```

The first check of the second call is the check after registering. The example relies on three things:

- `ready` stays true once it is set.
- The signaler sets `ready` before it looks for waiters, and then closes `wakeup` or sends to it. If it sends, `wakeup` has room for one value, so a signal that comes before the receive is kept and the signaler does not block.
- Each registration uses a new `wakeup` channel and gets at most one signal, because a return from the second call can leave a signal in the channel.

### Memory ordering

`Until` promises no memory ordering, so the condition must read shared state through an atomic or under a lock. Goroutines can share a `Policy` that none of them changes.
