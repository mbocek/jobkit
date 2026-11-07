// Package leadertest is the behaviour every jobs.LeaderProvider for a fleet must share, so a
// provider on another database or coordinator is checked against the contract the scheduler needs.
package leadertest

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
)

// FailoverWithin is how soon after a leader stops the provider under test must hand over; the
// factory configures its retry and lease timings to fit.
const FailoverWithin = 3 * time.Second

// NewProvider returns a provider that competes with every other one the same test gets from it,
// as replicas of one fleet do.
type NewProvider func(t *testing.T) jobs.LeaderProvider

func Run(t *testing.T, newProvider NewProvider) {
	t.Helper()
	tests := map[string]func(*testing.T, NewProvider){
		"one leader at a time":                       oneLeaderAtATime,
		"a standby takes over when the leader stops": standbyTakesOver,
		"run returns once its context ends":          runReturnsWithItsContext,
		"different jobs lead independently":          differentJobsLeadIndependently,
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) { test(t, newProvider) })
	}
}

// keyOf keeps the subtests of one run, and runs against one shared backend, apart.
func keyOf(t *testing.T, suffix string) jobs.Key {
	return jobs.Key(strings.NewReplacer("/", "-", " ", "_").Replace(t.Name()) + suffix)
}

type leaders struct {
	running, most atomic.Int32
	current       atomic.Int32 // id of the provider whose fn runs, 0 when none
}

func (l *leaders) lead(id int32) func(context.Context) {
	return func(ctx context.Context) {
		n := l.running.Add(1)
		for m := l.most.Load(); n > m && !l.most.CompareAndSwap(m, n); m = l.most.Load() {
		}
		l.current.Store(id)
		<-ctx.Done()
		l.current.CompareAndSwap(id, 0)
		l.running.Add(-1)
	}
}

func runInBackground(ctx context.Context, wg *sync.WaitGroup, p jobs.LeaderProvider, key jobs.Key, fn func(context.Context)) {
	wg.Go(func() { p.Run(ctx, key, fn) })
}

func oneLeaderAtATime(t *testing.T, newProvider NewProvider) {
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	key := keyOf(t, "")
	var l leaders
	runInBackground(ctx, &wg, newProvider(t), key, l.lead(1))
	runInBackground(ctx, &wg, newProvider(t), key, l.lead(2))

	require.Eventually(t, func() bool { return l.running.Load() == 1 }, FailoverWithin, 10*time.Millisecond)
	require.Never(t, func() bool { return l.most.Load() > 1 }, time.Second, 10*time.Millisecond,
		"fn must never run on two replicas at once")
}

func standbyTakesOver(t *testing.T, newProvider NewProvider) {
	var wg sync.WaitGroup
	ctx1, cancel1 := context.WithCancel(t.Context())
	ctx2, cancel2 := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel1(); cancel2(); wg.Wait() })
	key := keyOf(t, "")
	var l leaders
	runInBackground(ctx1, &wg, newProvider(t), key, l.lead(1))
	runInBackground(ctx2, &wg, newProvider(t), key, l.lead(2))

	require.Eventually(t, func() bool { return l.current.Load() != 0 }, FailoverWithin, 10*time.Millisecond)
	first := l.current.Load()
	if first == 1 {
		cancel1()
	} else {
		cancel2()
	}

	require.Eventually(t, func() bool { c := l.current.Load(); return c != 0 && c != first },
		FailoverWithin, 10*time.Millisecond, "the standby leads once the leader stops")
	require.Equal(t, int32(1), l.most.Load())
}

func runReturnsWithItsContext(t *testing.T, newProvider NewProvider) {
	ctx, cancel := context.WithCancel(t.Context())
	leading := make(chan struct{})
	fnDone := make(chan struct{})
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		newProvider(t).Run(ctx, keyOf(t, ""), func(leaderCtx context.Context) {
			close(leading)
			<-leaderCtx.Done()
			close(fnDone)
		})
	}()
	waitFor(t, leading, "the only contender leads")

	cancel()

	waitFor(t, fnDone, "fn's context ends with Run's")
	waitFor(t, returned, "Run returns once its context ends")
}

func differentJobsLeadIndependently(t *testing.T, newProvider NewProvider) {
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	var l leaders
	p := newProvider(t)
	runInBackground(ctx, &wg, p, keyOf(t, "-a"), l.lead(1))
	runInBackground(ctx, &wg, p, keyOf(t, "-b"), l.lead(2))

	require.Eventually(t, func() bool { return l.running.Load() == 2 }, FailoverWithin, 10*time.Millisecond,
		"one replica leads two jobs at once")
}

func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(FailoverWithin):
		t.Fatal(what)
	}
}
