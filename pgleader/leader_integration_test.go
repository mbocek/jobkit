//go:build integration

package pgleader_test

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs/internal/pgtest"
	"edumeal-api/pkg/jobs/pgleader"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	p, stop, err := pgtest.Start(ctx)
	if err != nil {
		panic(err)
	}
	pool = p
	code := m.Run()
	stop()
	os.Exit(code)
}

func fastElector(objID int32, opts ...pgleader.Option) *pgleader.Elector {
	return fastElectorWithTTL(objID, time.Second, opts...)
}

func fastElectorWithTTL(objID int32, ttl time.Duration, opts ...pgleader.Option) *pgleader.Elector {
	return pgleader.New(pool, objID, "test", slog.New(slog.DiscardHandler), append([]pgleader.Option{
		pgleader.WithRetry(150 * time.Millisecond),
		pgleader.WithRenewInterval(150 * time.Millisecond),
		pgleader.WithLeaseTTL(ttl),
		pgleader.WithWindDownBudget(300 * time.Millisecond),
	}, opts...)...)
}

// surrenderLog records the reasons an elector reports through WithSurrenderHook.
type surrenderLog struct {
	mu      sync.Mutex
	reasons []string
}

func (l *surrenderLog) hook() pgleader.Option {
	return pgleader.WithSurrenderHook(func(reason string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.reasons = append(l.reasons, reason)
	})
}

func (l *surrenderLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.reasons...)
}

func leaseHolder(t *testing.T, objID int32) (uuid.UUID, bool) {
	t.Helper()
	var holder uuid.UUID
	err := pool.QueryRow(t.Context(),
		`SELECT holder FROM platform.leader_leases WHERE obj_id = $1`, objID).Scan(&holder)
	if err != nil {
		return uuid.Nil, false
	}
	return holder, true
}

// Two electors on the same lock object must never run fn concurrently.
func TestElector_SingleLeaderAtATime(t *testing.T) {
	ctx := t.Context()

	var running, maxConcurrent int32
	fn := func(c context.Context) {
		n := atomic.AddInt32(&running, 1)
		for {
			m := atomic.LoadInt32(&maxConcurrent)
			if n <= m || atomic.CompareAndSwapInt32(&maxConcurrent, m, n) {
				break
			}
		}
		<-c.Done()
		atomic.AddInt32(&running, -1)
	}

	const obj int32 = 90
	go fastElector(obj).Run(ctx, fn)
	go fastElector(obj).Run(ctx, fn)

	// Give both a chance to race for the lock.
	time.Sleep(time.Second)

	require.Equal(t, int32(1), atomic.LoadInt32(&running), "exactly one node should be running fn")
	require.Equal(t, int32(1), atomic.LoadInt32(&maxConcurrent), "fn must never run on two nodes at once")
}

// When the current leader stops, a standby must take over.
func TestElector_FailoverToStandby(t *testing.T) {
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel1()
	defer cancel2()

	var active atomic.Int32 // id of the node currently running fn (0 = none yet)
	mk := func(id int32) func(context.Context) {
		return func(c context.Context) {
			active.Store(id)
			<-c.Done()
		}
	}

	const obj int32 = 91
	go fastElector(obj).Run(ctx1, mk(1))
	go fastElector(obj).Run(ctx2, mk(2))

	require.Eventually(t, func() bool { return active.Load() != 0 },
		3*time.Second, 50*time.Millisecond, "a leader should become active")

	first := active.Load()
	if first == 1 {
		cancel1()
	} else {
		cancel2()
	}

	require.Eventually(t, func() bool {
		a := active.Load()
		return a != 0 && a != first
	}, 3*time.Second, 100*time.Millisecond, "standby should take over after the leader stops")
}

// A leader whose lease another holder took must stop running fn, and once that lease expires a
// standby takes it over.
func TestElector_LostLeaseSurrendersAndExpiredLeaseIsTakenOver(t *testing.T) {
	ctx := t.Context()

	var running atomic.Int32
	var surrendered atomic.Bool
	fn := func(c context.Context) {
		running.Add(1)
		<-c.Done()
		running.Add(-1)
		if ctx.Err() == nil {
			surrendered.Store(true)
		}
	}

	const obj int32 = 92
	var surrenders surrenderLog
	go fastElector(obj, surrenders.hook()).Run(ctx, fn)
	require.Eventually(t, func() bool { return running.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "a leader should become active")

	foreignHolder := uuid.New()
	_, err := pool.Exec(ctx, `UPDATE platform.leader_leases
		SET holder = $2, expires_at = now() + interval '1 hour' WHERE obj_id = $1`, obj, foreignHolder)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return surrendered.Load() && running.Load() == 0 },
		3*time.Second, 50*time.Millisecond, "the leader must stop once another holder owns the lease")
	require.Equal(t, []string{pgleader.SurrenderTakenOver}, surrenders.list())
	require.Never(t, func() bool { return running.Load() != 0 },
		3*time.Second, 100*time.Millisecond, "nobody may lead while a foreign lease is live")

	_, err = pool.Exec(ctx, `UPDATE platform.leader_leases
		SET expires_at = now() - interval '1 second' WHERE obj_id = $1`, obj)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		holder, ok := leaseHolder(t, obj)
		return running.Load() == 1 && ok && holder != foreignHolder
	}, 3*time.Second, 50*time.Millisecond, "an expired lease must be taken over")
}

// A leader that stops cleanly deletes its lease, so a standby takes over on its next retry rather
// than after the lease would have expired.
func TestElector_GracefulStopReleasesLeaseImmediately(t *testing.T) {
	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel1()
	defer cancel2()

	var active atomic.Int32
	mk := func(id int32) func(context.Context) {
		return func(c context.Context) {
			active.Store(id)
			<-c.Done()
		}
	}

	const obj int32 = 93
	const longLease = time.Hour
	var surrenders surrenderLog
	go fastElectorWithTTL(obj, longLease, surrenders.hook()).Run(ctx1, mk(1))
	require.Eventually(t, func() bool { return active.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "the first elector should lead")
	go fastElectorWithTTL(obj, longLease).Run(ctx2, mk(2))

	cancel1()

	require.Eventually(t, func() bool { return active.Load() == 2 },
		3*time.Second, 50*time.Millisecond, "the standby must take over well before the lease expires")
	require.Empty(t, surrenders.list(), "a clean stop is not a surrender")
}

func singleConnPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg := pool.Config().Copy()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	p, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	return p
}

// runUntilStopped runs elector until the returned stop is called and waits for Run to return, so a
// test can close the elector's pool afterwards - Close waits for every connection.
func runUntilStopped(elector *pgleader.Elector, fn func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		elector.Run(ctx, fn)
	}()
	return func() {
		cancel()
		<-stopped
	}
}

// Between lease operations a leader holds no connection: a test can take the only connection of
// the elector's pool for longer than two renewals while it leads.
func TestElector_HoldsNoConnectionWhileLeading(t *testing.T) {
	onePool := singleConnPool(t)
	defer onePool.Close()

	var starts, stops atomic.Int32
	const obj int32 = 95
	elector := pgleader.New(onePool, obj, "test", slog.New(slog.DiscardHandler),
		pgleader.WithRetry(150*time.Millisecond),
		pgleader.WithRenewInterval(150*time.Millisecond),
		pgleader.WithLeaseTTL(time.Second),
		pgleader.WithWindDownBudget(300*time.Millisecond),
	)
	stop := runUntilStopped(elector, func(c context.Context) {
		starts.Add(1)
		<-c.Done()
		stops.Add(1)
	})
	defer stop()
	require.Eventually(t, func() bool { return starts.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "a leader should become active")

	// Well inside the 700 ms a leader has before it gives up, so only a free connection gets here.
	acquireCtx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	conn, err := onePool.Acquire(acquireCtx)
	require.NoError(t, err, "the leader must not hold the pool's only connection")
	time.Sleep(400 * time.Millisecond)
	conn.Release()

	require.Never(t, func() bool { return stops.Load() != 0 },
		3*time.Second, 100*time.Millisecond, "two missed renewals inside the budget must not cost the leadership")
}

// Advisory locks no longer take part in the election: one held elsewhere does not stop a leader.
func TestElector_ForeignAdvisoryLockDoesNotPreventLeading(t *testing.T) {
	ctx := t.Context()

	const obj int32 = 94
	foreign, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer foreign.Release()
	_, err = foreign.Exec(ctx, `SELECT pg_advisory_lock($1, $2)`, pgleader.LockClass, obj)
	require.NoError(t, err)
	defer func() {
		_, _ = foreign.Exec(context.Background(), `SELECT pg_advisory_unlock($1, $2)`, pgleader.LockClass, obj)
	}()

	var running atomic.Int32
	go fastElector(obj).Run(ctx, func(c context.Context) {
		running.Add(1)
		<-c.Done()
	})

	require.Eventually(t, func() bool { return running.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "a leader should become active despite the advisory lock")
}

// A renewal that cannot finish before the lease expires must give up and stop fn, or the leader
// would run on past expiry while a standby takes over.
func TestElector_StalledRenewalSurrendersAtExpiry(t *testing.T) {
	ctx := t.Context()

	var starts, stops atomic.Int32
	const obj int32 = 97
	var surrenders surrenderLog
	go fastElector(obj, surrenders.hook()).Run(ctx, func(c context.Context) {
		starts.Add(1)
		<-c.Done()
		stops.Add(1)
	})
	require.Eventually(t, func() bool { return starts.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "a leader should become active")

	rowLock, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = rowLock.Rollback(context.Background()) }()
	_, err = rowLock.Exec(ctx, `SELECT 1 FROM platform.leader_leases WHERE obj_id = $1 FOR UPDATE`, obj)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return stops.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "a renewal stuck past the lease expiry must surrender")
	require.Equal(t, []string{pgleader.SurrenderRenewalFailed}, surrenders.list())
}

// A leader that cannot renew gives up the wind-down budget before its lease expires, so its fn has
// returned before a standby can claim - here the leader's pool is exhausted, the standby's is not.
func TestElector_StalledRenewalNeverOverlapsWindDown(t *testing.T) {
	onePool := singleConnPool(t)
	defer onePool.Close()

	var running, maxConcurrent, starts int32
	fn := func(c context.Context) {
		atomic.AddInt32(&starts, 1)
		n := atomic.AddInt32(&running, 1)
		for {
			m := atomic.LoadInt32(&maxConcurrent)
			if n <= m || atomic.CompareAndSwapInt32(&maxConcurrent, m, n) {
				break
			}
		}
		<-c.Done()
		time.Sleep(100 * time.Millisecond)
		atomic.AddInt32(&running, -1)
	}

	const obj int32 = 98
	stalled := pgleader.New(onePool, obj, "test", slog.New(slog.DiscardHandler),
		pgleader.WithRetry(150*time.Millisecond),
		pgleader.WithRenewInterval(150*time.Millisecond),
		pgleader.WithLeaseTTL(time.Second),
		pgleader.WithWindDownBudget(300*time.Millisecond),
	)
	stop := runUntilStopped(stalled, fn)
	defer stop()
	require.Eventually(t, func() bool { return atomic.LoadInt32(&running) == 1 },
		3*time.Second, 50*time.Millisecond, "a leader should become active")
	go fastElector(obj).Run(t.Context(), fn)

	exhaust, err := onePool.Acquire(t.Context())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return atomic.LoadInt32(&starts) >= 2 },
		5*time.Second, 50*time.Millisecond, "the standby should take over once the lease expires")
	exhaust.Release()

	require.Equal(t, int32(1), atomic.LoadInt32(&maxConcurrent), "fn must never run on two nodes at once")
}

// A renewal that hits a reset connection retries on a fresh one instead of restarting the job: the
// lease still has most of its TTL left.
func TestElector_RenewalRetriesAfterConnectionReset(t *testing.T) {
	leaderPool, err := pgleader.NewPool(t.Context(), pool.Config())
	require.NoError(t, err)
	defer leaderPool.Close()

	var starts, stops atomic.Int32
	const obj int32 = 99
	elector := pgleader.New(leaderPool, obj, "test", slog.New(slog.DiscardHandler),
		pgleader.WithRetry(150*time.Millisecond),
		pgleader.WithRenewInterval(150*time.Millisecond),
		pgleader.WithLeaseTTL(time.Second),
		pgleader.WithWindDownBudget(300*time.Millisecond),
	)
	stop := runUntilStopped(elector, func(c context.Context) {
		starts.Add(1)
		<-c.Done()
		stops.Add(1)
	})
	defer stop()
	require.Eventually(t, func() bool { return starts.Load() == 1 },
		3*time.Second, 50*time.Millisecond, "a leader should become active")

	require.Eventually(t, func() bool {
		var terminated int
		err := pool.QueryRow(t.Context(), `
			SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity
			WHERE application_name = 'edumeal-api-leader' AND state = 'idle'`).Scan(&terminated)
		return err == nil && terminated > 0
	}, 3*time.Second, 20*time.Millisecond, "the leader pool's connection should be reset")

	require.Never(t, func() bool { return stops.Load() != 0 },
		3*time.Second, 100*time.Millisecond, "a reset connection must not cost the leadership")
}
