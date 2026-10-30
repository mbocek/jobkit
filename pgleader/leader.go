// Package pgleader elects a single runner for background jobs that must run on exactly one node. The
// leader holds a lease in platform.leader_leases and renews it through a dedicated leader pool, so
// it keeps no connection between renewals: edumeal-docs/docs/300-code-notes-api.md#leader-election
package pgleader

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// LockClass namespaces background-job advisory locks (the photo variant worker's per-batch lock) -
// the first of the two advisory-lock keys. The value is arbitrary: what guarantees no collision
// with golang-migrate is the two-KEY form, not the number.
const LockClass int32 = 4242

const (
	defaultRetry          = 15 * time.Second
	defaultRenewInterval  = 10 * time.Second
	defaultLeaseTTL       = 40 * time.Second
	defaultWindDownBudget = 15 * time.Second
	releaseTimeout        = 5 * time.Second
	// unresponsiveConnGrace must stay well under the wind-down budget, the margin surrenderPoint
	// leaves before the lease expires.
	unresponsiveConnGrace = 100 * time.Millisecond
	// leaderPoolMaxConns serves every elector of a replica: each lease operation takes milliseconds
	// once a renewInterval, so two connections never queue.
	leaderPoolMaxConns      = 2
	renewRetriesPerInterval = 5
)

// NewPool opens the dedicated pool electors claim and renew leases through, sized for that alone,
// so a saturated application pool cannot cost a replica its leaderships.
func NewPool(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	leaderCfg := cfg.Copy()
	leaderCfg.MaxConns = leaderPoolMaxConns
	leaderCfg.MinConns = 0
	leaderCfg.ConnConfig.RuntimeParams["application_name"] = "edumeal-api-leader"
	return pgxpool.NewWithConfig(ctx, leaderCfg)
}

// Reasons a leader gives up leadership, reported to WithSurrenderHook. A clean stop is not one.
// SurrenderPointMissed means the renewal tick came after the surrender point (a paused process),
// so fn may already have run alongside a standby.
const (
	SurrenderRenewalFailed = "renewal_failed"
	SurrenderTakenOver     = "taken_over"
	SurrenderPointMissed   = "surrender_point_missed"
)

// Elector runs a function on exactly one node at a time via a lease in platform.leader_leases.
type Elector struct {
	pool           *pgxpool.Pool
	objID          int32
	name           string
	holder         uuid.UUID
	retry          time.Duration
	renewInterval  time.Duration
	leaseTTL       time.Duration
	windDownBudget time.Duration
	onState        func(isLeader bool)
	onSurrender    func(reason string)
	log            *slog.Logger
	// standbyLogged dedupes the "this instance is on standby" line so it's
	// emitted once per leadership transition, not on every retry tick. Safe as a
	// plain field - leadAndRun is only ever called sequentially from Run.
	standbyLogged bool
}

// Option configures an Elector.
type Option func(*Elector)

// WithRetry sets how often a standby node re-attempts to acquire leadership.
// It also bounds failover latency after a leader dies.
func WithRetry(d time.Duration) Option { return func(e *Elector) { e.retry = d } }

// WithRenewInterval sets how often the leader extends its lease.
func WithRenewInterval(d time.Duration) Option { return func(e *Elector) { e.renewInterval = d } }

// WithLeaseTTL sets how long a lease outlives its last renewal - the failover latency after a
// leader dies without releasing it.
func WithLeaseTTL(d time.Duration) Option { return func(e *Elector) { e.leaseTTL = d } }

// WithWindDownBudget sets how long before its lease expires a leader that cannot renew gives up,
// which is how long fn has to return before a standby may claim the lease. It must cover the
// slowest job's wind-down after cancellation, plus unresponsiveConnGrace.
func WithWindDownBudget(d time.Duration) Option { return func(e *Elector) { e.windDownBudget = d } }

// WithStateHook registers a callback invoked when this node acquires (true) or
// releases (false) leadership. Used to drive an observability gauge so "no node
// is the leader" is alertable. The hook must not block.
func WithStateHook(fn func(isLeader bool)) Option { return func(e *Elector) { e.onState = fn } }

// WithSurrenderHook registers a callback invoked with one of the Surrender* reasons each time this node gives leadership up while still running. The hook must not block.
func WithSurrenderHook(fn func(reason string)) Option { return func(e *Elector) { e.onSurrender = fn } }

// New creates an Elector electing leadership for the given object id over pool, which should be
// the one NewPool opens. name is a human-readable job label attached to every log line as the
// "job" field and stored on the lease row.
func New(pool *pgxpool.Pool, objID int32, name string, log *slog.Logger, opts ...Option) *Elector {
	// The holder is per elector, not per process: two electors of one object in one process would
	// otherwise renew each other's lease and both lead.
	holder := uuid.New()
	e := &Elector{
		pool:           pool,
		objID:          objID,
		name:           name,
		holder:         holder,
		retry:          defaultRetry,
		renewInterval:  defaultRenewInterval,
		leaseTTL:       defaultLeaseTTL,
		windDownBudget: defaultWindDownBudget,
		log:            log.With("component", "leader", "job", name, "lock_obj", int(objID), "holder", holder.String()),
	}
	for _, o := range opts {
		o(e)
	}
	if e.renewInterval <= 0 || e.windDownBudget <= 0 || e.leaseTTL <= e.renewInterval+e.windDownBudget {
		e.log.Warn("lease TTL must exceed the renew interval plus the wind-down budget - using the defaults",
			"renew_interval", e.renewInterval, "lease_ttl", e.leaseTTL, "wind_down_budget", e.windDownBudget)
		e.renewInterval, e.leaseTTL, e.windDownBudget = defaultRenewInterval, defaultLeaseTTL, defaultWindDownBudget
	}
	return e
}

// Run blocks until ctx is cancelled, running fn(leaderCtx) while this node holds leadership. fn
// MUST return promptly when leaderCtx is cancelled. When not the leader, Run retries every retry
// interval, so a standby takes over within it.
func (e *Elector) Run(ctx context.Context, fn func(context.Context)) {
	for {
		if ctx.Err() != nil {
			return
		}
		e.leadAndRun(ctx, fn)
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.retry):
		}
	}
}

// leadAndRun claims the lease and, if it wins, runs fn until fn returns or the lease is lost. It
// returns immediately when another node holds the lease.
func (e *Elector) leadAndRun(ctx context.Context, fn func(context.Context)) {
	claimedAt := time.Now()
	claimDeadline := claimedAt.Add(e.renewInterval)
	claimCtx, cancelClaim := context.WithDeadline(ctx, claimDeadline.Add(unresponsiveConnGrace))
	claimed, err := e.claimLease(claimCtx, claimDeadline)
	cancelClaim()
	if err != nil {
		if ctx.Err() == nil {
			e.log.Warn("lease claim failed", "error", err)
		}
		return
	}
	if !claimed {
		e.logStandby()
		return
	}

	e.standbyLogged = false
	e.log.Info("acquired leadership - this instance is now the sole runner of this job")
	e.notifyState(true)
	defer e.notifyState(false)

	leaderCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	// Defers run LIFO: cancel leaderCtx, wait for the renewer, then delete the lease.
	defer e.releaseLease()
	defer func() { <-done }()
	defer cancel()

	go e.keepLease(leaderCtx, claimedAt, cancel, done)

	fn(leaderCtx)
}

// claimLease takes the lease when it is free or expired, or extends it when this elector already
// holds it. false means another holder's lease is still live. Expiry is computed by the database
// clock, so replica clocks never disagree about who holds it. The server aborts the statement at
// deadline, measured once a connection is in hand: a client-side cancel closes the socket without
// cancelling the backend, which would keep waiting on a row lock.
func (e *Elector) claimLease(ctx context.Context, deadline time.Time) (bool, error) {
	var claimed bool
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		timeout := time.Until(deadline)
		// Below a millisecond the timeout would round to 0, which Postgres reads as no limit at all.
		if timeout < time.Millisecond {
			return errors.New("no time left to claim the lease")
		}
		if _, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', $1, true)`,
			strconv.FormatInt(timeout.Milliseconds(), 10)); err != nil {
			return err
		}
		var holder uuid.UUID
		err := tx.QueryRow(ctx, `
			INSERT INTO platform.leader_leases (obj_id, job, holder, expires_at)
			VALUES ($1, $2, $3, now() + make_interval(secs => $4))
			ON CONFLICT (obj_id) DO UPDATE
			SET job = EXCLUDED.job, holder = EXCLUDED.holder, expires_at = EXCLUDED.expires_at
			WHERE platform.leader_leases.expires_at < now()
			   OR platform.leader_leases.holder = EXCLUDED.holder
			RETURNING holder`,
			e.objID, e.name, e.holder, e.leaseTTL.Seconds()).Scan(&holder)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		claimed = true
		return nil
	})
	return claimed, err
}

// keepLease renews the lease every renewInterval and surrenders leadership once a renewal is
// rejected or cannot succeed before the surrender point.
func (e *Elector) keepLease(ctx context.Context, lastRenewSent time.Time, surrender context.CancelFunc, done chan<- struct{}) {
	defer close(done)
	t := time.NewTicker(e.renewInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sent := time.Now()
			surrenderAt := e.surrenderPoint(lastRenewSent)
			if sent.After(surrenderAt) {
				e.log.Warn("renewal came after the surrender point - surrendering leadership",
					"overrun", sent.Sub(surrenderAt))
				e.notifySurrender(SurrenderPointMissed)
				surrender()
				return
			}
			if !e.renewLease(ctx, surrenderAt) {
				surrender()
				return
			}
			lastRenewSent = sent
		}
	}
}

// surrenderPoint is when a leader that has not renewed since lastRenewSent must give up: the
// wind-down budget before the lease expires, so fn can return before a standby can claim.
func (e *Elector) surrenderPoint(lastRenewSent time.Time) time.Time {
	return lastRenewSent.Add(e.leaseTTL - e.windDownBudget)
}

// renewLease extends the lease, retrying a failed attempt until surrenderAt: one reset connection
// should not restart a job whose lease still has most of its TTL left. The client deadline only
// backs up the server-side timeout for a pool with no free connection or one that stops answering.
func (e *Elector) renewLease(ctx context.Context, surrenderAt time.Time) bool {
	renewCtx, cancel := context.WithDeadline(ctx, surrenderAt.Add(unresponsiveConnGrace))
	defer cancel()

	retryPause := e.renewInterval / renewRetriesPerInterval
	for {
		held, err := e.claimLease(renewCtx, surrenderAt)
		if err == nil && !held {
			e.log.Warn("lease taken over by another holder - surrendering leadership")
			e.notifySurrender(SurrenderTakenOver)
			return false
		}
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if time.Until(surrenderAt) <= retryPause {
			e.log.Warn("lease renewal failed - surrendering leadership", "error", err)
			e.notifySurrender(SurrenderRenewalFailed)
			return false
		}
		e.log.Warn("lease renewal failed - retrying", "error", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(retryPause):
		}
	}
}

// releaseLease best-effort deletes this elector's lease so a standby takes over on its next retry
// instead of waiting for expiry. A fresh context keeps it working during shutdown.
func (e *Elector) releaseLease() {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	tag, err := e.pool.Exec(ctx, `DELETE FROM platform.leader_leases WHERE obj_id = $1 AND holder = $2`,
		e.objID, e.holder)
	if err != nil {
		e.log.Warn("released leadership, but the lease delete failed - it expires on its own", "error", err)
		return
	}
	if tag.RowsAffected() == 0 {
		e.log.Info("released leadership - the lease had already passed to another holder")
		return
	}
	e.log.Info("released leadership - this instance stopped running this job")
}

// logStandby logs the standby state once per transition, not on every retry tick, so this
// instance's logs show it is deliberately NOT running the job.
func (e *Elector) logStandby() {
	if e.standbyLogged {
		return
	}
	e.log.Info("on standby - another instance holds leadership; not running this job here")
	e.standbyLogged = true
}

func (e *Elector) notifySurrender(reason string) {
	if e.onSurrender != nil {
		e.onSurrender(reason)
	}
}

// notifyState reports leadership transitions to the optional state hook.
func (e *Elector) notifyState(isLeader bool) {
	if e.onState != nil {
		e.onState(isLeader)
	}
}
