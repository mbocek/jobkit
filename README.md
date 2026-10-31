# jobs

Background jobs for a Go service that runs on several replicas: one loop per job, leader election
where a job must run once per fleet, an admin's pause and schedule override, and a record of every
heartbeat and run for an overview page.

The core (`jobs`) depends on nothing but the standard library, and knows no database. It has two extension points, `Store` and `LeaderProvider`, each with a contract
test an implementation runs against; the Postgres implementations beside it pass both.

| Package | What it is |
|---------|------------|
| `jobs` | The catalog types, `Job`, `New` and the `Scheduler`, the `Runner`s `Periodic` and `Polled`, the `Handle` a runner of its own gets, the `Store`, `LeaderProvider` and `Calendar` interfaces |
| `jobs/pgstore` | `Store` on Postgres (`job_*` tables in a schema of your choice) and `EnsureSchema` |
| `jobs/pgleader` | `LeaderProvider` on a lease in `platform.leader_leases` |
| `jobs/cron` | `cron.Schedule`, a `Calendar` from a five-field cron expression |
| `jobs/memstore` | `Store` in memory, for tests and a single process |
| `jobs/storetest` | The contract every `Store` must pass: `storetest.Run(t, newStore)` |
| `jobs/leadertest` | The contract every `LeaderProvider` for a fleet must pass: `leadertest.Run(t, newProvider)` |

## Use

`example_test.go` is the smallest complete program and is compiled and run with the tests.

```go
catalog := []jobs.Definition{
	{Key: "cleanup", Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: 3 * time.Hour},
}
scheduler := jobs.New(jobs.Config{
	Catalog: catalog,
	Store:   pgstore.New(pool, "platform"),
	Leaders: pgleader.New(pgleader.Config{Pool: leaderPool, Schema: "platform", Log: logger}), // nil: this process leads every job
	Host:    hostname,
	Log:     logger,
})

scheduler.Register(jobs.Job{Key: "cleanup", Runner: jobs.Periodic{Do: cleanupOnce, RunAtStart: true}})
wg.Go(func() { scheduler.Run(ctx) })
```

`Run` loads the pauses and schedule overrides before any job runs, so a job paused before a
restart gets no cycle in after it, and keeps them refreshed every 30 s. It returns once `ctx` has
ended and every job has stopped, so the caller waits for it on shutdown.

`Register` panics on a key the catalog does not know, on fields that contradict the schedule and
after `Run` has started, and `New` on a catalog entry `Editable` on a schedule an admin cannot
change: that is a wiring bug, caught at startup.

## The catalog

A `Definition` is the job as the application knows it, whether or not this process runs it:

- `Kind` decides what a cycle leaves behind. A `KindPoller` job records a heartbeat, a `KindRun` job
  a run (with `Items` when it counts something), and a cycle that returned `ErrNothingDue` a
  heartbeat either way.
- `Schedule` is the default: `Interval{Every}`, `Daily{Hour, Minute, Zone}`, `Monthly{Day, Hour,
  Minute, Zone}` or any other `Calendar`, such as `cron.MustParse("30 4 * * 1-5", zone)`; a nil
  `Zone` is UTC. `WorkingDays{Hour, Minute, Zone}` and `PerTenant{}` describe a job that decides
  for itself what is due; it runs as `Polled`.
- `MaxSilence` is how long the job may go without a heartbeat or a run before it reads as stale.
- `LeaderElected` runs the job through the `LeaderProvider`, on one replica at a time.
- `Editable` lets an admin override the schedule, which must then implement `jobs.Editable`:
  `Interval`, `Daily`, `Monthly` and `WorkingDays` do, a cron schedule does not. An `Interval`'s
  `Min`, `Max` and `Step` bound its override (zero `Max` is unbounded, zero `Step` any whole
  second); a calendar override keeps the zone of the default.

When an admin lengthens the interval of a `Periodic` job, its budget grows in proportion: a job set
to beat ten times less often may also stay silent ten times longer. A `Polled` job keeps its budget,
because it beats on every poll whatever the interval.

## A job

The catalog alone defines a job; `Register` only hands it a runner. A default that comes from the
application's configuration (an interval, a send time) belongs in the catalog, which the
application then builds from that configuration, so a job not running on this process still shows
the schedule it would run on.

```go
jobs.Job{
	Key:    "report_send",
	Runner: jobs.Periodic{...}, // or the job's own loop, see below
}

jobs.Periodic{
	Do:         func(ctx context.Context, cycle jobs.Cycle) error { ... },
	RunAtStart: false, // an interval job: run at once in every leadership term
}

jobs.Polled{
	Every:      time.Minute, // a fixed loop period the admin's schedule does not move
	Do:         func(ctx context.Context, cycle jobs.Cycle) error { ... },
	RunAtStart: false,
}
```

A `Runner` is anything with `Run(ctx, jobs.Handle)`. The scheduler cycles two of them: `Periodic`
runs `Do` on the schedule (an interval, or each occurrence of a `Calendar`), `Polled` runs it every
`Every` and leaves to `Do` what is due. In both:

- `cycle.At` is the calendar occurrence a daily or monthly run is for, zero otherwise. Derive the
  day the run covers from it, not from the wall clock: a wake delayed past midnight still belongs
  to the day before.
- `cycle.Schedule` is the schedule in force, the admin's override included. A polled job decides
  from it what is due.
- `cycle.First` is the first cycle of a leadership term; state a job keeps between cycles resets
  there, so none of it survives a lost lease.
- `cycle.Count(n)` records how many items the run handled.
- `Do` returns the cycle's error. `jobs.ErrNothingDue`, wrapped or not, records a heartbeat instead
  of a run. A run that ends because `ctx` ended is recorded as interrupted, not failed.
- A `Daily` or `Monthly` job runs at most once per day (month), across restarts and leadership
  handovers too: the last run is read back from the store. That guard exists because an admin can
  move the time after today's run; any other calendar fires at each occurrence.

A job that keeps its own loop (its own back-off, several workers per replica) is its own `Runner`,
or a `jobs.RunnerFunc`. It gets a `Handle` bound to its key:

```go
func (w *Outbox) Run(ctx context.Context, job jobs.Handle) {
	for ctx.Err() == nil {
		job.Beat(ctx, err) // written at most once a minute, at once when err flips
		if job.Paused() { ... }
		every, _ := job.Schedule().(jobs.Interval) // the admin's override included
		...
	}
}

scheduler.Register(jobs.Job{Key: "outbox", Runner: outbox})
```

The `Handle` is everything a runner gets from the scheduler, and `Periodic` and `Polled` use
nothing else, so a runner of another package can do whatever they do:

| Method | What it is |
|--------|------------|
| `Key()` | the job's key |
| `Schedule()` | the schedule in force, the admin's override included |
| `Paused()` | whether an admin paused the job |
| `Changed()` | a channel closed by the next pause, resume or schedule change; ask again after it fires |
| `Beat(ctx, err)` | a heartbeat |
| `Record(ctx, started, items, err)` | what one cycle left behind, by the job's `Kind` and `ErrNothingDue` |
| `LastRun(ctx)` | the last finished run, on any replica |
| `Log()` | a logger carrying the job's key |

`Schedule`, `Paused` and `Changed` answer from memory, so they are cheap enough to ask every cycle.
The zero `Handle` records nothing, is never paused and has no schedule, which is what a unit test
of a runner passes.
Code outside a job that needs to know whether one is paused asks `scheduler.Paused(key)`.

## Admin

The overview and the switches an admin page needs are methods on the `Scheduler`:

| Method | Returns |
|--------|---------|
| `Overview(ctx, runsPerJob)` | `[]JobView`, every job of the catalog in its order |
| `Pause(ctx, key, reason, by)` | the reason as stored (trimmed); `ErrReasonRequired`, `ErrReasonTooLong`, `ErrReasonInvalid` |
| `Resume(ctx, key)` | whether the job was paused |
| `SetSchedule(ctx, key, change, by)` | the override in force, in the zone of the job's default; `ErrScheduleNotEditable`, `ErrScheduleInvalid` |
| `ResetSchedule(ctx, key)` | whether there was an override |

Each of them answers `ErrUnknownJob` for a key outside the catalog. A change applies on this
replica at once and reaches the others with their next refresh, within 30 s. `by` names who made
the change, as the application identifies its users; empty records nobody. `pgstore` keeps it in a
UUID column and refuses any other value.

`JobView.Health` is one of:

| Health | Meaning |
|--------|---------|
| `not_started` | This process did not register the job (a feature switched off, a missing config) |
| `paused` | Paused by an admin; silence is expected |
| `never` | Registered, but nothing recorded yet |
| `stale` | Silent for longer than `MaxSilence` (stretched by an interval override) |
| `failing` | A run job's last run failed; a poller's last error is newer than its last success |
| `ok` | Anything else |

## Extending

**A runner.** Implement `jobs.Runner` on top of the `Handle`. Two optional interfaces let it speak
at `Register`: `ScheduleValidator` refuses a schedule it cannot run (`Register` panics with the
error), and `FixedSilence` keeps the job's `MaxSilence` when an admin lengthens its interval,
for a runner that beats on its own clock, as `Polled` does.

**A calendar.** Implement `jobs.Calendar`: `String()` and `Next(t)`, the first occurrence strictly
after `t`, zero when there is none. `Periodic` fires it at each occurrence. Keep it comparable
(no slices or maps inside), since schedules are compared with `==`. `jobs/cron` is one. A schedule
an admin may change also implements `jobs.Editable`: `Edit(change)` returns the override of its own
type, or `ErrScheduleInvalid`.

**A store.** Implement `jobs.Store` and run the contract against it:

```go
func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) jobs.Store { return newEmptyStore() })
}
```

The core validates a pause reason and a schedule before it hands them over, hands a schedule over
without its zone (it reads the override in the zone of the job's default), and ignores a stored
schedule whose type is not the job's, so a store keeps what it is given and needs no catalog.
`WriteRun` stores the run, updates the job's status and drops its runs older than the retention in
one step. `memstore` is the shortest complete implementation.

**Leader election.** Implement `jobs.LeaderProvider`: `Run(ctx, key, fn)` calls `fn` with a
context that ends when this replica stops leading, and keeps contending until `ctx` ends. `fn`
must return soon after its context ends, because the next leader may start as soon as the lease
is free. Run the contract against it, with timings fast enough to hand over within
`leadertest.FailoverWithin`:

```go
func TestContract(t *testing.T) {
	leadertest.Run(t, func(t *testing.T) jobs.LeaderProvider { return newProviderOnSharedBackend() })
}
```

`pgleader` is that provider on Postgres. A lease row is keyed by the job's name, so renaming a
leader-elected job on a running fleet lets the old and the new release lead it at once.
`pgleader.New(Config)` takes its own small pool from `pgleader.NewPool`, so a saturated
application pool cannot cost a replica its leaderships.
`Config.Hooks` reports each job's leadership changes and the reason whenever a leader gives up
(`SurrenderRenewalFailed`, `SurrenderTakenOver`, `SurrenderPointMissed`), which is what a "no
leader" alert and a surrender counter hang on.

## Cron

`cron.Parse(expr, zone)` reads the standard five fields: minute, hour, day of month, month, day of
week. A field is `*`, a number, a range `a-b`, a list of those, and any of them stepped with `/n`;
`a/n` runs from `a` to the field's maximum. Day of week is 0-7, both 0 and 7 Sunday. Names (`MON`,
`JAN`) and the `@daily` shorthands are not accepted. When both day fields are restricted, a day
matching either one fires, as in Vixie cron; when one of them starts with `*`, both must match.
`Parse` refuses an expression that can never fire, such as `0 0 30 2 *`.

The fields are read on the wall clock of the zone. A time the clock skips when DST starts fires
once the clock has jumped, shifted by the gap (02:30 in Prague on the last Sunday of March fires at
03:30); a time the clock passes twice when DST ends fires once.

## Schema

The tables live in one schema, `platform` unless `pgstore.New`, `pgleader.Config.Schema` and
`EnsureSchema` name another; all three must name the same one.
`pgstore.EnsureSchema(ctx, pool, schema)` creates the schema and its five tables when they are
missing. An application that migrates its own database copies `pgstore/schema.sql` into a migration
instead, with `{schema}` replaced, and should test that the two do not drift (edumeal does, in
`internal/jobcatalog/schema_integration_test.go`).

The logger is a `*slog.Logger`; every line carries `job` and a `component`.
