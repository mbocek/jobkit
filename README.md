# jobs

Background jobs for a Go service that runs on several replicas: one loop per job, leader election
where a job must run once per fleet, an admin's pause and schedule override, and a record of every
heartbeat and run for an overview page.

The core (`jobs`) depends on nothing but the standard library and `github.com/google/uuid`.
Storage and leadership are interfaces with Postgres implementations beside it.

| Package | What it is |
|---------|------------|
| `jobs` | `Definition` (the catalog), `Registry`, `Recorder`, `Scheduler`, `Job`, the `Store`, `LeaderProvider` and `Clock` interfaces, `SingleLeader` |
| `jobs/pgstore` | `Store` on Postgres (`platform.job_*` tables) and `EnsureSchema` |
| `jobs/pgleader` | `LeaderProvider` on a lease in `platform.leader_leases` |
| `jobs/memstore` | `Store` in memory, for tests and a single process |
| `jobs/storetest` | The contract every `Store` must pass: `storetest.Run(t, newStore)` |

## Use

`example_test.go` is the smallest complete program and is compiled and run with the tests. In short:

```go
catalog := []jobs.Definition{
	{Key: "cleanup", Kind: jobs.KindRun, Schedule: jobs.Every(time.Hour), MaxSilence: 3 * time.Hour},
}
store := pgstore.New(pool, catalog)
recorder := jobs.NewRecorder(store, hostname, logger)
scheduler := jobs.NewScheduler(jobs.NewRegistry(catalog), recorder, leaders, logger)

scheduler.Register(jobs.Job{Key: "cleanup", RunAtStart: true, Run: cleanupOnce})
recorder.LoadSettingsAtStartup(ctx)
go recorder.RunSettingsRefresh(ctx)
scheduler.Start(ctx, wg.Go)
```

- A job runs on its interval, on a daily or monthly calendar time, or on a fixed `Poll` when it
  decides itself what is due (a working-days or per-tenant schedule).
- `Run` returns an `Outcome`. A `KindPoller` job records a heartbeat, a `KindRun` job a run (with
  `Items` when it counts something, as a heartbeat when `Skipped`).
- A definition with `LeaderElected` runs through the `LeaderProvider`: `pgleader.NewProvider` for a
  fleet, `jobs.SingleLeader{}` for one process. `OnStart` runs at the start of every leadership term.
- The logger is a `*slog.Logger`; every line carries `job` and a `component`.

## Schema

`pgstore.EnsureSchema(ctx, pool)` creates the `platform` schema and its five tables when they are
missing. An application that migrates its own database copies `pgstore/schema.sql` into a migration
instead, and should test that the two do not drift (edumeal does, in
`internal/jobcatalog/schema_integration_test.go`).
