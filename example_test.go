package jobs_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/memstore"
)

// A process that runs one cleanup job: a catalog entry, a store, the scheduler, and one Register.
// With pgstore and pgleader in place of memstore and SingleLeader the same code runs a fleet.
func Example() {
	const cleanup jobs.Key = "cleanup"
	catalog := []jobs.Definition{
		{Key: cleanup, Kind: jobs.KindRun, Schedule: jobs.Every(time.Hour), MaxSilence: 3 * time.Hour},
	}
	log := slog.New(slog.DiscardHandler)
	store := memstore.New(catalog)
	recorder := jobs.NewRecorder(store, "host-1", log)
	scheduler := jobs.NewScheduler(jobs.NewRegistry(catalog), recorder, jobs.SingleLeader{}, log)

	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan struct{})
	scheduler.Register(jobs.Job{
		Key:        cleanup,
		RunAtStart: true,
		Run: func(context.Context, time.Time) jobs.Outcome {
			deleted := 3
			close(ran)
			return jobs.Outcome{Items: &deleted}
		},
	})

	var wg sync.WaitGroup
	scheduler.Start(ctx, wg.Go)
	<-ran
	cancel()
	wg.Wait()

	overview, _ := store.Overview(context.Background(), 10)
	run := overview.Runs[cleanup][0]
	fmt.Println(run.Status, *run.Items)
	// Output: ok 3
}
