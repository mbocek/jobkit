package jobs_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/memstore"
)

// A process that runs one cleanup job: a catalog entry, a store, the scheduler, and one Register.
// With pgstore as the Store and a pgleader provider as Leaders the same code runs a fleet.
func Example() {
	const cleanup jobs.Key = "cleanup"
	catalog := []jobs.Definition{
		{Key: cleanup, Kind: jobs.KindRun, Schedule: jobs.Interval{Every: time.Hour}, MaxSilence: 3 * time.Hour},
	}
	store := memstore.New()
	scheduler := jobs.New(jobs.Config{Catalog: catalog, Store: store, Host: "host-1", Log: slog.New(slog.DiscardHandler)})

	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan struct{})
	scheduler.Register(jobs.Job{Key: cleanup, Runner: jobs.Periodic{RunAtStart: true, Do: func(_ context.Context, cycle jobs.Cycle) error {
		cycle.Count(3)
		close(ran)
		return nil
	}}})

	var wg sync.WaitGroup
	wg.Go(func() { scheduler.Run(ctx) })
	<-ran
	cancel()
	wg.Wait()

	overview, _ := store.Snapshot(context.Background(), 10)
	run := overview.Runs[cleanup][0]
	fmt.Println(run.Status, *run.Items)
	// Output: ok 3
}
