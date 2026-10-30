package jobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"edumeal-api/pkg/jobs"
)

const (
	testInterval jobs.Key = "test_interval"
	testDaily    jobs.Key = "test_daily"
)

func testDefinitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: testDaily, Kind: jobs.KindRun, Schedule: jobs.Daily(4, 0, "Europe/Berlin"), MaxSilence: 26 * time.Hour, Editable: true},
		{Key: testInterval, Kind: jobs.KindPoller, Schedule: jobs.Every(time.Minute), MaxSilence: 5 * time.Minute,
			Editable: true, MinEvery: 10 * time.Second, MaxEvery: time.Hour},
	}
}

func TestRegistry_KnowsOnlyTheDefinitionsItWasGiven(t *testing.T) {
	reg := jobs.NewRegistry(testDefinitions())

	require.True(t, reg.Known(testInterval))
	require.False(t, reg.Known(jobs.Key("notification_scheduler")), "no built-in catalog")

	def, ok := reg.DefinitionOf(testDaily)
	require.True(t, ok)
	require.Equal(t, jobs.Daily(4, 0, "Europe/Berlin"), def.Schedule)
	_, ok = reg.DefinitionOf(jobs.Key("nope"))
	require.False(t, ok)
}

func TestRegistry_ListsInTheOrderGivenWithStartedFlags(t *testing.T) {
	reg := jobs.NewRegistry(testDefinitions())
	reg.MarkStartedWith(testInterval, jobs.Every(2*time.Minute), 8*time.Minute)

	listed := reg.Jobs()
	require.Len(t, listed, 2)
	require.Equal(t, testDaily, listed[0].Definition.Key)
	require.False(t, listed[0].Started)
	require.True(t, listed[1].Started)
	require.Equal(t, jobs.Every(2*time.Minute), listed[1].Definition.Schedule)
}

func TestRegistry_MarkingAnUnknownJobPanics(t *testing.T) {
	reg := jobs.NewRegistry(testDefinitions())
	require.Panics(t, func() { reg.MarkStarted(jobs.Key("nope")) })
}

func TestValidateSchedule_KeepsTheZoneOfTheJobsOwnDefault(t *testing.T) {
	def, _ := jobs.NewRegistry(testDefinitions()).DefinitionOf(testDaily)

	got, err := jobs.ValidateSchedule(def, jobs.Schedule{Hour: 5, Minute: 15, Zone: "UTC"})

	require.NoError(t, err)
	require.Equal(t, jobs.Daily(5, 15, "Europe/Berlin"), got)
}

func TestSingleLeader_RunsTheJobInPlace(t *testing.T) {
	var provider jobs.LeaderProvider = jobs.SingleLeader{}
	ran := false
	provider.Run(t.Context(), testInterval, func(leaderCtx context.Context) {
		require.NoError(t, leaderCtx.Err())
		ran = true
	})

	require.True(t, ran, "Run returns once the job returns")
}
