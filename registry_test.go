package jobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
)

const (
	testInterval jobs.Key = "test_interval"
	testDaily    jobs.Key = "test_daily"
)

func testDefinitions() []jobs.Definition {
	return []jobs.Definition{
		{Key: testDaily, Kind: jobs.KindRun, Schedule: jobs.Daily{Hour: 4, Zone: berlinZone}, MaxSilence: 26 * time.Hour, Editable: true},
		{Key: testInterval, Kind: jobs.KindPoller, Schedule: jobs.Interval{Every: time.Minute, Min: 10 * time.Second, Max: time.Hour}, MaxSilence: 5 * time.Minute, Editable: true},
	}
}

func TestRegistry_KnowsOnlyTheDefinitionsItWasGiven(t *testing.T) {
	reg := jobs.NewRegistry(testDefinitions())

	def, ok := reg.DefinitionOf(testDaily)
	require.True(t, ok)
	require.Equal(t, jobs.Daily{Hour: 4, Zone: berlinZone}, def.Schedule)
	_, ok = reg.DefinitionOf(jobs.Key("notification_scheduler"))
	require.False(t, ok, "no built-in catalog")
}

func TestRegistry_ListsInTheOrderGivenWithStartedFlags(t *testing.T) {
	reg := jobs.NewRegistry(testDefinitions())
	reg.MarkStartedWith(testInterval, jobs.Interval{Every: 2 * time.Minute}, 8*time.Minute)

	listed := reg.Jobs()
	require.Len(t, listed, 2)
	require.Equal(t, testDaily, listed[0].Definition.Key)
	require.False(t, listed[0].Started)
	require.True(t, listed[1].Started)
	require.Equal(t, jobs.Interval{Every: 2 * time.Minute}, listed[1].Definition.Schedule)
}

func TestValidateSchedule_KeepsTheZoneOfTheJobsOwnDefault(t *testing.T) {
	def, _ := jobs.NewRegistry(testDefinitions()).DefinitionOf(testDaily)

	got, err := jobs.ValidateSchedule(def, jobs.ScheduleChange{Hour: 5, Minute: 15})

	require.NoError(t, err)
	require.Equal(t, jobs.Daily{Hour: 5, Minute: 15, Zone: berlinZone}, got)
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

func testDefinition(key jobs.Key) jobs.Definition {
	for _, def := range testDefinitions() {
		if def.Key == key {
			return def
		}
	}
	panic("no test definition for " + string(key))
}
