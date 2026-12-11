package jobkit_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mbocek/jobkit"
)

const (
	testInterval jobkit.Key = "test_interval"
	testDaily    jobkit.Key = "test_daily"
)

func testDefinitions() []jobkit.Definition {
	return []jobkit.Definition{
		{Key: testDaily, Kind: jobkit.KindRun, Schedule: jobkit.Daily{Hour: 4, Zone: berlinZone}, MaxSilence: 26 * time.Hour, Editable: true},
		{Key: testInterval, Kind: jobkit.KindPoller, Schedule: jobkit.Interval{Every: time.Minute, Min: 10 * time.Second, Max: time.Hour}, MaxSilence: 5 * time.Minute, Editable: true},
	}
}

func TestRegistry_KnowsOnlyTheDefinitionsItWasGiven(t *testing.T) {
	reg := jobkit.NewRegistry(testDefinitions())

	def, ok := reg.DefinitionOf(testDaily)
	require.True(t, ok)
	require.Equal(t, jobkit.Daily{Hour: 4, Zone: berlinZone}, def.Schedule)
	_, ok = reg.DefinitionOf(jobkit.Key("notification_scheduler"))
	require.False(t, ok, "no built-in catalog")
}

func TestRegistry_ListsInTheOrderGivenWithStartedFlags(t *testing.T) {
	reg := jobkit.NewRegistry(testDefinitions())
	reg.MarkStartedWith(testInterval, jobkit.Interval{Every: 2 * time.Minute}, 8*time.Minute)

	listed := reg.Jobs()
	require.Len(t, listed, 2)
	require.Equal(t, testDaily, listed[0].Definition.Key)
	require.False(t, listed[0].Started)
	require.True(t, listed[1].Started)
	require.Equal(t, jobkit.Interval{Every: 2 * time.Minute}, listed[1].Definition.Schedule)
}

func TestValidateSchedule_KeepsTheZoneOfTheJobsOwnDefault(t *testing.T) {
	def, _ := jobkit.NewRegistry(testDefinitions()).DefinitionOf(testDaily)

	got, err := jobkit.ValidateSchedule(def, jobkit.ScheduleChange{Hour: 5, Minute: 15})

	require.NoError(t, err)
	require.Equal(t, jobkit.Daily{Hour: 5, Minute: 15, Zone: berlinZone}, got)
}

func TestSingleLeader_RunsTheJobInPlace(t *testing.T) {
	var provider jobkit.LeaderProvider = jobkit.SingleLeader{}
	ran := false
	provider.Run(t.Context(), testInterval, func(leaderCtx context.Context) {
		require.NoError(t, leaderCtx.Err())
		ran = true
	})

	require.True(t, ran, "Run returns once the job returns")
}

func testDefinition(key jobkit.Key) jobkit.Definition {
	for _, def := range testDefinitions() {
		if def.Key == key {
			return def
		}
	}
	panic("no test definition for " + string(key))
}
