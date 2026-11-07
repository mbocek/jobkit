package jobs_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/edumeal/edumeal-api/pkg/jobs"
)

var healthNow = time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)

func ago(d time.Duration) *time.Time {
	t := healthNow.Add(-d)
	return &t
}

func pollerDef() jobs.Definition {
	return jobs.Definition{Key: jobs.Key("test_poller"), Kind: jobs.KindPoller, MaxSilence: 5 * time.Minute}
}

func runDef() jobs.Definition {
	return jobs.Definition{Key: jobs.Key("test_run"), Kind: jobs.KindRun, MaxSilence: 26 * time.Hour}
}

func TestHealthOf_NotStartedWinsOverEverything(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Hour * 100), LastErrorAt: ago(time.Minute), LastError: "boom"}
	require.Equal(t, jobs.HealthNotStarted, jobs.HealthOf(pollerDef(), false, status, nil, healthNow))
}

func TestHealthOf_NeverWithoutStatusRow(t *testing.T) {
	require.Equal(t, jobs.HealthNever, jobs.HealthOf(pollerDef(), true, nil, nil, healthNow))
}

func TestHealthOf_StaleWhenSilentLongerThanMaxSilence(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(6 * time.Minute), LastOKAt: ago(6 * time.Minute)}
	require.Equal(t, jobs.HealthStale, jobs.HealthOf(pollerDef(), true, status, nil, healthNow))
}

func TestHealthOf_StaleWinsOverFailing(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(6 * time.Minute), LastErrorAt: ago(6 * time.Minute), LastError: "boom"}
	require.Equal(t, jobs.HealthStale, jobs.HealthOf(pollerDef(), true, status, nil, healthNow))
}

func TestHealthOf_PollerFailingWhenLastErrorIsNewerThanLastOK(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Minute), LastOKAt: ago(3 * time.Minute), LastErrorAt: ago(time.Minute), LastError: "boom"}
	require.Equal(t, jobs.HealthFailing, jobs.HealthOf(pollerDef(), true, status, nil, healthNow))
}

func TestHealthOf_PollerFailingWhenItNeverSucceeded(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Minute), LastErrorAt: ago(time.Minute), LastError: "boom"}
	require.Equal(t, jobs.HealthFailing, jobs.HealthOf(pollerDef(), true, status, nil, healthNow))
}

func TestHealthOf_PollerRecoveredWhenOKIsNewerThanError(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Minute), LastOKAt: ago(time.Minute), LastErrorAt: ago(3 * time.Minute), LastError: "boom"}
	require.Equal(t, jobs.HealthOK, jobs.HealthOf(pollerDef(), true, status, nil, healthNow))
}

func TestHealthOf_RunJobFailingFollowsItsLastRun(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Hour), LastOKAt: ago(time.Hour)}
	failed := &jobs.Run{Status: jobs.RunFailed, StartedAt: *ago(2 * time.Hour), FinishedAt: *ago(2 * time.Hour)}
	require.Equal(t, jobs.HealthFailing, jobs.HealthOf(runDef(), true, status, failed, healthNow))
}

func TestHealthOf_InterruptedRunIsNotAFailure(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Hour), LastOKAt: ago(time.Hour)}
	interrupted := &jobs.Run{Status: jobs.RunInterrupted, StartedAt: *ago(2 * time.Hour), FinishedAt: *ago(2 * time.Hour)}
	require.Equal(t, jobs.HealthOK, jobs.HealthOf(runDef(), true, status, interrupted, healthNow))
}

func TestHealthOf_RunJobWithoutRunsIsOKWhileAlive(t *testing.T) {
	status := &jobs.Status{LastBeatAt: *ago(time.Hour), LastOKAt: ago(time.Hour)}
	require.Equal(t, jobs.HealthOK, jobs.HealthOf(runDef(), true, status, nil, healthNow))
}
