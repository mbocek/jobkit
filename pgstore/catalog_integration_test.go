//go:build integration

package pgstore_test

import (
	"time"

	"edumeal-api/pkg/jobs"
)

const pragueZone = "Europe/Prague"

const (
	keyNotificationScheduler   jobs.Key = "notification_scheduler"
	keyConsumptionBasketWorker jobs.Key = "consumption_basket_worker"
	keyWhatsNewDigest          jobs.Key = "whats_new_digest"
	keyEmailAuditCleanup       jobs.Key = "email_audit_cleanup"
	keyClientUsageCleanup      jobs.Key = "client_usage_cleanup"
	keyClosureSweeper          jobs.Key = "closure_sweeper"
	keyBankSyncPoller          jobs.Key = "bank_sync_poller"
	keyGeocoder                jobs.Key = "geocoder"
	keyNotificationWorker      jobs.Key = "notification_worker"
	keyIdempotencyCleanup      jobs.Key = "idempotency_cleanup"
)

var testCatalog = []jobs.Definition{
	{Key: keyNotificationScheduler, Kind: jobs.KindRun, LeaderElected: true, Schedule: jobs.Monthly(2, 1, 0, pragueZone), MaxSilence: 26 * time.Hour, Editable: true},
	{Key: keyConsumptionBasketWorker, Kind: jobs.KindRun, LeaderElected: true, Schedule: jobs.Daily(3, 0, pragueZone), MaxSilence: 26 * time.Hour, Editable: true},
	{Key: keyWhatsNewDigest, Kind: jobs.KindRun, LeaderElected: true, Schedule: jobs.Daily(6, 0, pragueZone), MaxSilence: 26 * time.Hour, Editable: true},
	{Key: keyEmailAuditCleanup, Kind: jobs.KindRun, LeaderElected: true, Schedule: jobs.Every(24 * time.Hour), MaxSilence: 26 * time.Hour, Editable: true, MinEvery: time.Hour, MaxEvery: 7 * 24 * time.Hour},
	{Key: keyClientUsageCleanup, Kind: jobs.KindRun, LeaderElected: true, Schedule: jobs.Every(24 * time.Hour), MaxSilence: 26 * time.Hour, Editable: true, MinEvery: time.Hour, MaxEvery: 7 * 24 * time.Hour},
	{Key: keyClosureSweeper, Kind: jobs.KindPoller, LeaderElected: true, Schedule: jobs.Every(2 * time.Second), MaxSilence: 15 * time.Minute, Editable: true, MinEvery: time.Second, MaxEvery: time.Minute},
	{Key: keyBankSyncPoller, Kind: jobs.KindPoller, LeaderElected: true, Schedule: jobs.Every(10 * time.Minute), MaxSilence: 32 * time.Minute, Editable: true, MinEvery: 30 * time.Second, MaxEvery: time.Hour},
	{Key: keyGeocoder, Kind: jobs.KindPoller, LeaderElected: true, Schedule: jobs.Every(10 * time.Second), MaxSilence: 5 * time.Minute, Editable: true, MinEvery: 5 * time.Second, MaxEvery: 10 * time.Minute},
	{Key: keyNotificationWorker, Kind: jobs.KindPoller, Schedule: jobs.Every(time.Second), MaxSilence: 5 * time.Minute},
	{Key: keyIdempotencyCleanup, Kind: jobs.KindPoller, Schedule: jobs.Every(time.Hour), MaxSilence: 3 * time.Hour, Editable: true, MinEvery: 10 * time.Minute, MaxEvery: 24 * time.Hour},
}
