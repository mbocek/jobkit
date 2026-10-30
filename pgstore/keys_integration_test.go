//go:build integration

package pgstore_test

import "edumeal-api/pkg/jobs"

const pragueZone = "Europe/Prague"

const (
	keyNotificationScheduler jobs.Key = "notification_scheduler"
	keyEmailAuditCleanup     jobs.Key = "email_audit_cleanup"
	keyGeocoder              jobs.Key = "geocoder"
	keyNotificationWorker    jobs.Key = "notification_worker"
)
