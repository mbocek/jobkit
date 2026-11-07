//go:build integration

package pgstore_test

import "github.com/edumeal/edumeal-api/pkg/jobs"

const (
	keyNotificationScheduler jobs.Key = "notification_scheduler"
	keyEmailAuditCleanup     jobs.Key = "email_audit_cleanup"
	keyGeocoder              jobs.Key = "geocoder"
	keyNotificationWorker    jobs.Key = "notification_worker"
)
