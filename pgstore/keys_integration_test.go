//go:build integration

package pgstore_test

import "github.com/mbocek/jobkit"

const (
	keyNotificationScheduler jobkit.Key = "notification_scheduler"
	keyEmailAuditCleanup     jobkit.Key = "email_audit_cleanup"
	keyGeocoder              jobkit.Key = "geocoder"
	keyNotificationWorker    jobkit.Key = "notification_worker"
)
