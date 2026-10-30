package pgstore_test

import (
	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/pgstore"
)

var _ jobs.Store = (*pgstore.Store)(nil)
