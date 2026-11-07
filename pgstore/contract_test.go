package pgstore_test

import (
	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/pgstore"
)

var _ jobs.Store = (*pgstore.Store)(nil)
