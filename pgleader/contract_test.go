package pgleader_test

import (
	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/pgleader"
)

var _ jobs.LeaderProvider = (*pgleader.Provider)(nil)
