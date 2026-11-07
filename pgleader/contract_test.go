package pgleader_test

import (
	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/pgleader"
)

var _ jobs.LeaderProvider = (*pgleader.Provider)(nil)
