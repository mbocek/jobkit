package pgleader_test

import (
	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/pgleader"
)

var _ jobkit.LeaderProvider = (*pgleader.Provider)(nil)
