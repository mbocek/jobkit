package pgstore_test

import (
	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/pgstore"
)

var _ jobkit.Store = (*pgstore.Store)(nil)
