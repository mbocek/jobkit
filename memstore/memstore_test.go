package memstore_test

import (
	"testing"

	"github.com/edumeal/edumeal-api/pkg/jobs"
	"github.com/edumeal/edumeal-api/pkg/jobs/memstore"
	"github.com/edumeal/edumeal-api/pkg/jobs/storetest"
)

var _ jobs.Store = (*memstore.Store)(nil)

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(*testing.T) jobs.Store { return memstore.New() })
}
