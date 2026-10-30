package memstore_test

import (
	"testing"

	"edumeal-api/pkg/jobs"
	"edumeal-api/pkg/jobs/memstore"
	"edumeal-api/pkg/jobs/storetest"
)

var _ jobs.Store = (*memstore.Store)(nil)

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(_ *testing.T, defs []jobs.Definition) jobs.Store {
		return memstore.New(defs)
	})
}
