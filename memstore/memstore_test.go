package memstore_test

import (
	"testing"

	"github.com/mbocek/jobkit"
	"github.com/mbocek/jobkit/memstore"
	"github.com/mbocek/jobkit/storetest"
)

var _ jobkit.Store = (*memstore.Store)(nil)

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(*testing.T) jobkit.Store { return memstore.New() })
}
