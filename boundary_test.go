package jobkit_test

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The core must not reach into a storage driver or a logging library, so an application picks its own.
func TestPackageDependsOnNothingApplicationSpecific(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "github.com/mbocek/jobkit").CombinedOutput()
	require.NoError(t, err, string(out))

	forbidden := []string{
		"github.com/mbocek/jobkit/",
		"github.com/google/uuid",
		"github.com/jackc/pgx",
		"github.com/rs/zerolog",
	}
	for dep := range strings.FieldsSeq(string(out)) {
		for _, prefix := range forbidden {
			require.Falsef(t, strings.HasPrefix(dep, prefix), "jobkit imports %s", dep)
		}
	}
}
