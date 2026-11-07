package jobs_test

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The core must not reach back into an application, a storage driver or a logging library, or it could not be used outside this repo.
func TestPackageDependsOnNothingApplicationSpecific(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "github.com/edumeal/edumeal-api/pkg/jobs").CombinedOutput()
	require.NoError(t, err, string(out))

	forbidden := []string{
		"edumeal-api/internal",
		"github.com/edumeal/edumeal-api/pkg/jobs/",
		"github.com/google/uuid",
		"github.com/jackc/pgx",
		"github.com/rs/zerolog",
	}
	for dep := range strings.FieldsSeq(string(out)) {
		for _, prefix := range forbidden {
			require.Falsef(t, strings.HasPrefix(dep, prefix), "jobs imports %s", dep)
		}
	}
}
