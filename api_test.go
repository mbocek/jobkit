package jobs_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Kept to what an application wires and what a Store or LeaderProvider implementation needs; a
// symbol added here is a decision, not a side effect.
var publicAPI = []string{
	"const HealthFailing",
	"const HealthNever",
	"const HealthNotStarted",
	"const HealthOK",
	"const HealthPaused",
	"const HealthStale",
	"const KindPoller",
	"const KindRun",
	"const RunFailed",
	"const RunInterrupted",
	"const RunOK",
	"func New",
	"method Cycle.Count",
	"method Daily.Edit",
	"method Daily.Next",
	"method Daily.String",
	"method Handle.Beat",
	"method Handle.Changed",
	"method Handle.Key",
	"method Handle.LastRun",
	"method Handle.Log",
	"method Handle.Paused",
	"method Handle.Record",
	"method Handle.Schedule",
	"method Interval.Edit",
	"method Interval.String",
	"method Monthly.Edit",
	"method Monthly.Next",
	"method Monthly.String",
	"method PerTenant.String",
	"method Periodic.Run",
	"method Periodic.ValidateSchedule",
	"method Polled.FixedSilence",
	"method Polled.Run",
	"method Polled.ValidateSchedule",
	"method RunnerFunc.Run",
	"method Scheduler.Overview",
	"method Scheduler.Pause",
	"method Scheduler.Paused",
	"method Scheduler.Register",
	"method Scheduler.ResetSchedule",
	"method Scheduler.Resume",
	"method Scheduler.Run",
	"method Scheduler.SetSchedule",
	"method WorkingDays.Edit",
	"method WorkingDays.String",
	"type Beat",
	"type Calendar",
	"type Config",
	"type Cycle",
	"type Daily",
	"type Definition",
	"type Editable",
	"type FixedSilence",
	"type Handle",
	"type Health",
	"type Interval",
	"type Job",
	"type JobView",
	"type Key",
	"type Kind",
	"type LeaderProvider",
	"type Lease",
	"type Monthly",
	"type Overview",
	"type Pause",
	"type PerTenant",
	"type Periodic",
	"type Polled",
	"type Run",
	"type RunStatus",
	"type Runner",
	"type RunnerFunc",
	"type Schedule",
	"type ScheduleChange",
	"type ScheduleValidator",
	"type Scheduler",
	"type Settings",
	"type Status",
	"type Store",
	"type WorkingDays",
	"var ErrNothingDue",
	"var ErrReasonInvalid",
	"var ErrReasonRequired",
	"var ErrReasonTooLong",
	"var ErrScheduleInvalid",
	"var ErrScheduleNotEditable",
	"var ErrUnknownJob",
}

func TestPublicAPIIsExactlyTheAgreedSurface(t *testing.T) {
	require.Equal(t, publicAPI, exportedAPI(t))
}

func exportedAPI(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	var api []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			api = append(api, exportedNames(decl)...)
		}
	}
	slices.Sort(api)
	return api
}

func exportedNames(decl ast.Decl) []string {
	var names []string
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if !d.Name.IsExported() {
			return nil
		}
		if d.Recv == nil {
			return []string{"func " + d.Name.Name}
		}
		receiver := receiverType(d.Recv.List[0].Type)
		if ast.IsExported(receiver) {
			names = append(names, "method "+receiver+"."+d.Name.Name)
		}
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.TypeSpec:
				if s.Name.IsExported() {
					names = append(names, "type "+s.Name.Name)
				}
			case *ast.ValueSpec:
				for _, n := range s.Names {
					if n.IsExported() {
						names = append(names, d.Tok.String()+" "+n.Name)
					}
				}
			}
		}
	}
	return names
}

func receiverType(expr ast.Expr) string {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if ident, ok := expr.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}
