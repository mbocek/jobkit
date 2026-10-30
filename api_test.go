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

// The scheduler owns the job loops, so waiting, run recording and the settings refresh are not
// part of the API; a symbol added here is a decision, not a side effect.
var publicAPI = []string{
	"const HealthFailing",
	"const HealthNever",
	"const HealthNotStarted",
	"const HealthOK",
	"const HealthPaused",
	"const HealthStale",
	"const KindPoller",
	"const KindRun",
	"const MaxPauseReasonLen",
	"const RunFailed",
	"const RunInterrupted",
	"const RunOK",
	"const ScheduleDaily",
	"const ScheduleInterval",
	"const ScheduleMonthly",
	"const SchedulePerTenant",
	"const ScheduleWorkingDays",
	"func Daily",
	"func Every",
	"func HealthOf",
	"func MaxSilenceFor",
	"func Monthly",
	"func NewRecorder",
	"func NewRegistry",
	"func NewScheduler",
	"func NormalizePauseReason",
	"func PerTenant",
	"func SystemClock",
	"func ValidateSchedule",
	"func WithClock",
	"func WorkingDays",
	"method Recorder.Beat",
	"method Recorder.EveryFor",
	"method Recorder.LoadSettingsAtStartup",
	"method Recorder.Paused",
	"method Recorder.RunSettingsRefresh",
	"method Recorder.ScheduleFor",
	"method Recorder.SetPaused",
	"method Recorder.SetSchedule",
	"method Registry.DefinitionOf",
	"method Registry.Jobs",
	"method Registry.Known",
	"method Registry.MarkStarted",
	"method Registry.MarkStartedWith",
	"method Scheduler.Register",
	"method Scheduler.Start",
	"method SingleLeader.Run",
	"type Beat",
	"type Clock",
	"type Definition",
	"type Health",
	"type Job",
	"type Key",
	"type Kind",
	"type LeaderProvider",
	"type Lease",
	"type Option",
	"type Outcome",
	"type Overview",
	"type Pause",
	"type Recorder",
	"type RegisteredJob",
	"type Registry",
	"type Run",
	"type RunRecord",
	"type RunStatus",
	"type Schedule",
	"type ScheduleType",
	"type Scheduler",
	"type SingleLeader",
	"type Status",
	"type Store",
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
