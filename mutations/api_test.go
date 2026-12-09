package mutations

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ceymard/dmut/v3/mutations/model"
)

// The exported API of the v3 releases does not change: this file stops compiling if a
// signature does. Its content is the list of what callers of v3.0.1 can use.
var (
	_ func(context.Context, string, []string, Options) error                               = Apply
	_ func(context.Context) (context.Context, context.CancelFunc)                          = CleanupContext
	_ func(*model.Project, io.Writer) error                                                = Collect
	_ func([]*Shell, io.Writer) error                                                      = CollectRevisionShell
	_ func(error) []any                                                                    = ErrorAttrs
	_ func(*model.Project, func(string, string) error) error                               = Explode
	_ func(...string) (*model.Project, error)                                              = LoadProject
	_ func(*model.Project, int) ([]*Shell, []string)                                       = CollectRevisionFromLocal
	_ func(context.Context, string, *slog.Logger) (*Runner, error)                         = NewRunner
	_ func(*Runner, context.Context, *model.Project, Options) error                        = (*Runner).ApplyProject
	_ func(*Runner, context.Context) error                                                 = (*Runner).Begin
	_ func(*Runner, Capture)                                                               = (*Runner).BeginCapture
	_ func(*Runner, context.Context) error                                                 = (*Runner).Close
	_ func(*Runner, context.Context, int) ([]*Shell, []string, error)                      = (*Runner).CollectRevisionFromDatabase
	_ func(*Runner, context.Context) error                                                 = (*Runner).Commit
	_ func(*Runner, context.Context, string, []string) error                               = (*Runner).DeleteMutations
	_ func(*Runner, context.Context, string, string, int) error                            = (*Runner).DeleteStatementsFrom
	_ func(*Runner, context.Context, string, bool) error                                   = (*Runner).DownNamespace
	_ func(*Runner, bool, string)                                                          = (*Runner).EndCapture
	_ func(*Runner, context.Context, string, ...any) error                                 = (*Runner).Exec
	_ func(*Runner, context.Context, string, string, int, []model.RecordedStatement) error = (*Runner).InsertStatements
	_ func(*Runner, context.Context, string) (model.State, int, error)                     = (*Runner).LoadState
	_ func(*Runner) *slog.Logger                                                           = (*Runner).Logger
	_ func(*Runner, context.Context) ([]string, error)                                     = (*Runner).Namespaces
	_ func(*Runner, context.Context, string) error                                         = (*Runner).ReleaseSavepoint
	_ func(*Runner, context.Context) error                                                 = (*Runner).Rollback
	_ func(*Runner, context.Context, string) error                                         = (*Runner).RollbackToSavepoint
	_ func(*Runner, context.Context, string, *model.RecordedMutation) error                = (*Runner).SaveMutation
	_ func(*Runner, context.Context, string) error                                         = (*Runner).SavePoint
	_ func(*Runner, context.Context, string, int) error                                    = (*Runner).SetRevision
)

const (
	_ string        = IconKey
	_ string        = IconTestsStarted
	_ string        = IconTestsPassed
	_ string        = IconNoErrors
	_ string        = IconCommitted
	_ string        = IconRolledBack
	_ string        = IconUp
	_ string        = IconDown
	_ string        = DmutNamespace
	_ time.Duration = CleanupTimeout
)

func TestTheExportedTypesKeepTheirFields(t *testing.T) {
	// Keyed literals of every exported struct, as callers write them.
	_ = Options{Mode: model.ModeSafe, Commit: true, Override: true, All: true, Values: map[string]string{}, Settings: func([]string) *string { return nil }, Logger: slog.Default()}
	_ = Capture{Phase: "p", Match: func(slog.Record) bool { return true }}
	_ = Shell{Namespace: "n", Revision: 1, Mutations: []*model.Mutation{}}
}
