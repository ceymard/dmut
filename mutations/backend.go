package mutations

import (
	"context"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
)

// pgBackend is the Postgres side of engine.Backend. The methods of the Runner that the engine
// needs under the same name (Begin, Commit, LoadState, ...) come with the embedded Runner.
type pgBackend struct{ *Runner }

var _ engine.Backend = pgBackend{}

func (pgBackend) Dialect() *model.Dialect { return model.Postgres }

func (b pgBackend) Log() *engine.Log { return b.Runner.log }

// Prepare, Finish and Verify do nothing: a Postgres run needs nothing around its transaction,
// and Postgres refuses by itself what would leave the schema broken.
func (pgBackend) Prepare(context.Context) error { return nil }
func (pgBackend) Finish(context.Context) error  { return nil }
func (pgBackend) Verify(context.Context) error  { return nil }

func (b pgBackend) ExecStatement(ctx context.Context, loc engine.Location, sql string) error {
	return b.execAt(ctx, loc, sql)
}

func (b pgBackend) ExecRows(ctx context.Context, loc engine.Location, sql string, rows [][]*string) error {
	return b.execRows(ctx, loc, sql, rows)
}

func (b pgBackend) Check(ctx context.Context, loc engine.Location, sql string) error {
	return b.check(ctx, loc, sql)
}

func (b pgBackend) SetSettings(ctx context.Context, loc engine.Location, names []string, values []*string) error {
	return b.setSettings(ctx, loc, names, values)
}
