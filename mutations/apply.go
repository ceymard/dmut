package mutations

import (
	"context"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// Options configure Apply.
type Options = engine.Options

// Apply loads the mutation files under paths, with dmut's own, and applies them to the
// database at uri in one transaction.
func Apply(ctx context.Context, uri string, paths []string, opts Options) error {
	if err := checkOptions(opts); err != nil {
		return err
	}
	project, err := LoadProject(paths...)
	if err != nil {
		return err
	}
	r, err := NewRunner(ctx, uri, opts.Logger)
	if err != nil {
		return err
	}
	defer r.Close(ctx)
	return r.ApplyProject(ctx, project, opts)
}

// checkOptions refuses the options Postgres cannot honour.
func checkOptions(opts Options) error {
	if opts.SkipTests {
		return oops.In("apply").Errorf("SkipTests is not available on Postgres: the test phase always runs")
	}
	if opts.BusyTimeout != 0 {
		return oops.In("apply").Errorf("BusyTimeout is for SQLite: Postgres has no lock to wait for")
	}
	return nil
}

// ApplyProject applies the namespaces of project, in order, in one transaction. A namespace
// starts from the revision the database is at, or from its highest one on an empty database.
// The transaction is rolled back on error, and unless opts.Commit is set.
func (r *Runner) ApplyProject(ctx context.Context, project *model.Project, opts Options) (err error) {
	if err := checkOptions(opts); err != nil {
		return err
	}
	return engine.Apply(ctx, pgBackend{r}, project, opts)
}

// DownNamespace takes every recorded mutation of a namespace down, in reverse dependency order,
// and forgets them, in one transaction that is committed only if commit is set. dmut's own
// namespace cannot be taken down.
func (r *Runner) DownNamespace(ctx context.Context, namespace string, commit bool) (err error) {
	return engine.DownNamespace(ctx, pgBackend{r}, namespace, commit)
}
