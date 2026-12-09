package mutations

import (
	"context"
	"io"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
)

// Collect writes every mutation of every namespace back out as yaml, one revision document
// per namespace and revision, sorted by name so the result is stable and diffable. The
// output is read back by dmut: statements whose down can be inferred are written as plain
// strings, the rest as mappings. dmut's own namespace is left out.
func Collect(p *model.Project, w io.Writer) error { return engine.Collect(p, w) }

// Shell is a revision to fill in by hand: the effective mutations of a namespace, ready to be
// consolidated with override:.
type Shell = engine.Shell

// CollectRevisionFromLocal builds one shell per namespace of p, sourced from the effective
// definition of its highest revision. A warning is returned for a namespace when revision
// is not the next one.
func CollectRevisionFromLocal(p *model.Project, revision int) (shells []*Shell, warnings []string) {
	return engine.CollectRevisionFromLocal(p, revision)
}

// CollectRevisionFromDatabase builds one shell per namespace recorded in the database, from
// what is recorded there. Data of seeds and settings that were not stored cannot be recovered; a
// warning says where.
func (r *Runner) CollectRevisionFromDatabase(ctx context.Context, revision int) (shells []*Shell, warnings []string, err error) {
	return engine.CollectRevisionFromDatabase(ctx, pgBackend{r}, revision)
}

// CollectRevisionShell writes one revision document per shell, with mode, delete and
// override present for the author to fill in.
func CollectRevisionShell(shells []*Shell, w io.Writer) error {
	return engine.CollectRevisionShell(shells, w)
}

// Explode writes one file for each effective mutation of the highest revision of each namespace
// to dir, named after the mutation, with its namespace and no revision.
func Explode(p *model.Project, write func(name string, contents string) error) error {
	return engine.Explode(p, write)
}
