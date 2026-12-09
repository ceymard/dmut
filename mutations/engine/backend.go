package engine

import (
	"context"

	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// DmutNamespace is the namespace of dmut's own definition, which creates the records.
const DmutNamespace = "__dmut__"

// Location says where a statement comes from, to put in the error if it fails.
type Location struct {
	Namespace string
	Mutation  string
	File      string
	Position  int
}

// Locate adds the place of a statement to err, in the given error domain. A nil err stays nil.
// Backends call it on the errors of the statements they run.
func Locate(domain string, loc Location, err error) error {
	if err == nil {
		return nil
	}
	oo := oops.In(domain)
	if loc.Mutation != "" {
		oo = oo.With("namespace", loc.Namespace).With("mutation", loc.Mutation).With("file", loc.File)
		if loc.Position > 0 {
			oo = oo.With("statement_index", loc.Position)
		}
	}
	return oo.Wrap(err)
}

// Backend is one connection to a database, with everything the engine needs from it. It is
// not safe for concurrent use. Every method that talks to the database takes a context:
// cancelling it aborts the statement in flight.
//
// The errors a backend returns are complete: the failing SQL, and whatever the database says
// about it (code, position, detail), are context values of the error, and the statements
// run for a Location are wrapped with Locate.
type Backend interface {
	// Dialect is the dialect of the SQL the backend runs. A project is applied only if it was
	// loaded with it.
	Dialect() *model.Dialect
	// Log is where the backend and the engine log. The engine holds back records of the test
	// phase through it.
	Log() *Log

	// Prepare is called once before the transaction begins and Finish once after it ended,
	// whether it was committed or rolled back and whether the run succeeded or not, with a
	// context that ignores the cancellation of the run. Finish is called even if Begin failed,
	// but not if Prepare did: a failing Prepare undoes what it did itself.
	Prepare(ctx context.Context) error
	Finish(ctx context.Context) error

	// Begin starts the transaction a run happens in. A backend that verifies takes its
	// baseline here, right after the transaction began. A Begin that fails leaves no
	// transaction of its own open, and the engine calls Rollback anyway: Rollback must do nothing
	// when the backend has no transaction of its own, so it never ends one that belongs to
	// someone else.
	Begin(ctx context.Context) error
	// Commit commits the transaction. Rollback rolls it back, without logging.
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
	// SavePoint opens a named savepoint, RollbackToSavepoint undoes everything since it (it
	// stays open) and ReleaseSavepoint keeps the work done since it.
	SavePoint(ctx context.Context, name string) error
	RollbackToSavepoint(ctx context.Context, name string) error
	ReleaseSavepoint(ctx context.Context, name string) error

	// ExecStatement runs the whole text of one statement of a mutation, up or down, which may
	// hold several SQL statements. A backend that can't run them at once cuts the text with
	// model.Dialect.Split and runs them one at a time, so that its errors name the one that failed.
	ExecStatement(ctx context.Context, loc Location, sql string) error
	// ExecRows runs sql once for each row of a seed's data, each value as text; a nil value is NULL.
	ExecRows(ctx context.Context, loc Location, sql string, rows [][]*string) error
	// Check runs a query that must be true, and fails unless it is.
	Check(ctx context.Context, loc Location, sql string) error
	// SetSettings gives the settings names the values, for the rest of the transaction; a nil
	// value is empty. It is only called with at least one name.
	SetSettings(ctx context.Context, loc Location, names []string, values []*string) error

	// Verify is called after every execution of a plan: a real run, each attempt of the mode
	// force, a down, and each step of the test phase before its rollback. What it returns is
	// handled as the failure of an SQL statement. It compares with the baseline of Begin.
	Verify(ctx context.Context) error

	// LoadState reads what the database records for a namespace, and the highest revision it
	// holds (0 when it holds nothing).
	LoadState(ctx context.Context, namespace string) (model.State, int, error)
	// Namespaces lists the namespaces recorded in the database, dmut's own excluded.
	Namespaces(ctx context.Context) ([]string, error)
	// SaveMutation records the row of a mutation and replaces its dependencies; its statements
	// are recorded by InsertStatements.
	SaveMutation(ctx context.Context, namespace string, rec *model.RecordedMutation) error
	// DeleteMutations forgets mutations, with their statements and dependencies.
	DeleteMutations(ctx context.Context, namespace string, names []string) error
	// DeleteStatementsFrom forgets the statements of a mutation from index from (0-based) on.
	DeleteStatementsFrom(ctx context.Context, namespace, mutation string, from int) error
	// InsertStatements records statements of a mutation, the first one at index from (0-based).
	InsertStatements(ctx context.Context, namespace, mutation string, from int, stmts []model.RecordedStatement) error
	// SetRevision marks every mutation of the namespace as being at revision.
	SetRevision(ctx context.Context, namespace string, revision int) error
}
