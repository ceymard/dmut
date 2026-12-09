package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/ceymard/dmut/v3/mutations/model"
)

// fake is a Backend that runs nothing: it keeps the records in memory and writes down what the
// engine asks of it, in order.
type fake struct {
	log    *Log
	events []string
	state  model.State
	// failOn returns the error of a statement, nil to let it run.
	failOn func(sql string) error
	// verifyErr returns the error of the nth call (1-based) to Verify.
	verifyErr func(n int) error
	verifies  int
	// finishCtxErr is the error of the context Finish was given.
	finishCtxErr error
	finished     bool
	// onExec runs before every statement.
	onExec func()
	// dialect is the dialect of the fake; Postgres when nil.
	dialect *model.Dialect
	// beginErr is the error of Begin.
	beginErr error
}

func newFake() *fake {
	return &fake{log: NewLog(slog.New(slog.NewTextHandler(io.Discard, nil))), state: model.State{}}
}

func (f *fake) note(format string, args ...any) {
	f.events = append(f.events, fmt.Sprintf(format, args...))
}

func (f *fake) Dialect() *model.Dialect {
	if f.dialect != nil {
		return f.dialect
	}
	return model.Postgres
}
func (f *fake) Log() *Log { return f.log }
func (f *fake) Prepare(context.Context) error {
	f.note("prepare")
	return nil
}
func (f *fake) Finish(ctx context.Context) error {
	f.note("finish")
	f.finished, f.finishCtxErr = true, ctx.Err()
	return nil
}
func (f *fake) Begin(context.Context) error {
	f.note("begin")
	return f.beginErr
}
func (f *fake) Commit(context.Context) error   { f.note("commit"); return nil }
func (f *fake) Rollback(context.Context) error { f.note("rollback"); return nil }
func (f *fake) SavePoint(_ context.Context, name string) error {
	f.note("savepoint %s", name)
	return nil
}
func (f *fake) RollbackToSavepoint(_ context.Context, name string) error {
	f.note("rollback to %s", name)
	return nil
}
func (f *fake) ReleaseSavepoint(_ context.Context, name string) error {
	f.note("release %s", name)
	return nil
}

func (f *fake) ExecStatement(ctx context.Context, loc Location, sql string) error {
	f.note("exec %s", sql)
	if f.onExec != nil {
		f.onExec()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.failOn != nil {
		return Locate("fake", loc, f.failOn(sql))
	}
	return nil
}
func (f *fake) ExecRows(_ context.Context, _ Location, sql string, rows [][]*string) error {
	f.note("rows %d %s", len(rows), sql)
	return nil
}
func (f *fake) Check(_ context.Context, _ Location, sql string) error {
	f.note("check %s", sql)
	return nil
}
func (f *fake) SetSettings(_ context.Context, _ Location, names []string, _ []*string) error {
	f.note("settings %v", names)
	return nil
}
func (f *fake) Verify(context.Context) error {
	f.verifies++
	f.note("verify")
	if f.verifyErr != nil {
		return f.verifyErr(f.verifies)
	}
	return nil
}

// The records are those of the namespaces of the files: the fake has one namespace at a time.
func (f *fake) LoadState(_ context.Context, namespace string) (model.State, int, error) {
	state, revision := model.State{}, 0
	for name, rec := range f.state {
		c := *rec
		c.Statements = append([]model.RecordedStatement(nil), rec.Statements...)
		state[name] = &c
		revision = max(revision, rec.Revision)
	}
	return state, revision, nil
}
func (f *fake) Namespaces(context.Context) ([]string, error) { return nil, nil }
func (f *fake) SaveMutation(_ context.Context, _ string, rec *model.RecordedMutation) error {
	old := f.state[rec.Name]
	c := *rec
	c.Statements = nil
	if old != nil {
		c.Statements = old.Statements
	}
	f.state[rec.Name] = &c
	return nil
}
func (f *fake) DeleteMutations(_ context.Context, _ string, names []string) error {
	for _, n := range names {
		delete(f.state, n)
	}
	return nil
}
func (f *fake) DeleteStatementsFrom(_ context.Context, _, mutation string, from int) error {
	if rec := f.state[mutation]; rec != nil && from < len(rec.Statements) {
		rec.Statements = rec.Statements[:from]
	}
	return nil
}
func (f *fake) InsertStatements(_ context.Context, _, mutation string, from int, stmts []model.RecordedStatement) error {
	rec := f.state[mutation]
	rec.Statements = append(rec.Statements[:from:from], stmts...)
	return nil
}
func (f *fake) SetRevision(_ context.Context, _ string, revision int) error {
	for _, rec := range f.state {
		rec.Revision = revision
	}
	return nil
}

func load(t *testing.T, files map[string]string) *model.Project {
	t.Helper()
	fsys := fstest.MapFS{}
	for name, content := range files {
		fsys[name] = &fstest.MapFile{Data: []byte(content)}
	}
	p, err := model.LoadFS(fsys)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func execs(events []string) []string {
	var out []string
	for _, e := range events {
		if strings.HasPrefix(e, "exec ") {
			out = append(out, strings.TrimPrefix(e, "exec "))
		}
	}
	return out
}

const oneTable = "structural: true\nsql:\n  - create table a (id int)\n"

func TestApplyRunsTheTransactionAndVerifiesEveryExecution(t *testing.T) {
	f := newFake()
	if err := Apply(t.Context(), f, load(t, map[string]string{"a.yml": oneTable}), Options{Commit: true}); err != nil {
		t.Fatal(err)
	}
	// The run, then the test phase: the mutation alone, then everything. Each execution is
	// verified before its savepoint is rolled back.
	step := []string{"savepoint dmut_test", "exec DROP table a;", "exec create table a (id int)", "verify", "rollback to dmut_test", "release dmut_test"}
	want := append(append([]string{"prepare", "begin", "exec create table a (id int)", "verify"}, step...), step...)
	want = append(want, "commit", "finish")
	if got := f.events; strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("events:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestApplyWithoutCommitRollsBackAndSkipTestsSkipsTheTestPhase(t *testing.T) {
	f := newFake()
	if err := Apply(t.Context(), f, load(t, map[string]string{"a.yml": oneTable}), Options{SkipTests: true}); err != nil {
		t.Fatal(err)
	}
	want := "prepare begin exec create table a (id int) verify rollback finish"
	if got := strings.Join(f.events, " "); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAFailingVerificationFailsTheRunLikeASqlError(t *testing.T) {
	f := newFake()
	f.verifyErr = func(int) error { return errors.New("view v is broken") }
	err := Apply(t.Context(), f, load(t, map[string]string{"a.yml": oneTable}), Options{Commit: true})
	if err == nil || !strings.Contains(err.Error(), "view v is broken") {
		t.Fatalf("want the verification error, got %v", err)
	}
	want := "prepare begin exec create table a (id int) verify rollback finish"
	if got := strings.Join(f.events, " "); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	// The same failure in a step of the test phase.
	f = newFake()
	f.verifyErr = func(n int) error {
		if n == 2 {
			return errors.New("trigger t is broken")
		}
		return nil
	}
	err = Apply(t.Context(), f, load(t, map[string]string{"a.yml": oneTable}), Options{Commit: true})
	if err == nil || !strings.Contains(err.Error(), "trigger t is broken") || !strings.Contains(err.Error(), "test phase") {
		t.Errorf("want the test phase to report it, got %v", err)
	}
}

func TestForceFallsBackWhenTheVerificationFails(t *testing.T) {
	f := newFake()
	opts := Options{Commit: true, SkipTests: true}
	if err := Apply(t.Context(), f, load(t, map[string]string{"a.yml": "structural: true\nsql:\n  - create table a (id int)\n  - alter table a add column b int\n"}), opts); err != nil {
		t.Fatal(err)
	}
	f.events, f.verifies = nil, 0
	// The first attempt of a change that is not an append fails its verification.
	f.verifyErr = func(n int) error {
		if n == 1 {
			return errors.New("something depends on a")
		}
		return nil
	}
	opts.Mode = model.ModeForce
	files := map[string]string{"a.yml": "structural: true\nsql:\n  - create table a (id int, c int)\n  - alter table a add column b int\n"}
	if err := Apply(t.Context(), f, load(t, files), opts); err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, e := range f.events {
		if e == "verify" || strings.HasPrefix(e, "rollback to") || strings.HasPrefix(e, "savepoint") || strings.HasPrefix(e, "release") {
			kinds = append(kinds, e)
		}
	}
	want := "savepoint dmut_attempt verify rollback to dmut_attempt verify release dmut_attempt"
	if got := strings.Join(kinds, " "); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDownVerifiesToo(t *testing.T) {
	f := newFake()
	if err := Apply(t.Context(), f, load(t, map[string]string{"a.yml": oneTable}), Options{Commit: true, SkipTests: true}); err != nil {
		t.Fatal(err)
	}
	f.events = nil
	f.state["a"].Revision = 1
	if err := DownNamespace(t.Context(), f, "", true); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(f.events, " "), "prepare begin exec DROP table a; verify commit finish"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if err := DownNamespace(t.Context(), f, DmutNamespace, true); err == nil {
		t.Error("dmut's own namespace cannot be taken down")
	}
}

func TestFinishRunsAfterAFailureWithAContextThatIsNotCancelled(t *testing.T) {
	f := newFake()
	ctx, cancel := context.WithCancel(t.Context())
	f.onExec = cancel
	err := Apply(ctx, f, load(t, map[string]string{"a.yml": oneTable}), Options{Commit: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want the cancellation, got %v", err)
	}
	if !f.finished || f.finishCtxErr != nil {
		t.Errorf("Finish must run once, with a live context: finished %v, ctx error %v", f.finished, f.finishCtxErr)
	}
	if got := f.events[len(f.events)-2:]; got[0] != "rollback" || got[1] != "finish" {
		t.Errorf("the rollback comes before Finish, got %v", f.events)
	}
}

func TestADatabaseAheadOfItsFilesIsAnError(t *testing.T) {
	f := newFake()
	files := map[string]string{
		"r1.yml": "revision: 1\nnamespace: x\nmutations:\n  a:\n    structural: true\n    sql:\n      - create table a (id int)\n",
		"r2.yml": "revision: 2\nnamespace: x\nmutations:\n  a:\n    structural: true\n    sql:\n      - create table a (id int)\n",
	}
	if err := Apply(t.Context(), f, load(t, files), Options{Commit: true, SkipTests: true}); err != nil {
		t.Fatal(err)
	}
	delete(files, "r2.yml")
	f.events = nil
	err := Apply(t.Context(), f, load(t, files), Options{Commit: true, SkipTests: true})
	if err == nil || !strings.Contains(err.Error(), "revision 2") || !strings.Contains(err.Error(), "up to revision 1") {
		t.Fatalf("want the revision error, got %v", err)
	}
	if got, want := strings.Join(f.events, " "), "prepare begin rollback finish"; got != want {
		t.Errorf("nothing runs: got %q, want %q", got, want)
	}
}

func TestAProjectWithNoDialectIsAPostgresOne(t *testing.T) {
	p := load(t, map[string]string{"a.yml": oneTable})
	p.Dialect = nil
	f := newFake()
	f.dialect = model.SQLite
	err := Apply(t.Context(), f, p, Options{})
	if err == nil || !strings.Contains(err.Error(), "read as postgres") {
		t.Errorf("a project made by hand is Postgres and must be refused on SQLite, got %v", err)
	}
	if len(f.events) != 0 {
		t.Errorf("nothing may run, got %v", f.events)
	}
	if err := Apply(t.Context(), newFake(), p, Options{SkipTests: true}); err != nil {
		t.Errorf("and accepted on Postgres: %v", err)
	}
}

func TestAFailedBeginIsRolledBack(t *testing.T) {
	f := newFake()
	f.beginErr = errors.New("baseline failed")
	err := Apply(t.Context(), f, load(t, map[string]string{"a.yml": oneTable}), Options{Commit: true})
	if err == nil || !strings.Contains(err.Error(), "baseline failed") {
		t.Fatalf("got %v", err)
	}
	if got, want := strings.Join(f.events, " "), "prepare begin rollback finish"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
