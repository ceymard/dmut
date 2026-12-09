package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"embed"
	"errors"
	"io/fs"
	"log/slog"
	osexec "os/exec"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
)

//go:embed testdata/embedded
var embedded embed.FS

func TestMutationsFromAnEmbeddedFileSystem(t *testing.T) {
	sub, err := fs.Sub(embedded, "testdata/embedded")
	if err != nil {
		t.Fatal(err)
	}
	path := dbPath(t)
	if err := ApplyFS(context.Background(), path, sub, Options{Commit: true}); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select * from account_names", "root")

	mem := fstest.MapFS{"a.yml": {Data: []byte(table)}}
	conn := callerConn(t, dbPath(t))
	if err := ApplyConnFS(context.Background(), conn, mem, Options{Commit: true}); err != nil {
		t.Fatalf("%+v", err)
	}
	want2(t, conn, "select count(*) from sqlite_master where name = 't'", "1")
}

func TestThePackageDoesNotDependOnPgx(t *testing.T) {
	out, err := osexec.Command("go", "list", "-deps", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, pkg := range strings.Fields(string(out)) {
		if strings.Contains(pkg, "pgx") || pkg == "github.com/ceymard/dmut/v3/mutations" || strings.Contains(pkg, "testcontainers") {
			t.Errorf("mutations/sqlite must not depend on %s", pkg)
		}
	}
}

// callerConn is a connection the way a program would hold it, with foreign keys on.
func callerConn(t *testing.T, path string) *sql.Conn {
	t.Helper()
	return callerConnOn(t, "sqlite", path)
}

func callerConnOn(t *testing.T, driverName, path string) *sql.Conn {
	t.Helper()
	uri, err := fileURI(path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open(driverName, uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if _, err := conn.ExecContext(context.Background(), "pragma foreign_keys=on; pragma busy_timeout=1234"); err != nil {
		t.Fatal(err)
	}
	return conn
}

func want2(t *testing.T, conn *sql.Conn, text, expected string) {
	t.Helper()
	if got := query(t, conn, text); got != expected {
		t.Errorf("%s\n got  %q\n want %q", text, got, expected)
	}
}

// untouched checks that the connection of the caller is as it was before the run: usable, in no
// transaction, with its settings.
func untouched(t *testing.T, conn *sql.Conn) {
	t.Helper()
	want2(t, conn, "pragma foreign_keys", "1")
	want2(t, conn, "pragma busy_timeout", "1234")
	// A transaction can begin: none is open.
	for _, s := range []string{"begin", "rollback"} {
		if _, err := conn.ExecContext(context.Background(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	want2(t, conn, "select 1", "1")
}

func TestACallersConnectionIsLeftAsItWas(t *testing.T) {
	files := dir(t, map[string]string{"a.yml": table})
	failing := dir(t, map[string]string{"a.yml": table, "b.yml": "structural: true\nsql:\n  - create table t (x)\n"})

	t.Run("success", func(t *testing.T) {
		path := dbPath(t)
		conn := callerConn(t, path)
		if err := ApplyConn(context.Background(), conn, []string{files}, Options{Commit: true}); err != nil {
			t.Fatalf("%+v", err)
		}
		want2(t, conn, "select count(*) from sqlite_master where name = 't'", "1")
		untouched(t, conn)
	})
	t.Run("dry run", func(t *testing.T) {
		conn := callerConn(t, dbPath(t))
		if err := ApplyConn(context.Background(), conn, []string{files}, Options{}); err != nil {
			t.Fatalf("%+v", err)
		}
		want2(t, conn, "select count(*) from sqlite_master where name = 't'", "0")
		untouched(t, conn)
	})
	t.Run("failure", func(t *testing.T) {
		conn := callerConn(t, dbPath(t))
		failure(t, ApplyConn(context.Background(), conn, []string{failing}, Options{Commit: true}), "already exists")
		want2(t, conn, "select count(*) from sqlite_master where name = 't'", "0")
		untouched(t, conn)
	})
	t.Run("foreign keys that were off stay off", func(t *testing.T) {
		conn := callerConn(t, dbPath(t))
		if _, err := conn.ExecContext(context.Background(), "pragma foreign_keys=off"); err != nil {
			t.Fatal(err)
		}
		if err := ApplyConn(context.Background(), conn, []string{files}, Options{Commit: true}); err != nil {
			t.Fatalf("%+v", err)
		}
		want2(t, conn, "pragma foreign_keys", "0")
	})
	t.Run("down", func(t *testing.T) {
		conn := callerConn(t, dbPath(t))
		if err := ApplyConn(context.Background(), conn, []string{files}, Options{Commit: true}); err != nil {
			t.Fatal(err)
		}
		if err := DownConn(context.Background(), conn, "", Options{Commit: true}); err != nil {
			t.Fatalf("%+v", err)
		}
		want2(t, conn, "select count(*) from sqlite_master where name = 't'", "0")
		untouched(t, conn)
	})
}

func TestACancelledRunRollsBackAndRestoresTheConnection(t *testing.T) {
	files := dir(t, map[string]string{
		"a.yml": table,
		"b.yml": "structural: true\ndeps: [a]\nsql:\n  - create table b (x)\n  - create table b2 (x)\n",
	})
	t.Run("between statements", func(t *testing.T) {
		path := dbPath(t)
		conn := callerConn(t, path)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		l := &logs{}
		l.hook = func(r slog.Record) {
			if r.Message == "run" && strings.Contains(attrs(r), "mutation=b ") {
				cancel()
			}
		}
		err := ApplyConn(ctx, conn, []string{files}, Options{Commit: true, Logger: slog.New(l)})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want the cancellation, got %v", err)
		}
		want2(t, conn, "select count(*) from sqlite_master where name in ('t', 'b', '__dmut_mutations')", "0")
		untouched(t, conn)
	})
	t.Run("in the middle of a statement", func(t *testing.T) {
		path := dbPath(t)
		conn := callerConn(t, path)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		long := dir(t, map[string]string{"a.yml": "structural: true\nsql:\n  - create table t (n)\n  - seed: insert into t select count(*) from (with recursive c(x) as (select 1 union all select x + 1 from c where x < 2000000000) select x from c)\n"})
		start := time.Now()
		var err error
		within(t, 20*time.Second, func() {
			err = ApplyConn(ctx, conn, []string{long}, Options{Commit: true})
		})
		if err == nil {
			t.Fatal("the run must be interrupted")
		}
		if time.Since(start) > 10*time.Second {
			t.Errorf("the statement was not interrupted, took %v", time.Since(start))
		}
		want2(t, conn, "select count(*) from sqlite_master where name in ('t', '__dmut_mutations')", "0")
		untouched(t, conn)
	})
	t.Run("before it starts", func(t *testing.T) {
		conn := callerConn(t, dbPath(t))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := ApplyConn(ctx, conn, []string{files}, Options{Commit: true}); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		untouched(t, conn)
	})
}

func TestAConnectionInATransactionIsRefusedAndKeepsItsTransaction(t *testing.T) {
	files := []string{dir(t, map[string]string{"a.yml": table})}
	for _, foreignKeys := range []string{"on", "off"} {
		for _, how := range []string{"exec", "BeginTx"} {
			t.Run("foreign keys "+foreignKeys+" begun with "+how, func(t *testing.T) {
				path := dbPath(t)
				conn := callerConn(t, path)
				ctx := context.Background()
				if _, err := conn.ExecContext(ctx, "pragma foreign_keys="+foreignKeys); err != nil {
					t.Fatal(err)
				}
				var tx *sql.Tx
				if how == "BeginTx" {
					var err error
					if tx, err = conn.BeginTx(ctx, nil); err != nil {
						t.Fatal(err)
					}
				} else if _, err := conn.ExecContext(ctx, "begin"); err != nil {
					t.Fatal(err)
				}
				if _, err := conn.ExecContext(ctx, "create table mine (x)"); err != nil {
					t.Fatal(err)
				}
				var err error
				within(t, 10*time.Second, func() { err = ApplyConn(ctx, conn, files, Options{Commit: true}) })
				failure(t, err, "in a transaction")
				// The transaction is still the caller's.
				want2(t, conn, "select count(*) from sqlite_master where name = 'mine'", "1")
				want2(t, conn, "pragma foreign_keys", map[string]string{"on": "1", "off": "0"}[foreignKeys])
				if how == "BeginTx" {
					if err := tx.Commit(); err != nil {
						t.Fatalf("the caller's transaction is still open: %v", err)
					}
				} else if _, err := conn.ExecContext(ctx, "commit"); err != nil {
					t.Fatalf("the caller's transaction is still open: %v", err)
				}
				want(t, path, "select count(*) from sqlite_master where name = 'mine'", "1")
				want(t, path, "select count(*) from sqlite_master where name = 't'", "0")
			})
		}
	}
}

func TestALockedDatabaseIsReportedAsSuch(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{"a.yml": table})
	holder := callerConn(t, path)
	ctx := context.Background()
	if _, err := holder.ExecContext(ctx, "begin immediate"); err != nil {
		t.Fatal(err)
	}
	files := []string{dir(t, map[string]string{"a.yml": table + "  - create index i on t (name)\n"})}

	start := time.Now()
	err := Apply(ctx, path, files, Options{Commit: true, BusyTimeout: 150 * time.Millisecond})
	failure(t, err, "locked")
	if took := time.Since(start); took < 100*time.Millisecond || took > 3*time.Second {
		t.Errorf("the run waits for the timeout it was given, took %v", took)
	}

	// A connection of the caller has its own busy timeout, and dmut does not wait for it.
	other := callerConn(t, path)
	if _, err := other.ExecContext(ctx, "pragma busy_timeout=0"); err != nil {
		t.Fatal(err)
	}
	failure(t, ApplyConn(ctx, other, files, Options{Commit: true}), "locked")
	if _, err := other.ExecContext(ctx, "begin"); err != nil {
		t.Errorf("a failed Begin leaves no transaction behind: %v", err)
	}
	other.ExecContext(ctx, "rollback")

	// The default timeout is long enough to wait for a lock that goes away.
	go func() {
		time.Sleep(300 * time.Millisecond)
		holder.ExecContext(ctx, "rollback")
	}()
	if err := Apply(ctx, path, files, Options{Commit: true}); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select count(*) from sqlite_master where name = 'i'", "1")
}

func TestTwoRunsAtOnceDoNotPlanFromTheSameState(t *testing.T) {
	path := dbPath(t)
	files := []string{dir(t, map[string]string{"a.yml": table, "b.yml": "deps: [a]\nsql:\n  - seed: insert into t (name) values ('once')\n"})}
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = Apply(context.Background(), path, files, Options{Commit: true})
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("run %d: %+v", i, err)
		}
	}
	// The seed runs again with every run that has changes, and none of these had after the first.
	want(t, path, "select count(*) from t", "1")
	want(t, path, "select count(*) from __dmut_mutations where namespace = ''", "2")
}

// flatDriver stands for a driver that is not modernc: its errors carry a message and nothing else.
type flatDriver struct {
	inner driver.Driver
	// fail returns the error of a query, nil to let it through.
	fail func(query string) error
}

type flatConn struct {
	driver.Conn
	d *flatDriver
}

func flatten(err error) error {
	if err == nil {
		return nil
	}
	return errors.New(err.Error())
}

func (d *flatDriver) Open(name string) (driver.Conn, error) {
	c, err := d.inner.Open(name)
	if err != nil {
		return nil, flatten(err)
	}
	return &flatConn{Conn: c, d: d}, nil
}

func (c *flatConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	s, err := c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, q)
	return s, flatten(err)
}

func (c *flatConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if c.d.fail != nil {
		if err := c.d.fail(q); err != nil {
			return nil, err
		}
	}
	r, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
	return r, flatten(err)
}

func (c *flatConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if c.d.fail != nil {
		if err := c.d.fail(q); err != nil {
			return nil, err
		}
	}
	r, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
	return r, flatten(err)
}

func (c *flatConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

var flat = &flatDriver{}

func init() {
	probe, _ := sql.Open("sqlite", ":memory:")
	flat.inner = probe.Driver()
	sql.Register("flatsqlite", flat)
}

func TestAnotherDriverWorksAndItsErrorsDegradeGracefully(t *testing.T) {
	path := dbPath(t)
	ctx := context.Background()
	flat.fail = nil
	conn := callerConnOn(t, "flatsqlite", path)
	if err := ApplyConn(ctx, conn, []string{dir(t, map[string]string{"a.yml": table})}, Options{Commit: true}); err != nil {
		t.Fatalf("%+v", err)
	}
	want2(t, conn, "select count(*) from sqlite_master where name = 't'", "1")

	// A failing statement still says which one, but has no result code to show.
	err := ApplyConn(ctx, conn, []string{dir(t, map[string]string{"a.yml": table + "  - up: create tabel x (a)\n    down: select 1\n"})}, Options{Commit: true})
	failure(t, err, "syntax error", "create tabel x (a)")
	attrs := engine.ErrorAttrs(err)
	for i := 0; i < len(attrs); i += 2 {
		if attrs[i] == "sqlite_code" {
			t.Errorf("a driver that gives no code has no code in the error: %v", attrs)
		}
	}

	// A lock is recognised by its message.
	holder := callerConn(t, path)
	if _, err := holder.ExecContext(ctx, "begin immediate"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "pragma busy_timeout=0"); err != nil {
		t.Fatal(err)
	}
	failure(t, ApplyConn(ctx, conn, []string{dir(t, map[string]string{"a.yml": table + "  - create index i on t (name)\n"})}, Options{Commit: true}), "locked")
	holder.ExecContext(ctx, "rollback")

	// An open transaction is recognised by its message too.
	conn.ExecContext(ctx, "pragma foreign_keys=off")
	conn.ExecContext(ctx, "begin")
	failure(t, ApplyConn(ctx, conn, []string{dir(t, map[string]string{"a.yml": table})}, Options{Commit: true}), "in a transaction")
	conn.ExecContext(ctx, "rollback")
}

func TestABaselineThatFailsRollsBackItsOwnTransaction(t *testing.T) {
	path := dbPath(t)
	ctx := context.Background()
	conn := callerConnOn(t, "flatsqlite", path)
	flat.fail = func(q string) error {
		if strings.Contains(q, "from sqlite_master where type in ('view', 'trigger')") {
			return errors.New("boom")
		}
		return nil
	}
	defer func() { flat.fail = nil }()
	err := ApplyConn(ctx, conn, []string{dir(t, map[string]string{"a.yml": table})}, Options{Commit: true})
	failure(t, err, "boom")
	flat.fail = nil
	untouched(t, conn)
}

func TestAProjectMadeByHandWithNoDialectIsRefused(t *testing.T) {
	conn := callerConn(t, dbPath(t))
	p, err := model.LoadFS(fstest.MapFS{"a.yml": {Data: []byte(table)}}) // Postgres
	if err != nil {
		t.Fatal(err)
	}
	failure(t, ApplyProject(context.Background(), conn, p, Options{}), "read as postgres")
	p.Dialect = nil
	failure(t, ApplyProject(context.Background(), conn, p, Options{}), "read as postgres")
	untouched(t, conn)
}

// attrs writes the attributes of a record as key=value, each followed by a space.
func attrs(r slog.Record) string {
	var b strings.Builder
	r.Attrs(func(a slog.Attr) bool {
		b.WriteString(a.Key + "=" + a.Value.String() + " ")
		return true
	})
	return b.String()
}
