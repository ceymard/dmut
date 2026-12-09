package main

import (
	"context"
	"database/sql"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ceymard/dmut/v3/mutations/engine"
	_ "modernc.org/sqlite"
)

// sqliteDir writes the mutations of sqliteMutations, one file per top level key.
func sqliteDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func goodSQLite(t *testing.T) string {
	return sqliteDir(t, map[string]string{
		"a.yml": "structural: true\nsql:\n  - create table t (id integer primary key, name text)\n  - create index t_name on t (name)\n",
		"b.yml": "deps: [a]\nsql:\n  - create view v as select name from t\n  - |\n    create trigger tg after insert on t begin\n      update t set name = upper(name) where id = new.id;\n    end\n",
	})
}

func sqliteRows(t *testing.T, path, query string) string {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s sql.NullString
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s.String)
	}
	return strings.Join(out, ",")
}

func TestApplyAndDownCommandsOnSQLite(t *testing.T) {
	ctx := context.Background()
	dir := goodSQLite(t)
	path := filepath.Join(t.TempDir(), "app.db")

	if err := (ApplyCmd{Uri: path, Paths: []string{dir}, Dry: true}).Run(ctx); err != nil {
		t.Fatalf("%+v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("a dry run of a missing file creates nothing: %v", err)
	}
	for _, uri := range []string{path, "sqlite:" + path} { // the second changes nothing
		if err := (ApplyCmd{Uri: uri, Paths: []string{dir}}).Run(ctx); err != nil {
			t.Fatalf("%s: %+v", uri, err)
		}
	}
	if got := sqliteRows(t, path, "select name from sqlite_master where name in ('t', 'v', 'tg', 't_name') order by name"); got != "t,t_name,tg,v" {
		t.Errorf("got %q", got)
	}
	if err := (ApplyCmd{Uri: path, Paths: []string{dir}, Set: []string{"a=b"}}).Run(ctx); err == nil || !strings.Contains(err.Error(), "no settings") {
		t.Errorf("--set means nothing on SQLite, got %v", err)
	}
	if err := (ApplyCmd{Uri: path, Paths: []string{dir}, Safe: true, Force: true}).Run(ctx); err == nil {
		t.Error("-s and -f exclude each other on SQLite too")
	}

	if err := (DownCmd{Uri: path, Namespace: "", Dry: true}).Run(ctx); err != nil {
		t.Fatal(err)
	}
	if got := sqliteRows(t, path, "select count(*) from sqlite_master where name = 't'"); got != "1" {
		t.Errorf("a dry run of down keeps the table, got %q", got)
	}
	if err := (DownCmd{Uri: path, Namespace: ""}).Run(ctx); err != nil {
		t.Fatalf("%+v", err)
	}
	if got := sqliteRows(t, path, "select count(*) from sqlite_master where name in ('t', 'v')"); got != "0" {
		t.Errorf("down takes the namespace down, got %q", got)
	}
	if err := (DownCmd{Uri: filepath.Join(t.TempDir(), "none.db")}).Run(ctx); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("down of a missing file is an error, got %v", err)
	}
}

func TestSQLiteIsFoundFromTheArgument(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	header := append([]byte("SQLite format 3\x00"), make([]byte, 64)...)
	os.WriteFile("noextension", header, 0o644)
	os.WriteFile("k=v.db", header, 0o644)
	for arg, want := range map[string]engine.DialectName{
		"noextension":                      engine.DialectSQLite,
		"app.sqlite3":                      engine.DialectSQLite,
		"sqlite:x":                         engine.DialectSQLite,
		":memory:":                         engine.DialectSQLite,
		"k=v.db":                           engine.DialectSQLite, // it exists
		"host=x dbname=app.db":             engine.DialectPostgres,
		"postgres://u@h/app.db":            engine.DialectPostgres,
		"user=a dbname=b":                  engine.DialectPostgres,
		"./k=v.db":                         engine.DialectSQLite,
		filepath.Join(dir, "missing=1.db"): engine.DialectSQLite,
	} {
		if got := databaseDialect(arg); got != want {
			t.Errorf("%q: got %s, want %s", arg, got, want)
		}
	}
}

func TestCollectRevisionFromASQLiteDatabase(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "app.db")
	if err := (ApplyCmd{Uri: path, Paths: []string{goodSQLite(t)}}).Run(ctx); err != nil {
		t.Fatalf("%+v", err)
	}
	out := filepath.Join(t.TempDir(), "next.yml")
	if err := (CollectCmd{Outfile: out, Paths: []string{path}, Revision: 2}).Run(ctx); err != nil {
		t.Fatalf("%+v", err)
	}
	collected, _ := os.ReadFile(out)
	for _, want := range []string{"revision: 2", "create trigger tg after insert on t begin", "create view v as select name from t"} {
		if !strings.Contains(string(collected), want) {
			t.Errorf("missing %q in\n%s", want, collected)
		}
	}
	if err := (CollectCmd{Outfile: out, Paths: []string{filepath.Join(t.TempDir(), "none.db")}, Revision: 2}).Run(ctx); err == nil {
		t.Error("collecting from a database that does not exist is an error")
	}
}

func TestTestCommandOnSQLiteNeedsNoDocker(t *testing.T) {
	ctx := context.Background()
	if err := (TestCmd{SQLite: true, Paths: []string{goodSQLite(t)}}).Run(ctx); err != nil {
		t.Fatalf("%+v", err)
	}
	bad := sqliteDir(t, map[string]string{"a.yml": "structural: true\nsql:\n  - up: create table t (a)\n    down: drop table nothing\n"})
	err := (TestCmd{SQLite: true, Paths: []string{bad}}).Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "test phase") {
		t.Errorf("a bad down fails the test phase, got %v", err)
	}
	// The temporary file is gone.
	matches, _ := filepath.Glob(filepath.Join(os.TempDir(), "dmut-test-*"))
	for _, m := range matches {
		if info, err := os.Stat(m); err == nil && info.IsDir() {
			if _, err := os.Stat(filepath.Join(m, "test.db")); err == nil {
				t.Errorf("%s was not deleted", m)
			}
		}
	}
}

func TestTheBinaryRunsOnSQLite(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "dmut")
	if out, err := osexec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	dir := goodSQLite(t)
	path := filepath.Join(t.TempDir(), "my app.db")
	run := func(args ...string) (string, error) {
		out, err := osexec.Command(bin, args...).CombinedOutput()
		return string(out), err
	}
	if out, err := run("test", "--sqlite", dir); err != nil || !strings.Contains(out, "tests passed") {
		t.Fatalf("test --sqlite: %v\n%s", err, out)
	}
	if out, err := run("apply", path, dir); err != nil {
		t.Fatalf("apply: %v\n%s", err, out)
	}
	if got := sqliteRows(t, path, "select name from sqlite_master where type = 'view'"); got != "v" {
		t.Errorf("got %q", got)
	}
	shell := filepath.Join(t.TempDir(), "shell.yml")
	if out, err := run("collect", "-r", "2", shell, path); err != nil {
		t.Fatalf("collect -r: %v\n%s", err, out)
	}
	if out, err := run("apply", path, dir, "--set", "x=y"); err == nil {
		t.Errorf("--set is refused on SQLite:\n%s", out)
	}
	if out, err := run("down", path, ""); err != nil {
		t.Fatalf("down: %v\n%s", err, out)
	}
	if got := sqliteRows(t, path, "select count(*) from sqlite_master where name = 't'"); got != "0" {
		t.Errorf("got %q", got)
	}
}

func TestEmulatedAltersThroughTheBinaryAndTheCommands(t *testing.T) {
	ctx := context.Background()
	base := "structural: true\nsql:\n  - create table t (id integer primary key, a int, b text default 'old', c int)\n  - create table u (id integer primary key)\n  - seed: insert or replace into t values (1, 1, 'x', 10), (2, 2, 'y', 20)\n"
	alters := "structural: true\ndeps: [base]\nsql:\n  - alter table t add constraint k unique (a), alter column b set default 'new', add column d int default (1 + 1)\n  - up: alter table t alter column c type text using c || '!'\n    down: alter table t alter column c type int using rtrim(c, '!')\n"
	dir := sqliteDir(t, map[string]string{"base.yml": base, "alters.yml": alters})
	path := filepath.Join(t.TempDir(), "app.db")
	if err := (TestCmd{SQLite: true, Paths: []string{dir}}).Run(ctx); err != nil {
		t.Fatalf("test --sqlite: %+v", err)
	}
	if err := (ApplyCmd{Uri: path, Paths: []string{dir}}).Run(ctx); err != nil {
		t.Fatalf("%+v", err)
	}
	if got := sqliteRows(t, path, "select c || '/' || d || '/' || typeof(c) from t order by id"); got != "10!/2/text,20!/2/text" {
		t.Errorf("rows: %q", got)
	}
	if got := sqliteRows(t, path, "select count(*) from sqlite_master where name = 'sqlite_autoindex_t_1'"); got != "1" {
		t.Errorf("the unique key is missing")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("insert into t (id, a) values (3, 1)"); err == nil || !strings.Contains(err.Error(), "UNIQUE") {
		t.Errorf("the key is not enforced: %v", err)
	}
	db.Close()
	bin := filepath.Join(t.TempDir(), "dmut")
	if out, err := osexec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if out, err := osexec.Command(bin, "down", path, "").CombinedOutput(); err != nil {
		t.Fatalf("down: %v\n%s", err, out)
	}
	if got := sqliteRows(t, path, "select count(*) from sqlite_master where name in ('t', 'u')"); got != "0" {
		t.Errorf("down took the tables back: %q", got)
	}
}
