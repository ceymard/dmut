package engine

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDetectDialect(t *testing.T) {
	existing := map[string]bool{"data/app": true, "a=b.db": true, "dir=1/x": true, "k=v": true, "k2=v": true}
	files := Files{
		Exists:          func(path string) bool { return existing[path] },
		HasSQLiteHeader: func(path string) bool { return path == "data/app" || path == "dir=1/x" || path == "k2=v" },
	}
	for arg, want := range map[string]DialectName{
		"postgres://u:p@h/db":              DialectPostgres,
		"postgresql://h/db":                DialectPostgres,
		"postgres://h/app.db":              DialectPostgres, // a URI wins over what its path ends with
		"sqlite:app":                       DialectSQLite,
		"sqlite:/tmp/x.db":                 DialectSQLite,
		"sqlite:a=b.db":                    DialectSQLite,
		":memory:":                         DialectSQLite,
		"data/app":                         DialectSQLite, // by its header
		"app.db":                           DialectSQLite,
		"a/b/APP.DB3":                      DialectSQLite,
		"x.SQLite":                         DialectSQLite,
		"x.sqlite3":                        DialectSQLite,
		"x.s3db":                           DialectSQLite,
		"x.sl3":                            DialectSQLite,
		"host=localhost dbname=app":        DialectPostgres,
		"data/other":                       DialectPostgres,
		"app.db.bak":                       DialectPostgres,
		"":                                 DialectPostgres,
		"user=a password=b dbname=db.name": DialectPostgres,

		// A name=value string that is not a file is a connection string, whatever it ends with.
		"host=x dbname=app.db":      DialectPostgres,
		"dbname=app.db":             DialectPostgres,
		"dbname = app.db":           DialectPostgres,
		"host=x dbname='my app.db'": DialectPostgres,
		"a=b.db":                    DialectSQLite, // it exists: rules 4 and 5
		"dir=1/x":                   DialectSQLite, // it exists and has the header
		"k=v":                       DialectPostgres,
		"k2=v":                      DialectSQLite,
		// Paths that contain = without being a connection string.
		"./a=b.db":        DialectSQLite,
		"dir/a=b.db":      DialectSQLite,
		"/tmp/dir=1/x.db": DialectSQLite,
		"my dir/a=b.db":   DialectSQLite,
		"a=b.db.bak":      DialectPostgres,
		"./a=b":           DialectPostgres,
	} {
		if got := DetectDialect(arg, files); got != want {
			t.Errorf("%q: got %s, want %s", arg, got, want)
		}
	}
	if got := DetectDialect("data/app", Files{}); got != DialectPostgres {
		t.Errorf("without a header check a file with no known ending is Postgres, got %s", got)
	}
	if got := SQLitePath("sqlite:x/y.db"); got != "x/y.db" {
		t.Errorf("got %q", got)
	}
}

func TestIsSQLiteFile(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, content []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, content, 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	good := write("good", append([]byte("SQLite format 3\x00"), make([]byte, 100)...))
	short := write("short", []byte("SQLite format 3"))
	other := write("other", []byte("this is not a database at all"))
	for path, want := range map[string]bool{
		good: true, short: false, other: false, dir: false, filepath.Join(dir, "missing"): false,
	} {
		if got := IsSQLiteFile(path); got != want {
			t.Errorf("%s: got %v, want %v", path, got, want)
		}
	}
	if got := DetectDialect(good, OSFiles); got != DialectSQLite {
		t.Errorf("a file with the header is SQLite whatever its name, got %s", got)
	}
}

func TestDetectDialectOnRealFiles(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.WriteFile("a=b.db", append([]byte("SQLite format 3\x00"), make([]byte, 100)...), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("host=x", []byte("not a database"), 0o644); err != nil {
		t.Fatal(err)
	}
	for arg, want := range map[string]DialectName{
		"a=b.db":                     DialectSQLite,   // an existing file is not a connection string
		"c=d.db":                     DialectPostgres, // a missing one with that shape is
		"./c=d.db":                   DialectSQLite,
		filepath.Join(dir, "c=d.db"): DialectSQLite,
		"host=x":                     DialectPostgres, // an existing file that is not a database, with no known ending
	} {
		if got := DetectDialect(arg, OSFiles); got != want {
			t.Errorf("%q: got %s, want %s", arg, got, want)
		}
	}
}
