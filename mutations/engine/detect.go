package engine

import (
	"io"
	"os"
	"regexp"
	"strings"
)

// DialectName names the kind of database an argument stands for.
type DialectName string

const (
	DialectPostgres DialectName = "postgres"
	DialectSQLite   DialectName = "sqlite"
)

// sqliteHeader is how every SQLite database file starts.
const sqliteHeader = "SQLite format 3\x00"

// sqliteExtensions are the file name endings taken as SQLite databases, in lower case.
var sqliteExtensions = []string{".db", ".db3", ".sqlite", ".sqlite3", ".s3db", ".sl3"}

// Files is what DetectDialect needs to know about the file system. A nil function answers
// false, so the zero value looks at no file.
type Files struct {
	// Exists reports whether path is an existing file or directory.
	Exists func(path string) bool
	// HasSQLiteHeader reports whether path is a file that starts with the SQLite header.
	HasSQLiteHeader func(path string) bool
}

// OSFiles looks at the real file system.
var OSFiles = Files{
	Exists:          func(path string) bool { _, err := os.Stat(path); return err == nil },
	HasSQLiteHeader: IsSQLiteFile,
}

// keyValue is one name=value pair of a Postgres connection string: the value is a word with no
// space, or is quoted with single quotes in which \' and \\ are escapes.
const keyValue = `[A-Za-z_][A-Za-z0-9_]*\s*=\s*(?:'(?:\\.|[^'\\])*'|\S+)`

var connectionString = regexp.MustCompile(`^\s*` + keyValue + `(?:\s+` + keyValue + `)*\s*$`)

// DetectDialect says which database arg, as given on the command line, stands for. In order:
//
//  1. postgres:// or postgresql:// is Postgres.
//  2. sqlite:<path> and :memory: are SQLite.
//  3. A name=value connection string, such as "host=x dbname=app.db", that is not an existing
//     file is Postgres. A path that has the same shape needs "./" in front of it, or "sqlite:".
//  4. An existing file for which files.HasSQLiteHeader reports true is SQLite.
//  5. A path ending in .db, .db3, .sqlite, .sqlite3, .s3db or .sl3, in any case, is SQLite.
//  6. Anything else is Postgres.
//
// It touches no file itself: files does.
func DetectDialect(arg string, files Files) DialectName {
	has := func(f func(string) bool) bool { return f != nil && f(arg) }
	switch {
	case strings.HasPrefix(arg, "postgres://"), strings.HasPrefix(arg, "postgresql://"):
		return DialectPostgres
	case strings.HasPrefix(arg, "sqlite:"), arg == ":memory:":
		return DialectSQLite
	case connectionString.MatchString(arg) && !has(files.Exists):
		return DialectPostgres
	case has(files.HasSQLiteHeader):
		return DialectSQLite
	}
	lower := strings.ToLower(arg)
	for _, ext := range sqliteExtensions {
		if strings.HasSuffix(lower, ext) {
			return DialectSQLite
		}
	}
	return DialectPostgres
}

// SQLitePath is the file a SQLite database argument stands for: arg without its sqlite: prefix.
func SQLitePath(arg string) string { return strings.TrimPrefix(arg, "sqlite:") }

// IsSQLiteFile reports whether path is an existing file that starts with the SQLite header.
// A path that cannot be read is not one.
func IsSQLiteFile(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	header := make([]byte, len(sqliteHeader))
	if _, err := io.ReadFull(f, header); err != nil {
		return false
	}
	return string(header) == sqliteHeader
}
