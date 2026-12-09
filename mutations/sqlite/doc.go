// Package sqlite applies dmut mutations to SQLite databases. It is the SQLite counterpart of
// package mutations, and does not depend on pgx.
//
// A run happens on a path, which dmut opens with modernc.org/sqlite, or on a *sql.Conn that
// the caller owns, from any SQLite driver. The mutations come from paths or from an fs.FS, such
// as a go:embed directory, so a program can carry its mutations and upgrade its own database
// when it starts.
//
// SQLite lets a table be dropped under its views, triggers and child tables, which Postgres
// refuses and dmut relies on. After every execution of a plan dmut verifies the database: no new
// foreign key violation, no view or trigger that no longer compiles. A view or trigger may call
// an SQL function that only the program defines; when dmut runs on a path it does not have
// that function and reports the view as broken, so such a program must pass its own connection.
package sqlite
