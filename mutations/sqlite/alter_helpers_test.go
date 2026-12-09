package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/ceymard/dmut/v3/mutations/engine"
)

// lab is a backend in the state of a run that has begun: foreign keys off, a transaction open,
// the baseline taken. Tests run statements through it as a mutation would.
type lab struct {
	t    *testing.T
	ctx  context.Context
	path string
	db   *database
	b    *backend
}

// newLab applies setup to a new database file, then starts a run on it.
func newLab(t *testing.T, setup ...string) *lab {
	t.Helper()
	path := dbPath(t)
	if len(setup) > 0 {
		exec(t, path, setup...)
	}
	return openLab(t, path)
}

// openLab starts a run on the database at path. before runs on the connection first, for what
// can't be done in a transaction, such as attaching a database.
func openLab(t *testing.T, path string, before ...string) *lab {
	t.Helper()
	ctx := context.Background()
	log := engine.NewLog(nil)
	db, err := open(ctx, log, path, engine.Options{Commit: true}, createMissing)
	if err != nil {
		t.Fatal(err)
	}
	l := &lab{t: t, ctx: ctx, path: path, db: db, b: newBackend(db.conn, log)}
	for _, s := range before {
		if _, err := db.conn.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := l.b.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := l.b.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.close)
	return l
}

func (l *lab) close() {
	if l.db == nil {
		return
	}
	_ = l.b.Finish(l.ctx)
	l.db.close()
	l.db = nil
}

// run runs SQL as a statement of a mutation.
func (l *lab) run(text string) error {
	l.t.Helper()
	return l.b.ExecStatement(l.ctx, engine.Location{}, text)
}

func (l *lab) mustRun(text string) {
	l.t.Helper()
	if err := l.run(text); err != nil {
		l.t.Fatalf("%s\n%+v", text, err)
	}
}

// q returns the rows of a query, as query does.
func (l *lab) q(text string) string {
	l.t.Helper()
	return query(l.t, l.db.conn, text)
}

func (l *lab) verify() error { return l.b.Verify(l.ctx) }

// values writes the values of a row so that two rows are equal only if their storage classes and
// their bytes are: a float by its bits, text by its bytes.
func values(row []any) string {
	out := make([]string, len(row))
	for i, v := range row {
		switch x := v.(type) {
		case nil:
			out[i] = "null"
		case int64:
			out[i] = fmt.Sprintf("i%d", x)
		case float64:
			out[i] = fmt.Sprintf("r%016x", math.Float64bits(x))
		case string:
			out[i] = fmt.Sprintf("t%q", x)
		case []byte:
			out[i] = fmt.Sprintf("b%x", x)
		default:
			out[i] = fmt.Sprintf("?%T", v)
		}
	}
	return strings.Join(out, ",")
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// lines runs a query and writes each row with values.
func lines(t *testing.T, q queryer, text string) []string {
	t.Helper()
	rows, err := q.QueryContext(context.Background(), text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		row, err := scanAny(rows)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		out = append(out, values(row))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return out
}

// rowsOf lists the rows of a table of main with their rowid when it has one, and the storage
// class of each value, in the order of the rowid.
func rowsOf(t *testing.T, q queryer, table string) []string {
	t.Helper()
	alias := ""
	for _, name := range []string{"rowid", "_rowid_", "oid"} {
		taken := false
		for _, c := range lines(t, q, "select name from pragma_table_xinfo("+quoteLiteral(table)+", 'main')") {
			taken = taken || strings.EqualFold(c, "t"+`"`+name+`"`)
		}
		if !taken {
			alias = name
			break
		}
	}
	text := "select * from main." + quote(table)
	if alias != "" {
		text = "select " + alias + ", * from main." + quote(table) + " order by " + alias
		if rows, err := q.QueryContext(context.Background(), text); err != nil {
			text = "select * from main." + quote(table)
		} else {
			rows.Close()
		}
	}
	return lines(t, q, text)
}

func quoteLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// catalog describes the objects of every schema, but the ones that belong to the tables that
// leave names, whose definition is expected to change.
func catalog(t *testing.T, q queryer, leave ...string) []string {
	t.Helper()
	var out []string
	for _, schema := range []string{"main", "temp"} {
		text := "select type, name, tbl_name, sql from " + schema + ".sqlite_schema"
		if len(leave) > 0 {
			var quoted []string
			for _, n := range leave {
				quoted = append(quoted, "'"+strings.ReplaceAll(n, "'", "''")+"'")
			}
			text += " where tbl_name not in (" + strings.Join(quoted, ", ") + ")"
		}
		for _, row := range lines(t, q, text+" order by name") {
			out = append(out, schema+" "+row)
		}
	}
	return out
}

// pragmas describes one table to the pragmas: columns, foreign keys and indexes.
func pragmas(t *testing.T, q queryer, table string) []string {
	t.Helper()
	var out []string
	out = append(out, lines(t, q, "pragma main.table_xinfo("+quote(table)+")")...)
	out = append(out, lines(t, q, "pragma main.foreign_key_list("+quote(table)+")")...)
	for _, ix := range lines(t, q, "pragma main.index_list("+quote(table)+")") {
		out = append(out, ix)
	}
	return out
}

// tableNames lists the tables of main that are not SQLite's own.
func tableNames(t *testing.T, q queryer) []string {
	t.Helper()
	var out []string
	rows, err := q.QueryContext(context.Background(), "select name from main.sqlite_schema where type = 'table' and name not like 'sqlite_%' and name not like '\\_\\_dmut%' escape '\\' order by name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

// everything lists the rows of every table, and the sequences, plus the schema of every object.
func everything(t *testing.T, q queryer) []string {
	t.Helper()
	var out []string
	for _, n := range tableNames(t, q) {
		for _, r := range rowsOf(t, q, n) {
			out = append(out, n+": "+r)
		}
		for _, p := range pragmas(t, q, n) {
			out = append(out, n+" pragma: "+p)
		}
	}
	return append(append(out, sequences(t, q)...), catalog(t, q)...)
}

// sameLines fails with the lines that differ.
func sameLines(t *testing.T, what string, before, after []string) {
	t.Helper()
	if strings.Join(before, "\n") == strings.Join(after, "\n") {
		return
	}
	seen := map[string]int{}
	for _, l := range before {
		seen[l]++
	}
	var added, removed []string
	for _, l := range after {
		if seen[l] > 0 {
			seen[l]--
		} else {
			added = append(added, l)
		}
	}
	for _, l := range before {
		if seen[l] > 0 {
			seen[l]--
			removed = append(removed, l)
		}
	}
	if len(added) > 8 {
		added = append(added[:8], "...")
	}
	if len(removed) > 8 {
		removed = append(removed[:8], "...")
	}
	t.Errorf("%s changed.\nnow:\n  %s\nbefore:\n  %s", what, strings.Join(added, "\n  "), strings.Join(removed, "\n  "))
}

// sequences lists the AUTOINCREMENT counters, none if no table ever had one.
func sequences(t *testing.T, q queryer) []string {
	t.Helper()
	if len(lines(t, q, "select 1 from main.sqlite_schema where name = 'sqlite_sequence'")) == 0 {
		return nil
	}
	return lines(t, q, "select * from main.sqlite_sequence order by name, seq")
}

func optionsForTest() engine.Options { return engine.Options{Commit: true} }

func locationForTest() engine.Location { return engine.Location{} }
