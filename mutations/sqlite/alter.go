package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// alterTable runs an ALTER TABLE that SQLite can't do as written, in the order written: native
// actions one by one, each run of emulated ones with one copy of the table.
func (b *backend) alterTable(ctx context.Context, at *model.AlterTable) error {
	return b.savepointed(ctx, "dmut_alter", func() error {
		var ed *model.TableEditor
		var info *tableInfo
		flush := func() error {
			cur := ed
			ed = nil
			if cur == nil || !cur.Changed() {
				return nil
			}
			return b.copyTable(ctx, at, info, cur)
		}
		for _, a := range at.Actions {
			route := model.RouteNative
			if a.NeedsTable() {
				if ed == nil {
					var err error
					if ed, info, err = b.openEditor(ctx, at); err != nil {
						// SQLite refuses to drop a unique constraint, so leaving it the others is safe.
						if !(a.Kind == model.AlterDropConstraint && !a.IfExists && isUnreadable(err)) {
							return err
						}
						ed = nil
					}
				}
				if ed != nil {
					var err error
					if route, err = ed.Route(a); err != nil {
						return err
					}
				}
			}
			switch route {
			case model.RouteSkip:
				b.logger.Debug("nothing to do", "action", a.Text)
			case model.RouteCopy:
				if err := ed.Apply(a); err != nil {
					return err
				}
			default:
				if err := flush(); err != nil {
					return err
				}
				if err := b.exec(ctx, "alter table "+at.TableText+" "+a.Native); err != nil {
					return err
				}
			}
		}
		return flush()
	})
}

// isUnreadable says whether err is a table that dmut can't edit, as opposed to a failure of the database.
func isUnreadable(err error) bool {
	o, ok := oops.AsOops(err)
	return ok && (o.Code() == "unreadable_table" || o.Code() == "unsupported_target")
}

// savepointed runs fn in a savepoint that is undone if fn fails, so that a statement of several
// actions is all or nothing.
func (b *backend) savepointed(ctx context.Context, name string, fn func() error) error {
	if err := b.SavePoint(ctx, name); err != nil {
		return err
	}
	if err := fn(); err != nil {
		cleanup, cancel := engine.CleanupContext(ctx)
		defer cancel()
		_ = b.RollbackToSavepoint(cleanup, name)
		_ = b.ReleaseSavepoint(cleanup, name)
		return err
	}
	return b.ReleaseSavepoint(ctx, name)
}

// tableInfo is a table of the main schema as it is before it is copied.
type tableInfo struct {
	name string
	// columns are the rows of table_xinfo, in order.
	columns []column
}

// column is a row of pragma table_xinfo.
type column struct {
	name, typ   string
	notNull, pk int64
	dflt        sql.NullString
	hidden      int64
}

// openEditor reads the table an ALTER TABLE is about and starts editing its definition.
// Tables outside the main schema are refused.
func (b *backend) openEditor(ctx context.Context, at *model.AlterTable) (*model.TableEditor, *tableInfo, error) {
	info, text, err := b.readTable(ctx, at)
	if err != nil {
		return nil, nil, err
	}
	ed, err := model.NewTableEditor(text)
	if err != nil {
		return nil, nil, err
	}
	// The columns that dmut read in the text must be the ones SQLite has, in the same order.
	var names []string
	for _, c := range ed.Def().Columns() {
		names = append(names, c.Name)
	}
	var have []string
	for _, c := range info.columns {
		have = append(have, c.name)
	}
	if !slices.Equal(names, have) {
		return nil, nil, oops.In("sqlite").Code("unreadable_table").With("columns_read", names).With("columns", have).
			Errorf("dmut can't read the definition of table %s with certainty: it reads the columns %v and SQLite has %v", quote(info.name), names, have)
	}
	return ed, info, nil
}

// readTable finds the table of the main schema and its CREATE TABLE text.
func (b *backend) readTable(ctx context.Context, at *model.AlterTable) (*tableInfo, string, error) {
	target := at.Table
	switch {
	case at.Schema != "" && !model.SameName(at.Schema, "main"):
		return nil, "", oops.In("sqlite").Code("unsupported_target").With("alter", at.Text).
			Errorf("%s is in the schema %s: dmut only copies the tables of the main schema, and SQLite does not do this alter", quote(target), quote(at.Schema))
	case at.Schema == "":
		// SQLite looks in the temp schema first, so an unqualified name would mean that table.
		var shadow string
		err := b.conn.QueryRowContext(ctx, `select name from sqlite_temp_schema where name = ? collate nocase and type in ('table', 'view')`, target).Scan(&shadow)
		if err == nil {
			return nil, "", oops.In("sqlite").Code("unsupported_target").With("alter", at.Text).
				Errorf("the name %s is a temp table or view, which SQLite takes first, and dmut does not copy it: write main.%s for the table of the main schema", quote(target), quote(target))
		} else if err != sql.ErrNoRows {
			return nil, "", wrapError(err, "sqlite_temp_schema")
		}
	}
	info := &tableInfo{}
	var kind string
	var text sql.NullString
	const query = `select type, name, sql from main.sqlite_schema where name = ? collate nocase and type in ('table', 'view')`
	b.logger.Debug("sql", "sql", query)
	switch err := b.conn.QueryRowContext(ctx, query, target).Scan(&kind, &info.name, &text); {
	case err == sql.ErrNoRows:
		return nil, "", oops.In("sqlite").Code("no_such_table").With("alter", at.Text).Errorf("no such table: %s", quote(target))
	case err != nil:
		return nil, "", wrapError(err, query)
	case kind != "table":
		return nil, "", oops.In("sqlite").Code("unsupported_target").With("alter", at.Text).Errorf("%s is a view, not a table", quote(info.name))
	case !text.Valid || strings.HasPrefix(strings.ToLower(info.name), "sqlite_"):
		return nil, "", oops.In("sqlite").Code("unsupported_target").With("alter", at.Text).Errorf("%s is a table of SQLite itself and may not be altered", quote(info.name))
	}
	var err error
	if info.columns, err = b.columnsOf(ctx, info.name); err != nil {
		return nil, "", err
	}
	return info, text.String, nil
}

// columnsOf reads pragma table_xinfo of a table of the main schema.
func (b *backend) columnsOf(ctx context.Context, table string) ([]column, error) {
	var out []column
	err := b.each(ctx, "pragma main.table_xinfo("+quote(table)+")", func(rows *sql.Rows) error {
		var c column
		var cid int64
		if err := rows.Scan(&cid, &c.name, &c.typ, &c.notNull, &c.dflt, &c.pk, &c.hidden); err != nil {
			return err
		}
		out = append(out, c)
		return nil
	})
	return out, err
}

// copyTable makes the table what the editor says, by copying the rows aside, dropping the
// table, creating it again and copying the rows back. The caller's savepoint undoes a failure.
func (b *backend) copyTable(ctx context.Context, at *model.AlterTable, info *tableInfo, ed *model.TableEditor) error {
	fail := func(err error, format string, args ...any) error {
		return oops.In("sqlite").With("alter", at.Text).With("table", info.name).Wrapf(err, "%s: "+format, append([]any{at.Text}, args...)...)
	}
	restore, err := b.normalizePragmas(ctx)
	if err != nil {
		return fail(err, "could not set the SQLite settings that the copy needs")
	}
	defer restore()

	snap, err := b.snapshotTable(ctx, info, ed)
	if err != nil {
		return fail(err, "could not read table %s", quote(info.name))
	}
	b.logger.Info("copying the table to alter it", "table", info.name, "rows", snap.count, "alter", at.Text)

	tmp, err := b.freeTempName(ctx)
	if err != nil {
		return err
	}
	main := "main." + quote(info.name)
	cols := ed.CopyColumns()
	var temp, selects, targets []string
	if snap.rowid != "" {
		temp, selects, targets = append(temp, quote("rowid")), append(selects, snap.rowid), append(targets, snap.rowid)
	}
	for i, c := range cols {
		temp = append(temp, quote(fmt.Sprintf("c%d", i)))
		if c.Using != "" {
			selects = append(selects, "("+c.Using+")")
		} else {
			selects = append(selects, quote(c.Name))
		}
		targets = append(targets, quote(c.Name))
	}
	statements := []string{
		"create temp table " + quote(tmp) + " (" + strings.Join(temp, ", ") + ")",
		"insert into temp." + quote(tmp) + " select " + strings.Join(selects, ", ") + " from " + main,
	}
	for _, s := range statements {
		if err := b.exec(ctx, s); err != nil {
			return fail(err, "could not copy the rows of table %s", quote(info.name))
		}
	}
	if err := b.expectCount(ctx, "temp."+quote(tmp), snap.count); err != nil {
		return fail(err, "the copy of the rows of table %s is not complete", quote(info.name))
	}

	create := ed.SQL()
	if def := ed.Def(); def.Schema == "" {
		create = create[:def.NameStart] + "main." + create[def.NameStart:]
	}
	for _, s := range []string{"drop table " + main, create} {
		if err := b.exec(ctx, s); err != nil {
			return fail(err, "could not make table %s with its new definition", quote(info.name))
		}
	}
	back := "insert or abort into " + main + " (" + strings.Join(targets, ", ") + ") select " +
		strings.Join(temp, ", ") + " from temp." + quote(tmp)
	if err := b.exec(ctx, back); err != nil {
		return fail(err, "the rows of table %s do not fit the table as it should become", quote(info.name))
	}
	if err := b.expectCount(ctx, main, snap.count); err != nil {
		return fail(err, "rows of table %s were lost, which is why the change is refused", quote(info.name))
	}
	if err := b.exec(ctx, "drop table temp."+quote(tmp)); err != nil {
		return err
	}
	if err := b.recreate(ctx, info, snap); err != nil {
		return fail(err, "could not put back what belongs to table %s", quote(info.name))
	}
	return b.compareSchema(ctx, at, info, snap, ed)
}

// expectCount fails unless a table has exactly n rows.
func (b *backend) expectCount(ctx context.Context, table string, n int64) error {
	got, err := b.count(ctx, table)
	if err != nil {
		return err
	}
	if got != n {
		return oops.In("sqlite").Errorf("it has %d rows and should have %d", got, n)
	}
	return nil
}

func (b *backend) count(ctx context.Context, table string) (int64, error) {
	query := "select count(*) from " + table
	b.logger.Debug("sql", "sql", query)
	var n int64
	if err := b.conn.QueryRowContext(ctx, query).Scan(&n); err != nil {
		return 0, wrapError(err, query)
	}
	return n, nil
}

// freeTempName is a name that no table of the temp schema has.
func (b *backend) freeTempName(ctx context.Context) (string, error) {
	for i := 0; ; i++ {
		name := fmt.Sprintf("dmut_copy_%d", i)
		var found string
		err := b.conn.QueryRowContext(ctx, `select name from sqlite_temp_schema where name = ? collate nocase`, name).Scan(&found)
		switch {
		case err == sql.ErrNoRows:
			return name, nil
		case err != nil:
			return "", wrapError(err, "sqlite_temp_schema")
		}
	}
}

// normalizePragmas fixes the settings that change what a copy does, and returns what puts them
// back. Foreign keys must already be off, as dmut leaves them.
func (b *backend) normalizePragmas(ctx context.Context) (restore func(), err error) {
	if on, ok, err := b.pragma(ctx, "foreign_keys"); err != nil {
		return nil, err
	} else if ok && on != 0 {
		return nil, oops.In("sqlite").Errorf("foreign keys are on, and dmut can't copy a table with them on: it would delete the rows of the tables that point to it")
	}
	type saved struct {
		name string
		was  int
	}
	var undo []saved
	restore = func() {
		cleanup, cancel := engine.CleanupContext(ctx)
		defer cancel()
		for i := len(undo) - 1; i >= 0; i-- {
			if err := b.exec(cleanup, fmt.Sprintf("pragma %s=%d", undo[i].name, undo[i].was)); err != nil {
				b.logger.Warn("could not put back a setting of the connection", "pragma", undo[i].name, "error", err)
			}
		}
	}
	for _, p := range []struct {
		name string
		want int
	}{{"ignore_check_constraints", 0}, {"trusted_schema", 1}, {"recursive_triggers", 0}} {
		was, ok, err := b.pragma(ctx, p.name)
		if err != nil {
			restore()
			return nil, err
		}
		if !ok || was == p.want {
			continue
		}
		undo = append(undo, saved{p.name, was})
		if err := b.exec(ctx, fmt.Sprintf("pragma %s=%d", p.name, p.want)); err != nil {
			restore()
			return nil, err
		}
	}
	// case_sensitive_like can't be read: LIKE says which it is.
	var insensitive bool
	if err := b.conn.QueryRowContext(ctx, `select 'a' like 'A'`).Scan(&insensitive); err != nil {
		restore()
		return nil, wrapError(err, "select 'a' like 'A'")
	}
	if !insensitive {
		undo = append(undo, saved{"case_sensitive_like", 1})
		if err := b.exec(ctx, "pragma case_sensitive_like=0"); err != nil {
			restore()
			return nil, err
		}
	}
	return restore, nil
}

// tableSnapshot is what a table has that its CREATE TABLE does not carry, and what it looks like.
type tableSnapshot struct {
	count int64
	// rowid is the name that reaches the rowid of a table that has an implicit one, or empty.
	rowid string
	// objects are the statements that make its indexes and its triggers again.
	indexes, triggers, tempTriggers []string
	// sequence is the row of sqlite_sequence, when the table has one.
	sequence    int64
	hasSequence bool
	before      *fingerprint
}

func (b *backend) snapshotTable(ctx context.Context, info *tableInfo, ed *model.TableEditor) (*tableSnapshot, error) {
	s := &tableSnapshot{}
	var err error
	if s.count, err = b.count(ctx, "main."+quote(info.name)); err != nil {
		return nil, err
	}
	if s.before, err = b.fingerprint(ctx, info.name); err != nil {
		return nil, err
	}
	if s.rowid, err = b.rowidName(ctx, info, ed.Old()); err != nil {
		return nil, err
	}
	if s.sequence, s.hasSequence, err = b.readSequence(ctx, info.name); err != nil {
		return nil, err
	}
	collect := func(query string, into *[]string, fn func(string) (string, error)) error {
		return b.each(ctx, query, func(rows *sql.Rows) error {
			var text string
			if err := rows.Scan(&text); err != nil {
				return err
			}
			text, err := fn(text)
			if text != "" {
				*into = append(*into, text)
			}
			return err
		}, info.name)
	}
	qualify := func(text string) (string, error) { return model.QualifyObject(text, "main") }
	const objects = `select sql from %s.sqlite_schema where type = '%s' and tbl_name = ? collate nocase and sql is not null order by rowid`
	if err := collect(fmt.Sprintf(objects, "main", "index"), &s.indexes, qualify); err != nil {
		return nil, err
	}
	if err := collect(fmt.Sprintf(objects, "main", "trigger"), &s.triggers, qualify); err != nil {
		return nil, err
	}
	return s, b.tempTriggers(ctx, info, s, collect, fmt.Sprintf(objects, "temp", "trigger"))
}

// tempTriggers finds the temp triggers on the table of main, which SQLite drops with it and
// which are made again as temp triggers.
func (b *backend) tempTriggers(ctx context.Context, info *tableInfo, s *tableSnapshot, collect func(string, *[]string, func(string) (string, error)) error, query string) error {
	var shadow string
	err := b.conn.QueryRowContext(ctx, `select name from sqlite_temp_schema where name = ? collate nocase and type in ('table', 'view')`, info.name).Scan(&shadow)
	if err != nil && err != sql.ErrNoRows {
		return wrapError(err, "sqlite_temp_schema")
	}
	shadowed := err == nil
	return collect(query, &s.tempTriggers, func(text string) (string, error) {
		schema, table, _, _, err := model.TriggerTable(text)
		if err != nil {
			return "", err
		}
		if !model.SameName(table, info.name) || (schema == "" && shadowed) || (schema != "" && !model.SameName(schema, "main")) {
			return "", nil
		}
		return model.TempTriggerSQL(text)
	})
}

// rowidName is the name that reaches the rowid of the table, or empty when a copied key
// identifies the rows. A table whose columns hide all three names is refused.
func (b *backend) rowidName(ctx context.Context, info *tableInfo, def *model.TableDef) (string, error) {
	if def.WithoutRowid {
		return "", nil
	}
	pk := 0
	for _, c := range info.columns {
		if c.pk > 0 {
			pk++
		}
	}
	// A primary key that is not the rowid has an index of its own, origin pk.
	autoindex := false
	err := b.each(ctx, "pragma main.index_list("+quote(info.name)+")", func(rows *sql.Rows) error {
		values, err := scanAny(rows)
		if err != nil {
			return err
		}
		if origin, _ := values[3].(string); origin == "pk" {
			autoindex = true
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if pk == 1 && !autoindex {
		return "", nil
	}
	for _, name := range []string{"rowid", "_rowid_", "oid"} {
		if !slices.ContainsFunc(info.columns, func(c column) bool { return model.SameName(c.name, name) }) {
			return name, nil
		}
	}
	return "", oops.In("sqlite").Code("hidden_rowid").
		Errorf("table %s has columns named rowid, _rowid_ and oid, which hide its rowids: they can't be read, so they can't be kept, and dmut does not copy a table without them", quote(info.name))
}

// recreate makes what belongs to the table again: its indexes, the row of sqlite_sequence and,
// last, so that the copy did not fire them, its triggers.
func (b *backend) recreate(ctx context.Context, info *tableInfo, s *tableSnapshot) error {
	for _, text := range s.indexes {
		if err := b.exec(ctx, text); err != nil {
			return err
		}
	}
	if err := b.restoreSequence(ctx, info, s); err != nil {
		return err
	}
	for _, text := range append(slices.Clone(s.triggers), s.tempTriggers...) {
		if err := b.exec(ctx, text); err != nil {
			return err
		}
	}
	return nil
}
