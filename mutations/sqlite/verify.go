package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// snapshot is what is wrong with the database at one moment, keyed so snapshots compare.
// SQLite lets a table drop under its views and children, so dmut verifies after each execution.
type snapshot struct {
	// violations counts foreign key violations by child, row, parent and columns, not constraint position.
	violations map[string]*violation
	// broken holds views and triggers that don't compile, and failed foreign key checks.
	broken map[string]string
}

type violation struct {
	count int
	text  string
}

// problems lists what is wrong, in a stable order.
func (s *snapshot) problems() []string {
	var out []string
	for _, key := range slices.Sorted(maps.Keys(s.violations)) {
		out = append(out, s.violations[key].text)
	}
	for _, key := range slices.Sorted(maps.Keys(s.broken)) {
		out = append(out, s.broken[key])
	}
	return out
}

// Verify fails if the database has a problem that the baseline of Begin did not have.
func (b *backend) Verify(ctx context.Context) error {
	now, err := b.snapshot(ctx)
	if err != nil {
		return err
	}
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(now.violations)) {
		v := now.violations[key]
		if before := b.baseline.violations[key]; before == nil || v.count > before.count {
			problems = append(problems, v.text)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(now.broken)) {
		// A problem that was there with another message is a new one.
		if before, known := b.baseline.broken[key]; !known || before != now.broken[key] {
			problems = append(problems, now.broken[key])
		}
	}
	if len(problems) == 0 {
		return nil
	}
	const shown = 10
	list := problems
	if len(list) > shown {
		list = append(list[:shown:shown], fmt.Sprintf("and %d more", len(problems)-shown))
	}
	return oops.In("sqlite").Code("verification").With("problems", problems).
		Errorf("the change leaves the database broken: %s", strings.Join(list, " ; "))
}

// snapshot looks at the whole database.
func (b *backend) snapshot(ctx context.Context) (*snapshot, error) {
	s := &snapshot{violations: map[string]*violation{}, broken: map[string]string{}}
	if err := b.checkForeignKeys(ctx, s); err != nil {
		return nil, err
	}
	if err := b.checkViewsAndTriggers(ctx, s); err != nil {
		return nil, err
	}
	return s, nil
}

// checkForeignKeys runs foreign_key_check on each table that has foreign keys, one at a time,
// so that a key SQLite can't check does not hide the violations of the others.
func (b *backend) checkForeignKeys(ctx context.Context, s *snapshot) error {
	const list = `select name from sqlite_master where type = 'table' and exists (select 1 from pragma_foreign_key_list(sqlite_master.name))
		union select name from sqlite_temp_master where type = 'table' and exists (select 1 from pragma_foreign_key_list(sqlite_temp_master.name))`
	var tables []string
	err := b.each(ctx, list, func(rows *sql.Rows) error {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		tables = append(tables, name)
		return nil
	})
	if err != nil {
		return err
	}
	for _, table := range tables {
		if err := b.checkTableForeignKeys(ctx, s, table); err != nil {
			return err
		}
	}
	return nil
}

func (b *backend) checkTableForeignKeys(ctx context.Context, s *snapshot, table string) error {
	type row struct {
		parent string
		rowid  sql.NullInt64
		fk     int
	}
	var rows []row
	query := "pragma foreign_key_check(" + quote(table) + ")"
	b.logger.Debug("sql", "sql", query)
	res, err := b.conn.QueryContext(ctx, query)
	if err == nil {
		for res.Next() {
			var r row
			var child string
			if err = res.Scan(&child, &r.rowid, &r.parent, &r.fk); err != nil {
				break
			}
			rows = append(rows, r)
		}
		if err == nil {
			err = res.Err()
		}
		res.Close()
	}
	if err != nil {
		if ctx.Err() != nil {
			return wrapError(err, query)
		}
		// The check itself failed, with a foreign key mismatch for instance: that is a problem too.
		s.broken["fkcheck:"+table] = fmt.Sprintf("the foreign key check of table %s fails: %s", quote(table), err)
	}
	if len(rows) == 0 {
		return nil
	}

	columns, err := b.foreignKeyColumns(ctx, table)
	if err != nil {
		return err
	}
	for _, r := range rows {
		cols := columns[r.fk]
		key := fmt.Sprintf("%s\x00%s\x00%s\x00%v", table, r.parent, cols, r.rowid)
		v := s.violations[key]
		if v == nil {
			where := "a row"
			if r.rowid.Valid {
				where = fmt.Sprintf("the row %d", r.rowid.Int64)
			}
			v = &violation{text: fmt.Sprintf("%s of table %s has no parent in table %s (columns %s)", where, quote(table), quote(r.parent), cols)}
			s.violations[key] = v
		}
		v.count++
	}
	return nil
}

// foreignKeyColumns maps the id of each foreign key of a table to its columns, in order.
func (b *backend) foreignKeyColumns(ctx context.Context, table string) (map[int]string, error) {
	query := "pragma foreign_key_list(" + quote(table) + ")"
	b.logger.Debug("sql", "sql", query)
	res, err := b.conn.QueryContext(ctx, query)
	if err != nil {
		return nil, wrapError(err, query)
	}
	defer res.Close()
	cols := map[int][]string{}
	for res.Next() {
		// id, seq, table, from, to, ...
		values, err := scanAny(res)
		if err != nil {
			return nil, wrapError(err, query)
		}
		id, _ := values[0].(int64)
		from, _ := values[3].(string)
		cols[int(id)] = append(cols[int(id)], from)
	}
	if err := res.Err(); err != nil {
		return nil, wrapError(err, query)
	}
	out := make(map[int]string, len(cols))
	for id, list := range cols {
		out[id] = strings.Join(list, ", ")
	}
	return out, nil
}

// object is a view or a trigger as the schema lists it.
type object struct {
	kind, schema, name, table, sql string
}

// objects lists the views and triggers of the main and temp schemas.
func (b *backend) objects(ctx context.Context) ([]object, error) {
	const query = `select type, 'main', name, tbl_name, sql from sqlite_master where type in ('view', 'trigger')
		union all select type, 'temp', name, tbl_name, sql from sqlite_temp_master where type in ('view', 'trigger') order by 1, 3`
	b.logger.Debug("sql", "sql", query)
	res, err := b.conn.QueryContext(ctx, query)
	if err != nil {
		return nil, wrapError(err, query)
	}
	defer res.Close()
	var out []object
	for res.Next() {
		var o object
		var text sql.NullString
		if err := res.Scan(&o.kind, &o.schema, &o.name, &o.table, &text); err != nil {
			return nil, wrapError(err, query)
		}
		o.sql = text.String
		out = append(out, o)
	}
	return out, wrapError(res.Err(), query)
}

// checkViewsAndTriggers has SQLite compile what uses each view and each table that has
// triggers. explain compiles a statement, and the triggers it would fire, without running anything.
func (b *backend) checkViewsAndTriggers(ctx context.Context, s *snapshot) error {
	objs, err := b.objects(ctx)
	if err != nil {
		return err
	}
	events := map[string]map[string][]object{}
	var tables []string
	for _, o := range objs {
		switch o.kind {
		case "view":
			if err := b.explain(ctx, s, "view:"+o.name, fmt.Sprintf("view %s is broken", quote(o.name)), "select * from "+quote(o.name)); err != nil {
				return err
			}
		case "trigger":
			if events[o.table] == nil {
				events[o.table] = map[string][]object{}
				tables = append(tables, o.table)
			}
			for _, e := range triggerEvents(o.sql) {
				events[o.table][e] = append(events[o.table][e], o)
			}
		}
	}
	for _, table := range tables {
		for _, event := range []string{"insert", "update", "delete"} {
			if len(events[table][event]) == 0 {
				continue
			}
			if err := b.checkTriggers(ctx, s, table, event, events[table], events[table][event]); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkTriggers compiles the statement of an event on a table. When it fails, each trigger is
// compiled alone, so that one broken trigger does not hide another.
func (b *backend) checkTriggers(ctx context.Context, s *snapshot, table, event string, all map[string][]object, firing []object) error {
	text, err := b.eventStatement(ctx, table, event)
	if err != nil || text == "" {
		return err
	}
	problem, err := b.compile(ctx, text)
	if err != nil || problem == nil {
		return err
	}
	label := func(o object) string {
		return fmt.Sprintf("a trigger on %s that fires on %s is broken (trigger %s)", quote(table), event, quote(o.name))
	}
	found := false
	for _, o := range firing {
		problem, err := b.compileAlone(ctx, text, o, all)
		if err != nil {
			return err
		}
		if problem != nil {
			found = true
			s.broken["trigger:"+table+":"+event+":"+o.name] = label(o) + ": " + problem.Error()
		}
	}
	if !found {
		// Alone, none fails: what is wrong is not one trigger, so say what SQLite said.
		s.broken["trigger:"+table+":"+event] = fmt.Sprintf("a trigger on %s that fires on %s is broken: %s", quote(table), event, problem)
	}
	return nil
}

// compileAlone compiles text with the triggers of its table other than keep dropped. The drops
// are undone, which is why the savepoint exists.
func (b *backend) compileAlone(ctx context.Context, text string, keep object, all map[string][]object) (problem, err error) {
	const name = "dmut_verify"
	if err := b.SavePoint(ctx, name); err != nil {
		return nil, err
	}
	defer func() {
		cleanup, cancel := engine.CleanupContext(ctx)
		defer cancel()
		_ = b.RollbackToSavepoint(cleanup, name)
		if rerr := b.ReleaseSavepoint(cleanup, name); err == nil {
			err = rerr
		}
	}()
	dropped := map[string]bool{}
	for _, objs := range all {
		for _, o := range objs {
			if o.name == keep.name && o.schema == keep.schema || dropped[o.schema+"."+o.name] {
				continue
			}
			dropped[o.schema+"."+o.name] = true
			if err := b.exec(ctx, "drop trigger "+quote(o.schema)+"."+quote(o.name)); err != nil {
				return nil, err
			}
		}
	}
	return b.compile(ctx, text)
}

// compile has SQLite compile text, and says why it can't. err is only set when the context ended.
func (b *backend) compile(ctx context.Context, text string) (problem, err error) {
	query := "explain " + text
	b.logger.Debug("sql", "sql", query)
	res, err := b.conn.QueryContext(ctx, query)
	if err == nil {
		err = res.Close()
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, wrapError(err, query)
		}
		return err, nil
	}
	return nil, nil
}

// explain compiles text. A statement that does not compile is recorded as a problem under key,
// unless the failure is the cancellation of ctx.
func (b *backend) explain(ctx context.Context, s *snapshot, key, label, text string) error {
	problem, err := b.compile(ctx, text)
	if problem != nil {
		s.broken[key] = label + ": " + problem.Error()
	}
	return err
}

// eventStatement is a statement of the kind a trigger fires on. An update names every writable
// column, so that the triggers that fire on "update of" one of them are compiled as well.
func (b *backend) eventStatement(ctx context.Context, table, event string) (string, error) {
	switch event {
	case "delete":
		return "delete from " + quote(table), nil
	case "insert":
		return "insert into " + quote(table) + " default values", nil
	}
	query := "pragma table_xinfo(" + quote(table) + ")"
	b.logger.Debug("sql", "sql", query)
	res, err := b.conn.QueryContext(ctx, query)
	if err != nil {
		return "", wrapError(err, query)
	}
	defer res.Close()
	var sets []string
	for res.Next() {
		// cid, name, type, notnull, dflt_value, pk, hidden
		values, err := scanAny(res)
		if err != nil {
			return "", wrapError(err, query)
		}
		name, _ := values[1].(string)
		// Hidden is 0 for a column that can be written, and 1 to 3 for a hidden or generated one.
		if hidden, _ := values[len(values)-1].(int64); len(values) >= 7 && hidden != 0 {
			continue
		}
		sets = append(sets, quote(name)+" = "+quote(name))
	}
	if err := res.Err(); err != nil {
		return "", wrapError(err, query)
	}
	if len(sets) == 0 {
		return "", nil
	}
	return "update " + quote(table) + " set " + strings.Join(sets, ", "), nil
}

// triggerEvents reads which events a trigger is for from its CREATE TRIGGER text: insert,
// update, delete, or none if the text is not understood.
func triggerEvents(text string) []string {
	parts, err := model.SQLite.Split(text)
	if err != nil || len(parts) == 0 {
		return nil
	}
	toks := parts[0].Tokens
	for i, tok := range toks {
		if !strings.EqualFold(tok.Value, "trigger") {
			continue
		}
		// Skip IF NOT EXISTS and the name, then BEFORE, AFTER or INSTEAD OF.
		i++
		if i+2 < len(toks) && strings.EqualFold(toks[i].Value, "if") {
			i += 3
		}
		i++
		for i < len(toks) {
			switch strings.ToLower(toks[i].Value) {
			case "before", "after", "instead", "of":
				i++
				continue
			case "insert", "update", "delete":
				return []string{strings.ToLower(toks[i].Value)}
			}
			break
		}
		return nil
	}
	return nil
}

// scanAny reads the current row of res whatever its columns.
func scanAny(res *sql.Rows) ([]any, error) {
	columns, err := res.Columns()
	if err != nil {
		return nil, err
	}
	values := make([]any, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	return values, res.Scan(dest...)
}
