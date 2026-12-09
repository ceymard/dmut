package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// hasSequenceTable says whether sqlite_sequence exists: it is made with the first AUTOINCREMENT table.
func (b *backend) hasSequenceTable(ctx context.Context) (bool, error) {
	var n int
	err := b.conn.QueryRowContext(ctx, `select 1 from main.sqlite_schema where type = 'table' and name = 'sqlite_sequence'`).Scan(&n)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, wrapError(err, "sqlite_schema")
}

// readSequence reads the AUTOINCREMENT counter of a table, which is not the largest rowid when
// rows were deleted.
func (b *backend) readSequence(ctx context.Context, table string) (seq int64, found bool, err error) {
	if ok, err := b.hasSequenceTable(ctx); err != nil || !ok {
		return 0, false, err
	}
	var max sql.NullInt64
	const query = `select max(seq) from main.sqlite_sequence where name = ?`
	b.logger.Debug("sql", "sql", query)
	if err := b.conn.QueryRowContext(ctx, query, table).Scan(&max); err != nil {
		return 0, false, wrapError(err, query)
	}
	return max.Int64, max.Valid, nil
}

// restoreSequence puts the counter back. The copy leaves a row in sqlite_sequence for an
// AUTOINCREMENT table, holding the largest rowid, so the row is updated: inserting would make a second.
func (b *backend) restoreSequence(ctx context.Context, info *tableInfo, s *tableSnapshot) error {
	ok, err := b.hasSequenceTable(ctx)
	if err != nil || !ok {
		return err
	}
	if !s.hasSequence {
		// The table had no counter yet; the copy of an empty table made one that says nothing.
		return b.exec(ctx, `delete from main.sqlite_sequence where name = ? and seq = 0 and not exists (select 1 from main.`+quote(info.name)+`)`, info.name)
	}
	const update = `update main.sqlite_sequence set seq = max(seq, ?) where name = ?`
	b.logger.Debug("sql", "sql", update)
	res, err := b.conn.ExecContext(ctx, update, s.sequence, info.name)
	if err != nil {
		return wrapError(err, update)
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return wrapError(err, update)
	}
	return b.exec(ctx, `insert into main.sqlite_sequence (name, seq) values (?, ?)`, info.name, s.sequence)
}

// fingerprint is what describes a table to the rest of the database: its columns, its foreign
// keys and its indexes, as pragmas give them.
type fingerprint struct {
	columns []column
	// foreignKeys and indexes have one entry for each, made of what identifies it and not of its
	// position, which an edit may change.
	foreignKeys, indexes []string
}

func (b *backend) fingerprint(ctx context.Context, table string) (*fingerprint, error) {
	f := &fingerprint{}
	var err error
	if f.columns, err = b.columnsOf(ctx, table); err != nil {
		return nil, err
	}
	fks := map[int64][]string{}
	var ids []int64
	err = b.each(ctx, "pragma main.foreign_key_list("+quote(table)+")", func(rows *sql.Rows) error {
		// id, seq, table, from, to, on_update, on_delete, match
		v, err := scanAny(rows)
		if err != nil {
			return err
		}
		id := v[0].(int64)
		if _, ok := fks[id]; !ok {
			ids = append(ids, id)
		}
		fks[id] = append(fks[id], fmt.Sprintf("%v|%v|%v|%v|%v|%v", v[2], v[3], v[4], v[5], v[6], v[7]))
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		f.foreignKeys = append(f.foreignKeys, strings.Join(fks[id], ";"))
	}
	type index struct{ name, sig string }
	var list []index
	err = b.each(ctx, "pragma main.index_list("+quote(table)+")", func(rows *sql.Rows) error {
		// seq, name, unique, origin, partial
		v, err := scanAny(rows)
		if err != nil {
			return err
		}
		list = append(list, index{v[1].(string), fmt.Sprintf("%v|%v|%v", v[3], v[2], v[4])})
		return nil
	})
	if err != nil {
		return nil, err
	}
	for _, ix := range list {
		var cols []string
		err = b.each(ctx, "pragma main.index_info("+quote(ix.name)+")", func(rows *sql.Rows) error {
			v, err := scanAny(rows)
			if err != nil {
				return err
			}
			cols = append(cols, fmt.Sprint(v[2]))
			return nil
		})
		if err != nil {
			return nil, err
		}
		f.indexes = append(f.indexes, ix.sig+"|"+strings.Join(cols, ","))
	}
	slices.Sort(f.foreignKeys)
	slices.Sort(f.indexes)
	return f, nil
}

// compareSchema fails if the table made again differs from the old one by anything but what the
// actions changed.
func (b *backend) compareSchema(ctx context.Context, at *model.AlterTable, info *tableInfo, s *tableSnapshot, ed *model.TableEditor) error {
	after, err := b.fingerprint(ctx, info.name)
	if err != nil {
		return err
	}
	mismatch := func(format string, args ...any) error {
		return oops.In("sqlite").Code("schema_mismatch").With("alter", at.Text).With("table", info.name).
			Errorf("%s: table %s is not what it should be after the change, which is refused: %s", at.Text, quote(info.name), fmt.Sprintf(format, args...))
	}
	var want, got []string
	for _, c := range ed.Def().Columns() {
		want = append(want, c.Name)
	}
	for _, c := range after.columns {
		got = append(got, c.name)
	}
	if !slices.Equal(want, got) {
		return mismatch("the columns are %v, they should be %v", got, want)
	}
	for _, old := range s.before.columns {
		i := slices.IndexFunc(after.columns, func(c column) bool { return c.name == old.name })
		now := after.columns[i]
		if ed.Touched(old.name) {
			now.typ, now.dflt, old.typ, old.dflt = "", sql.NullString{}, "", sql.NullString{}
		}
		if now != old {
			return mismatch("column %s was %+v and is %+v", quote(old.name), old, now)
		}
	}
	if err := sameKeys("foreign keys", s.before.foreignKeys, after.foreignKeys, ed.AddedForeignKeys, 0); err != nil {
		return mismatch("%v", err)
	}
	if err := sameKeys("indexes", s.before.indexes, after.indexes, ed.AddedUniques, ed.DroppedUniques); err != nil {
		return mismatch("%v", err)
	}
	return nil
}

// sameKeys checks that the keys that stay are the same, and that at most added are new and
// at most dropped are gone. SQLite shares one index between identical unique constraints.
func sameKeys(what string, before, after []string, added, dropped int) error {
	if len(after) > len(before)+added || len(after) < len(before)-dropped {
		return fmt.Errorf("it has %d %s and should have between %d and %d", len(after), what, len(before)-dropped, len(before)+added)
	}
	rest := slices.Clone(after)
	missing := 0
	for _, k := range before {
		if i := slices.Index(rest, k); i >= 0 {
			rest = slices.Delete(rest, i, i+1)
		} else {
			missing++
		}
	}
	if missing > dropped {
		return fmt.Errorf("%d of its %s changed, and only %d should have", missing, what, dropped)
	}
	return nil
}
