package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// Records are in __dmut_mutations, __dmut_statements and __dmut_deps; lists are JSON text, NULL is no list.
// foreign_keys is off, so a mutation's statements and deps are deleted here, not by cascade.

// stringList is a list of strings as it is stored: NULL, or JSON text.
func stringList(list []string) any {
	if list == nil {
		return nil
	}
	j, _ := json.Marshal(list) // a list of strings always encodes
	return string(j)
}

func triggerList(list []model.Trigger) any {
	if list == nil {
		return nil
	}
	out := make([]string, len(list))
	for i, t := range list {
		out[i] = string(t)
	}
	return stringList(out)
}

// triggers reads what triggerList stored, keeping the difference between no list and an empty one.
func triggers(text sql.NullString) ([]model.Trigger, error) {
	if !text.Valid {
		return nil, nil
	}
	var list []string
	if err := json.Unmarshal([]byte(text.String), &list); err != nil {
		return nil, err
	}
	out := make([]model.Trigger, len(list))
	for i, s := range list {
		out[i] = model.Trigger(s)
	}
	return out, nil
}

// present says whether dmut's tables exist.
func (b *backend) present(ctx context.Context) (bool, error) {
	const query = `select count(*) from sqlite_master where type = 'table' and name in ('__dmut_mutations', '__dmut_statements', '__dmut_deps')`
	var n int
	if err := b.conn.QueryRowContext(ctx, query).Scan(&n); err != nil {
		return false, wrapError(err, query)
	}
	return n == 3, nil
}

// LoadState reads what the database records for a namespace, and the highest revision it holds.
func (b *backend) LoadState(ctx context.Context, namespace string) (model.State, int, error) {
	state := model.State{}
	if present, err := b.present(ctx); err != nil || !present {
		return state, 0, err
	}
	const mutations = `select name, file, revision, structural, reapply_on from __dmut_mutations where namespace = ?`
	const statements = `select mutation, kind, up, down, digest, saved from __dmut_statements where namespace = ? order by mutation, position`
	const deps = `select mutation, entry, reapply_on, matched from __dmut_deps where namespace = ? order by mutation, position`

	revision := 0
	err := b.each(ctx, mutations, func(rows *sql.Rows) error {
		rec := &model.RecordedMutation{}
		var reapplyOn sql.NullString
		if err := rows.Scan(&rec.Name, &rec.File, &rec.Revision, &rec.Structural, &reapplyOn); err != nil {
			return err
		}
		var err error
		if rec.ReapplyOn, err = triggers(reapplyOn); err != nil {
			return oops.With("mutation", rec.Name).Wrapf(err, "can't read reapply_on")
		}
		revision = max(revision, rec.Revision)
		state[rec.Name] = rec
		return nil
	}, namespace)
	if err != nil {
		return nil, 0, err
	}
	err = b.each(ctx, statements, func(rows *sql.Rows) error {
		var name string
		var st model.RecordedStatement
		var down, saved sql.NullString
		if err := rows.Scan(&name, &st.Kind, &st.Up, &down, &st.Digest, &saved); err != nil {
			return err
		}
		st.Down = down.String
		if saved.Valid {
			if err := json.Unmarshal([]byte(saved.String), &st.Saved); err != nil {
				return oops.With("mutation", name).Wrapf(err, "can't read the saved settings")
			}
		}
		if rec := state[name]; rec != nil {
			rec.Statements = append(rec.Statements, st)
		}
		return nil
	}, namespace)
	if err != nil {
		return nil, 0, err
	}
	err = b.each(ctx, deps, func(rows *sql.Rows) error {
		var name string
		var dep model.RecordedDep
		var reapplyOn sql.NullString
		var matched string
		if err := rows.Scan(&name, &dep.Entry, &reapplyOn, &matched); err != nil {
			return err
		}
		var err error
		if dep.ReapplyOn, err = triggers(reapplyOn); err != nil {
			return oops.With("mutation", name).Wrapf(err, "can't read reapply_on of a dependency")
		}
		if err := json.Unmarshal([]byte(matched), &dep.Matched); err != nil {
			return oops.With("mutation", name).Wrapf(err, "can't read the dependencies")
		}
		if rec := state[name]; rec != nil {
			rec.Deps = append(rec.Deps, dep)
		}
		return nil
	}, namespace)
	if err != nil {
		return nil, 0, err
	}
	return state, revision, nil
}

// each runs a query and gives each row to fn.
func (b *backend) each(ctx context.Context, query string, fn func(*sql.Rows) error, args ...any) error {
	b.logger.Debug("sql", "sql", query)
	rows, err := b.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return wrapError(err, query)
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return wrapError(err, query)
		}
	}
	return wrapError(rows.Err(), query)
}

// Namespaces lists the namespaces recorded in the database, dmut's own excluded.
func (b *backend) Namespaces(ctx context.Context) ([]string, error) {
	if present, err := b.present(ctx); err != nil || !present {
		return nil, err
	}
	var out []string
	err := b.each(ctx, `select distinct namespace from __dmut_mutations where namespace <> ? order by namespace`, func(rows *sql.Rows) error {
		var ns string
		if err := rows.Scan(&ns); err != nil {
			return err
		}
		out = append(out, ns)
		return nil
	}, engine.DmutNamespace)
	return out, err
}

// DeleteStatementsFrom forgets the statements of a mutation from index from (0-based) on.
func (b *backend) DeleteStatementsFrom(ctx context.Context, namespace, mutation string, from int) error {
	return b.exec(ctx, `delete from __dmut_statements where namespace = ? and mutation = ? and position > ?`, namespace, mutation, from)
}

// DeleteMutations forgets mutations, with their statements and dependencies.
func (b *backend) DeleteMutations(ctx context.Context, namespace string, names []string) error {
	// The names go in as parameters, a few hundred at a time.
	const batch = 400
	for len(names) > 0 {
		chunk := names[:min(batch, len(names))]
		names = names[len(chunk):]
		marks := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		args := []any{namespace}
		for _, name := range chunk {
			args = append(args, name)
		}
		for _, table := range []struct{ name, column string }{
			{"__dmut_statements", "mutation"}, {"__dmut_deps", "mutation"}, {"__dmut_mutations", "name"},
		} {
			if err := b.exec(ctx, "delete from "+table.name+" where namespace = ? and "+table.column+" in ("+marks+")", args...); err != nil {
				return err
			}
		}
	}
	return nil
}

// InsertStatements records statements of a mutation, the first one at index from (0-based).
func (b *backend) InsertStatements(ctx context.Context, namespace, mutation string, from int, stmts []model.RecordedStatement) error {
	if len(stmts) == 0 {
		return nil
	}
	const query = `insert into __dmut_statements (namespace, mutation, position, kind, up, down, digest, saved) values (?, ?, ?, ?, ?, nullif(?, ''), ?, ?)`
	return b.prepared(ctx, query, len(stmts), func(i int) ([]any, error) {
		s := stmts[i]
		var saved any
		if s.Saved != nil {
			j, err := json.Marshal(s.Saved)
			if err != nil {
				return nil, oops.In("sqlite").Wrap(err)
			}
			saved = string(j)
		}
		return []any{namespace, mutation, from + i + 1, string(s.Kind), s.Up, s.Down, s.Digest, saved}, nil
	})
}

// SaveMutation records the row of a mutation and replaces its dependencies. Its statements are
// recorded by InsertStatements.
func (b *backend) SaveMutation(ctx context.Context, namespace string, rec *model.RecordedMutation) error {
	const upsert = `insert into __dmut_mutations (namespace, name, file, revision, structural, reapply_on) values (?, ?, ?, ?, ?, ?)
		on conflict (namespace, name) do update
		set file = excluded.file, revision = excluded.revision, structural = excluded.structural, reapply_on = excluded.reapply_on,
		    ts = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`
	if err := b.exec(ctx, upsert, namespace, rec.Name, rec.File, rec.Revision, rec.Structural, triggerList(rec.ReapplyOn)); err != nil {
		return err
	}
	if err := b.exec(ctx, `delete from __dmut_deps where namespace = ? and mutation = ?`, namespace, rec.Name); err != nil {
		return err
	}
	if len(rec.Deps) == 0 {
		return nil
	}
	const insert = `insert into __dmut_deps (namespace, mutation, position, entry, reapply_on, matched) values (?, ?, ?, ?, ?, ?)`
	return b.prepared(ctx, insert, len(rec.Deps), func(i int) ([]any, error) {
		d := rec.Deps[i]
		matched := d.Matched
		if matched == nil {
			matched = []string{}
		}
		return []any{namespace, rec.Name, i + 1, d.Entry, triggerList(d.ReapplyOn), stringList(matched)}, nil
	})
}

// SetRevision marks every mutation of the namespace as being at revision.
func (b *backend) SetRevision(ctx context.Context, namespace string, revision int) error {
	return b.exec(ctx, `update __dmut_mutations set revision = ? where namespace = ? and revision <> ?`, revision, namespace, revision)
}

// prepared runs a statement n times, with the arguments args(i) gives.
func (b *backend) prepared(ctx context.Context, query string, n int, args func(i int) ([]any, error)) error {
	b.logger.Debug("sql", "sql", query, "rows", n)
	stmt, err := b.conn.PrepareContext(ctx, query)
	if err != nil {
		return wrapError(err, query)
	}
	defer stmt.Close()
	for i := range n {
		a, err := args(i)
		if err != nil {
			return err
		}
		if _, err := stmt.ExecContext(ctx, a...); err != nil {
			return wrapError(err, query)
		}
	}
	return nil
}
