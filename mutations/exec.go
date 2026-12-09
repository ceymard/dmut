package mutations

import (
	"context"
	"strings"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/samber/oops"
)

// execRows runs sql once for each row, in one batch. Values go as text, which Postgres reads
// for the type of the parameter, as COPY does.
func (r *Runner) execRows(ctx context.Context, loc engine.Location, sql string, rows [][]*string) error {
	if len(rows) == 0 {
		return nil
	}
	r.logger.Debug("sql", "sql", sql, "rows", len(rows))
	b := &pgx.Batch{}
	for _, row := range rows {
		args := make([]any, len(row))
		for i, v := range row {
			if v != nil {
				args[i] = *v
			}
		}
		b.Queue(sql, args...)
	}
	br := r.conn.SendBatch(ctx, b)
	for range rows {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return locate(loc, wrapPgError(err, sql))
		}
	}
	return locate(loc, wrapPgError(br.Close(), sql))
}

// check runs a query that must return exactly one boolean, and fails the run unless it is true.
func (r *Runner) check(ctx context.Context, loc engine.Location, sql string) error {
	r.logger.Debug("sql", "sql", sql)
	rows, err := r.conn.Query(ctx, sql)
	if err != nil {
		return locate(loc, wrapPgError(err, sql))
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	if len(fields) != 1 || fields[0].DataTypeOID != pgtype.BoolOID {
		return locate(loc, oops.In("check").Errorf("a check must return one boolean column, got %d column(s) ; %q", len(fields), firstWords(sql)))
	}
	count, value := 0, false
	for rows.Next() {
		count++
		if err := rows.Scan(&value); err != nil {
			return locate(loc, wrapPgError(err, sql))
		}
	}
	if err := rows.Err(); err != nil {
		return locate(loc, wrapPgError(err, sql))
	}
	if count != 1 {
		return locate(loc, oops.In("check").Errorf("a check must return exactly one row, got %d ; %q", count, firstWords(sql)))
	}
	if !value {
		return locate(loc, oops.In("check").Errorf("check failed: %q", firstWords(sql)))
	}
	return nil
}

// locate adds the place of a statement to an error.
func locate(loc engine.Location, err error) error { return engine.Locate("pg", loc, err) }

// firstWords names a statement by its first words, for messages.
func firstWords(sql string) string {
	words := strings.Fields(sql)
	if len(words) > 4 {
		words = words[:4]
	}
	return strings.Join(words, " ")
}
