package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// backend is engine.Backend on one SQLite connection.
type backend struct {
	conn   *sql.Conn
	log    *engine.Log
	logger *slog.Logger

	// foreignKeys is the setting of foreign_keys when Prepare found it, to put back. It is -1
	// when SQLite does not know the setting.
	foreignKeys int
	// inTx is whether dmut holds a transaction it has to end.
	inTx     bool
	baseline *snapshot
}

var _ engine.Backend = (*backend)(nil)

func newBackend(conn *sql.Conn, log *engine.Log) *backend {
	return &backend{conn: conn, log: log, logger: log.Logger(), foreignKeys: -1}
}

func (*backend) Dialect() *model.Dialect { return model.SQLite }

func (b *backend) Log() *engine.Log { return b.log }

// exec runs sql, which is logged and whose failure carries it.
func (b *backend) exec(ctx context.Context, sql string, args ...any) error {
	b.logger.Debug("sql", "sql", sql)
	if _, err := b.conn.ExecContext(ctx, sql, args...); err != nil {
		return wrapError(err, sql)
	}
	return nil
}

// pragma reads the integer setting of a pragma such as foreign_keys. ok is false when SQLite
// has no such setting, which is how a build without the feature answers.
func (b *backend) pragma(ctx context.Context, name string) (value int, ok bool, err error) {
	query := "pragma " + name
	b.logger.Debug("sql", "sql", query)
	err = b.conn.QueryRowContext(ctx, query).Scan(&value)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, false, nil
	case err != nil:
		return 0, false, wrapError(err, query)
	}
	return value, true, nil
}

// Prepare turns foreign_keys off. The setting does nothing inside a transaction, so it is read
// back: if it did not stick, the connection is in a transaction, which dmut refuses.
func (b *backend) Prepare(ctx context.Context) error {
	was, ok, err := b.pragma(ctx, "foreign_keys")
	if err != nil || !ok {
		return err
	}
	if was == 0 {
		b.foreignKeys = 0
		return nil
	}
	if err := b.exec(ctx, "pragma foreign_keys=off"); err != nil {
		return err
	}
	now, _, err := b.pragma(ctx, "foreign_keys")
	switch {
	case err != nil:
		// The setting may be off now: put it back, then give up.
		cleanup, cancel := engine.CleanupContext(ctx)
		defer cancel()
		_ = b.exec(cleanup, "pragma foreign_keys=on")
		return err
	case now != 0:
		return errInTransaction()
	}
	b.foreignKeys = was
	return nil
}

// Finish puts foreign_keys back, and reads it to be sure: the setting is silently ignored
// while a transaction is open.
func (b *backend) Finish(ctx context.Context) error {
	if b.inTx {
		_ = b.Rollback(ctx)
	}
	if b.foreignKeys != 1 {
		return nil
	}
	if err := b.exec(ctx, "pragma foreign_keys=on"); err != nil {
		return err
	}
	now, _, err := b.pragma(ctx, "foreign_keys")
	if err != nil {
		return err
	}
	if now != 1 {
		return oops.In("sqlite").Errorf("could not put foreign_keys back on the connection: a transaction is still open")
	}
	b.foreignKeys = -1
	return nil
}

func errInTransaction() error {
	return oops.In("sqlite").Code("in_transaction").Errorf("the connection is in a transaction: dmut needs one that is not, and does not end a transaction it did not start")
}

// Begin starts the transaction with a write lock, so that two runs cannot plan from the same
// state, and takes the baseline of the verification. If that fails nothing stays open.
func (b *backend) Begin(ctx context.Context) error {
	if err := b.exec(ctx, "begin immediate"); err != nil {
		switch {
		case isBusy(err):
			return oops.In("sqlite").Code("locked").Wrapf(err, "the database is locked by another connection or process")
		case isNestedTransaction(err):
			return errors.Join(err, errInTransaction())
		}
		return err
	}
	b.inTx = true
	var err error
	if b.baseline, err = b.snapshot(ctx); err != nil {
		cleanup, cancel := engine.CleanupContext(ctx)
		defer cancel()
		_ = b.Rollback(cleanup)
		return err
	}
	for _, problem := range b.baseline.problems() {
		b.logger.Warn("the database was already broken, and this is ignored", "problem", problem)
	}
	return nil
}

func (b *backend) Commit(ctx context.Context) error {
	if err := b.exec(ctx, "commit"); err != nil {
		return err
	}
	b.inTx = false
	b.logger.Info("committed", engine.IconKey, engine.IconCommitted)
	return nil
}

// Rollback ends the transaction dmut began, and does nothing when it has none: a statement
// that was interrupted may have rolled it back already, and the one of the caller is not ours.
func (b *backend) Rollback(ctx context.Context) error {
	if !b.inTx {
		return nil
	}
	b.inTx = false
	if err := b.exec(ctx, "rollback"); err != nil && !strings.Contains(err.Error(), "no transaction is active") {
		return err
	}
	return nil
}

func (b *backend) SavePoint(ctx context.Context, name string) error {
	return b.exec(ctx, "savepoint "+quote(name))
}

func (b *backend) RollbackToSavepoint(ctx context.Context, name string) error {
	return b.exec(ctx, "rollback to savepoint "+quote(name))
}

func (b *backend) ReleaseSavepoint(ctx context.Context, name string) error {
	return b.exec(ctx, "release savepoint "+quote(name))
}

// ExecStatement runs the SQL statements of one statement of a mutation one at a time.
func (b *backend) ExecStatement(ctx context.Context, loc engine.Location, text string) error {
	parts, err := model.SQLite.Split(text)
	if err != nil {
		return locate(loc, err)
	}
	for i, part := range parts {
		if err := b.execPart(ctx, part); err != nil {
			if len(parts) > 1 {
				err = oops.With("part", i+1).With("parts", len(parts)).Wrap(err)
			}
			return locate(loc, err)
		}
	}
	return nil
}

// execPart runs one SQL statement of a text. An ALTER TABLE goes to SQLite as it is when it is
// one action that SQLite has, and is otherwise cut into actions (see alterTable).
func (b *backend) execPart(ctx context.Context, part model.Part) error {
	at, err := model.ParseAlterTable(part)
	if err != nil {
		return err
	}
	if at != nil {
		if a := at.Actions[0]; len(at.Actions) > 1 || a.NeedsTable() || a.Native != a.Text {
			return b.alterTable(ctx, at)
		}
	}
	return b.exec(ctx, part.Text)
}

// ExecRows runs the statement of a seed once for each row, each value as text.
func (b *backend) ExecRows(ctx context.Context, loc engine.Location, text string, rows [][]*string) error {
	if len(rows) == 0 {
		return nil
	}
	query, err := numberedParameters(text)
	if err != nil {
		return locate(loc, err)
	}
	b.logger.Debug("sql", "sql", query, "rows", len(rows))
	stmt, err := b.conn.PrepareContext(ctx, query)
	if err != nil {
		return locate(loc, wrapError(err, query))
	}
	defer stmt.Close()
	for _, row := range rows {
		args := make([]any, len(row))
		for i, v := range row {
			if v != nil {
				args[i] = *v
			}
		}
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			return locate(loc, wrapError(err, query))
		}
	}
	return nil
}

// numberedParameters writes each $n as ?n: SQLite numbers $names by appearance, so $2 would be first in
// "values ($2, $1)". Strings and comments are not touched.
func numberedParameters(text string) (string, error) {
	parts, err := model.SQLite.Split(text)
	if err != nil {
		return "", err
	}
	if len(parts) != 1 {
		return "", oops.In("sqlite").Errorf("a statement with data must be a single SQL statement")
	}
	var out strings.Builder
	last := 0
	for _, tok := range parts[0].Tokens {
		if n := tok.Value; len(n) > 1 && n[0] == '$' && strings.Trim(n[1:], "0123456789") == "" {
			out.WriteString(text[last:tok.Pos.Offset])
			out.WriteString("?" + n[1:])
			last = tok.Pos.Offset + len(n)
		}
	}
	out.WriteString(text[last:])
	return out.String(), nil
}

// Check runs a query that must return one row of one column, the integer 0 or 1.
func (b *backend) Check(ctx context.Context, loc engine.Location, text string) error {
	b.logger.Debug("sql", "sql", text)
	rows, err := b.conn.QueryContext(ctx, text)
	if err != nil {
		return locate(loc, wrapError(err, text))
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return locate(loc, wrapError(err, text))
	}
	if len(cols) != 1 {
		return locate(loc, oops.In("check").Errorf("a check must return one column, got %d ; %q", len(cols), firstWords(text)))
	}
	count := 0
	var value any
	for rows.Next() {
		count++
		if count == 1 {
			if err := rows.Scan(&value); err != nil {
				return locate(loc, wrapError(err, text))
			}
		}
	}
	if err := rows.Err(); err != nil {
		return locate(loc, wrapError(err, text))
	}
	if count != 1 {
		return locate(loc, oops.In("check").Errorf("a check must return exactly one row, got %d ; %q", count, firstWords(text)))
	}
	switch truth(value) {
	case 1:
		return nil
	case 0:
		return locate(loc, oops.In("check").Errorf("check failed: %q", firstWords(text)))
	}
	return locate(loc, oops.In("check").Errorf("a check must return the integer 0 or 1, got %s ; %q", describeValue(value), firstWords(text)))
}

// truth is 1 or 0 for the integers 1 and 0 (a driver may hand them over as a bool), and -1 for
// anything else.
func truth(v any) int {
	switch x := v.(type) {
	case int64:
		if x == 0 || x == 1 {
			return int(x)
		}
	case bool:
		if x {
			return 1
		}
		return 0
	}
	return -1
}

func describeValue(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case int64:
		return fmt.Sprintf("the integer %d", x)
	case float64:
		return fmt.Sprintf("the real %v", x)
	case string:
		return fmt.Sprintf("the text %q", x)
	case []byte:
		return "a blob"
	}
	return fmt.Sprintf("%T", v)
}

// SetSettings is never called: a SQLite mutation can't list settings.
func (b *backend) SetSettings(ctx context.Context, loc engine.Location, names []string, _ []*string) error {
	return locate(loc, oops.In("sqlite").Errorf("SQLite has no settings, got %v", names))
}

// locate adds the place of a statement to an error.
func locate(loc engine.Location, err error) error { return engine.Locate("sqlite", loc, err) }

// firstWords names a statement by its first words, for messages.
func firstWords(text string) string {
	words := strings.Fields(text)
	if len(words) > 4 {
		words = words[:4]
	}
	return strings.Join(words, " ")
}

// quote writes name as an SQL identifier.
func quote(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }
