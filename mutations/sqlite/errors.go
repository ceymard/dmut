package sqlite

import (
	"errors"
	"strings"

	"github.com/samber/oops"
)

// Primary result codes of SQLite, by number, as they are named in its documentation.
var resultNames = map[int]string{
	1: "SQLITE_ERROR", 2: "SQLITE_INTERNAL", 3: "SQLITE_PERM", 4: "SQLITE_ABORT", 5: "SQLITE_BUSY",
	6: "SQLITE_LOCKED", 7: "SQLITE_NOMEM", 8: "SQLITE_READONLY", 9: "SQLITE_INTERRUPT", 10: "SQLITE_IOERR",
	11: "SQLITE_CORRUPT", 12: "SQLITE_NOTFOUND", 13: "SQLITE_FULL", 14: "SQLITE_CANTOPEN", 15: "SQLITE_PROTOCOL",
	16: "SQLITE_EMPTY", 17: "SQLITE_SCHEMA", 18: "SQLITE_TOOBIG", 19: "SQLITE_CONSTRAINT", 20: "SQLITE_MISMATCH",
	21: "SQLITE_MISUSE", 22: "SQLITE_NOLFS", 23: "SQLITE_AUTH", 25: "SQLITE_RANGE", 26: "SQLITE_NOTADB",
}

// resultCode is the SQLite result code carried by err, if the driver says it: modernc.org/sqlite
// does, through Code. Another driver may not, and the message is all there is then.
func resultCode(err error) (code int, ok bool) {
	var coded interface{ Code() int }
	if errors.As(err, &coded) {
		return coded.Code(), true
	}
	return 0, false
}

// wrapError attaches the failing sql and, when the driver tells, the SQLite result code.
func wrapError(err error, sql string) error {
	if err == nil {
		return nil
	}
	oo := oops.In("sqlite").Code("sqlite_error").With("sql", sql)
	if code, ok := resultCode(err); ok {
		oo = oo.With("sqlite_code", code)
		if name, ok := resultNames[code&0xff]; ok {
			oo = oo.With("sqlite_result", name)
		}
	}
	return oo.Wrap(err)
}

// isBusy says whether err is another connection holding the lock.
func isBusy(err error) bool {
	if code, ok := resultCode(err); ok && (code&0xff == 5 || code&0xff == 6) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked") ||
		strings.Contains(msg, "sqlite_busy")
}

// isNestedTransaction says whether err is BEGIN inside a transaction.
func isNestedTransaction(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "within a transaction")
}
