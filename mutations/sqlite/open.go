package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/samber/oops"
	_ "modernc.org/sqlite" // registers the driver "sqlite", which opens the databases of a path
)

// defaultBusyTimeout is how long a connection that dmut opened waits for a lock.
const defaultBusyTimeout = 5 * time.Second

// database is a connection that dmut opened on a path, and what it needs to close it.
type database struct {
	db   *sql.DB
	conn *sql.Conn
}

// openMode says what to do with a path that does not exist.
type openMode int

const (
	// createMissing creates the file, or, when nothing is to be committed, works in memory.
	createMissing openMode = iota
	// requireExisting makes a missing file an error.
	requireExisting
)

// open opens the database at path with the driver of dmut. The name is turned into a file URI,
// so that nothing in it, such as a ? or a #, is read as a parameter.
func open(ctx context.Context, log *engine.Log, path string, opts engine.Options, mode openMode) (*database, error) {
	if path == "" {
		return nil, oops.In("sqlite").Errorf("no database path given")
	}
	dsn := ":memory:"
	if path != ":memory:" {
		info, err := os.Stat(path)
		switch {
		case err == nil && info.IsDir():
			return nil, oops.In("sqlite").With("path", path).Errorf("%s is a directory, not a database", path)
		case err == nil:
			dsn = ""
		case !os.IsNotExist(err):
			return nil, oops.In("sqlite").With("path", path).Wrap(err)
		case mode == requireExisting:
			return nil, oops.In("sqlite").With("path", path).Errorf("the database %s does not exist", path)
		case !opts.Commit:
			log.Logger().Info("the database does not exist: a dry run happens in memory and creates nothing", "path", path)
		default:
			log.Logger().Info("creating the database", "path", path)
			dsn = ""
		}
		if dsn == "" {
			var err error
			if dsn, err = fileURI(path); err != nil {
				return nil, oops.In("sqlite").With("path", path).Wrap(err)
			}
		}
	}
	log.Logger().Info("opening", "path", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, oops.In("sqlite").With("path", path).Wrap(err)
	}
	// One connection is all dmut uses, and a memory database exists per connection.
	db.SetMaxOpenConns(1)
	d := &database{db: db}
	if d.conn, err = db.Conn(ctx); err != nil {
		db.Close()
		return nil, oops.In("sqlite").With("path", path).Wrap(err)
	}
	timeout := opts.BusyTimeout
	if timeout == 0 {
		timeout = defaultBusyTimeout
	}
	if _, err := d.conn.ExecContext(ctx, fmt.Sprintf("pragma busy_timeout=%d", timeout.Milliseconds())); err != nil {
		d.close()
		return nil, wrapError(err, "pragma busy_timeout")
	}
	return d, nil
}

// fileURI is the SQLite URI of a path: the escaped absolute path, with no query.
func fileURI(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	p := filepath.ToSlash(abs)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p // C:/x becomes /C:/x
	}
	u := url.URL{Scheme: "file", Path: p}
	return u.String(), nil
}

// close closes the connection and the database.
func (d *database) close() {
	d.conn.Close()
	d.db.Close()
}
