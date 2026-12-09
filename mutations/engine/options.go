package engine

import (
	"log/slog"
	"time"

	"github.com/ceymard/dmut/v3/mutations/model"
)

// Options configure Apply.
type Options struct {
	// Mode is how a run reacts to a change that is not an append; the mode of a revision
	// document wins. The zero value is model.ModeNormal.
	Mode model.Mode
	// Commit keeps the changes; without it the run is rolled back at the end.
	Commit bool
	// Override records the mutations in the database without running them.
	Override bool
	// All applies every revision from the first, even on an empty database.
	All bool
	// Values are the values of the settings named dmut.values.N, by N.
	Values map[string]string
	// Settings, when not nil, gives the value of any setting that is neither dmut.env.X nor
	// dmut.values.N. It receives the name split on dots and returns nil for unset.
	Settings func(path []string) *string
	// SkipTests skips the test phase. It is off by default, and only a database that cannot be
	// tested in its transaction, such as SQLite, accepts it: the Postgres entry points refuse it.
	SkipTests bool
	// BusyTimeout is how long a SQLite run on a path waits for another connection's lock before
	// it fails with a "locked" error; zero means 5 seconds. A connection of the caller keeps its
	// own timeout, and Postgres runs refuse a value.
	BusyTimeout time.Duration
	// Logger receives dmut's progress records and notices (and SQL at debug level);
	// slog.Default() when nil.
	Logger *slog.Logger
}
