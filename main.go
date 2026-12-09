// I need a parser which will allow me to
//   negate a token
//   get a token as a target

// nolint: govet
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"

	"github.com/alecthomas/kong"
	"github.com/ceymard/dmut/v3/mutations"
	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/ceymard/dmut/v3/mutations/sqlite"
)

// VERSION is set at build time (-ldflags "-X main.VERSION=..."). When empty, it is
// taken from the build info Go embeds: the module tag for `go install ...@vX.Y.Z`,
// or a git-describe-like string for a build inside a checkout.
var VERSION = ""

func version() string {
	if VERSION != "" {
		return VERSION
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "unknown"
}

type CLI struct {
	LogFlags

	Collect CollectCmd `cmd:"" help:"Collect all paths into a single yaml file."`
	Apply   ApplyCmd   `cmd:"" help:"Apply the mutations to the database."`
	Down    DownCmd    `cmd:"" help:"Down the mutations from the database."`
	Version VersionCmd `cmd:"" help:"Show the version."`
	Explode ExplodeCmd `cmd:"" help:"Explode mutations into individual yaml files."`

	Test   TestCmd   `cmd:"" help:"Test the mutations on an empty test database that will be created on the fly."`
	Legacy LegacyCmd `cmd:"" help:"Extract a yaml from a legacy dmut system prior to version 1.0.0 (Postgres only)."`
	// Extract ExtractCmd `cmd:"" help:""`
}

type CollectCmd struct {
	Outfile  string   `arg:"" help:"Output YAML file, or - for stdout."`
	Paths    []string `arg:"" help:"Paths to collect, or a single database to source from (only with -r)."`
	Revision int      `short:"r" name:"revision" help:"Emit a revision shell at this number instead of a flat collect."`
}

func (c CollectCmd) Run(ctx context.Context) error {
	out, close_out, err := c.openOutfile()
	if err != nil {
		return err
	}
	defer close_out()

	// Collect only copies the files: it reads them as written, with no dialect.
	if c.Revision == 0 {
		project, err := model.LoadDialect(model.Neutral, nil, c.Paths...)
		if err != nil {
			return err
		}
		return mutations.Collect(project, out)
	}

	var shells []*mutations.Shell
	var warnings []string

	if len(c.Paths) == 1 && isDatabase(c.Paths[0]) {
		var err error
		if shells, warnings, err = collectFromDatabase(ctx, c.Paths[0], c.Revision); err != nil {
			return err
		}
	} else {
		project, err := model.LoadDialect(model.Neutral, nil, c.Paths...)
		if err != nil {
			return err
		}
		shells, warnings = mutations.CollectRevisionFromLocal(project, c.Revision)
	}

	for _, w := range warnings {
		slog.Warn(w)
	}

	return mutations.CollectRevisionShell(shells, out)
}

// openOutfile returns where to write the collected yaml (stdout for "-", a created
// file otherwise) and a close function the caller must always defer.
func (c CollectCmd) openOutfile() (io.Writer, func() error, error) {
	if c.Outfile == "-" {
		return os.Stdout, func() error { return nil }, nil
	}

	f, err := os.Create(c.Outfile)
	if err != nil {
		return nil, nil, err
	}
	return f, f.Close, nil
}

// databaseDialect is the kind of database a command line argument stands for.
func databaseDialect(arg string) engine.DialectName {
	return engine.DetectDialect(arg, engine.OSFiles)
}

// isDatabase reports whether s names a database rather than mutation files, which is how
// `collect -r` tells its source apart: every other command that takes a database has an
// argument of its own. A path that is a directory is never a database.
func isDatabase(s string) bool {
	if strings.HasPrefix(s, "postgres://") || strings.HasPrefix(s, "postgresql://") {
		return true
	}
	if info, err := os.Stat(s); err == nil && info.IsDir() {
		return false
	}
	return databaseDialect(s) == engine.DialectSQLite
}

// collectFromDatabase reads the shells of revision from the database that arg names.
func collectFromDatabase(ctx context.Context, arg string, revision int) ([]*mutations.Shell, []string, error) {
	if databaseDialect(arg) == engine.DialectSQLite {
		return sqlite.CollectRevisionFromDatabase(ctx, engine.SQLitePath(arg), revision, sqlite.Options{})
	}
	runner, err := mutations.NewRunner(ctx, arg, nil)
	if err != nil {
		return nil, nil, err
	}
	defer runner.Close(ctx)
	return runner.CollectRevisionFromDatabase(ctx, revision)
}

type VersionCmd struct{}

func (VersionCmd) Run(context.Context) error {
	fmt.Println(version())
	return nil
}

func main() {
	// Ctrl-C cancels the context: the run stops and rolls back instead of the
	// process being killed mid-statement.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cli := CLI{}
	kctx := kong.Parse(&cli,
		kong.BindTo(ctx, (*context.Context)(nil)),
		kong.Name("dmut"),
		kong.Description("Database mutation runner. Collect, test, and apply migrations."),
		kong.UsageOnError(),
	)
	logger := cli.NewLogger(os.Stderr)
	slog.SetDefault(logger)
	if err := kctx.Run(); err != nil {
		cli.reportError(logger, os.Stderr, err)
		stop()
		os.Exit(1)
	}
}
