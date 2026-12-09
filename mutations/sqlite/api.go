package sqlite

import (
	"context"
	"database/sql"
	"embed"
	"io/fs"

	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/model"
)

// Options configure a run: see engine.Options. BusyTimeout is for a run on a path; SkipTests is
// for a program that does not want the test phase at its start.
type Options = engine.Options

// Shell is a revision to fill in by hand, as the collect command writes it.
type Shell = engine.Shell

//go:embed dmut-mutations/*.yml
var dmutFiles embed.FS

// dmutFS is dmut's own definition, which creates the tables of the records.
func dmutFS() fs.FS {
	sub, err := fs.Sub(dmutFiles, "dmut-mutations")
	if err != nil {
		panic(err) // the directory is embedded
	}
	return sub
}

// LoadProject loads the mutation files under paths, in the SQLite dialect, preceded by dmut's
// own definition.
func LoadProject(paths ...string) (*model.Project, error) {
	return model.LoadDialect(model.SQLite, []fs.FS{dmutFS()}, paths...)
}

// LoadProjectFS loads the mutation files under the root of each of fsyss, in the SQLite
// dialect, preceded by dmut's own definition. A program that embeds its mutations passes the
// embed.FS, or a sub directory of it made with fs.Sub.
func LoadProjectFS(fsyss ...fs.FS) (*model.Project, error) {
	return model.LoadDialect(model.SQLite, append([]fs.FS{dmutFS()}, fsyss...))
}

// Apply loads the mutation files under mutations and applies them to the database file at
// path, in one transaction that is committed only if opts.Commit is set.
//
// dmut opens the file itself, waits opts.BusyTimeout (5 seconds by default) for a lock, and
// closes it. A file that does not exist is created when opts.Commit is set; without it the run
// happens in memory and creates nothing. The path ":memory:" is an empty memory database.
func Apply(ctx context.Context, path string, mutations []string, opts Options) error {
	project, err := LoadProject(mutations...)
	if err != nil {
		return err
	}
	return ApplyProjectPath(ctx, path, project, opts)
}

// ApplyFS is Apply for mutations that are in fsys, such as a go:embed directory.
func ApplyFS(ctx context.Context, path string, fsys fs.FS, opts Options) error {
	project, err := LoadProjectFS(fsys)
	if err != nil {
		return err
	}
	return ApplyProjectPath(ctx, path, project, opts)
}

// ApplyProjectPath is Apply for a project that was loaded by LoadProject or LoadProjectFS.
func ApplyProjectPath(ctx context.Context, path string, project *model.Project, opts Options) error {
	log := engine.NewLog(opts.Logger)
	db, err := open(ctx, log, path, opts, createMissing)
	if err != nil {
		return err
	}
	defer db.close()
	return engine.Apply(ctx, newBackend(db.conn, log), project, opts)
}

// ApplyConn loads the mutation files under mutations and applies them through conn, a
// connection of the caller, from any SQLite driver, in one transaction that is committed only
// if opts.Commit is set.
//
// conn must not be in a transaction. dmut does not close it, does not change its busy timeout
// (opts.BusyTimeout is ignored), and puts its foreign_keys setting back when the run is over,
// whether it succeeded, failed, or was cancelled. Functions that the program defined on conn
// are available to the views and triggers that dmut verifies.
func ApplyConn(ctx context.Context, conn *sql.Conn, mutations []string, opts Options) error {
	project, err := LoadProject(mutations...)
	if err != nil {
		return err
	}
	return ApplyProject(ctx, conn, project, opts)
}

// ApplyConnFS is ApplyConn for mutations that are in fsys, such as a go:embed directory.
func ApplyConnFS(ctx context.Context, conn *sql.Conn, fsys fs.FS, opts Options) error {
	project, err := LoadProjectFS(fsys)
	if err != nil {
		return err
	}
	return ApplyProject(ctx, conn, project, opts)
}

// ApplyProject is ApplyConn for a project that was loaded by LoadProject or LoadProjectFS.
func ApplyProject(ctx context.Context, conn *sql.Conn, project *model.Project, opts Options) error {
	return engine.Apply(ctx, newBackend(conn, engine.NewLog(opts.Logger)), project, opts)
}

// Down takes every recorded mutation of a namespace of the database file at path down, in
// reverse dependency order, and forgets them, in one transaction that is committed only if
// opts.Commit is set. A file that does not exist is an error, and dmut's own namespace cannot
// be taken down. Only opts.Commit, opts.BusyTimeout and opts.Logger are used.
func Down(ctx context.Context, path, namespace string, opts Options) error {
	log := engine.NewLog(opts.Logger)
	db, err := open(ctx, log, path, opts, requireExisting)
	if err != nil {
		return err
	}
	defer db.close()
	return engine.DownNamespace(ctx, newBackend(db.conn, log), namespace, opts.Commit)
}

// DownConn is Down on a connection of the caller, with the same rules as ApplyConn.
func DownConn(ctx context.Context, conn *sql.Conn, namespace string, opts Options) error {
	return engine.DownNamespace(ctx, newBackend(conn, engine.NewLog(opts.Logger)), namespace, opts.Commit)
}

// CollectRevisionFromDatabase builds one shell per namespace recorded in the database file at
// path, from what is recorded there. Data of seeds that was not stored cannot be recovered; a
// warning says where. A file that does not exist is an error.
func CollectRevisionFromDatabase(ctx context.Context, path string, revision int, opts Options) (shells []*Shell, warnings []string, err error) {
	log := engine.NewLog(opts.Logger)
	db, err := open(ctx, log, path, opts, requireExisting)
	if err != nil {
		return nil, nil, err
	}
	defer db.close()
	return engine.CollectRevisionFromDatabase(ctx, newBackend(db.conn, log), revision)
}
