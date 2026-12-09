package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ceymard/dmut/v3/mutations"
	"github.com/ceymard/dmut/v3/mutations/sqlite"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

type TestCmd struct {
	All      bool     `short:"a" help:"Test all revisions, not just the latest one."`
	SQLite   bool     `name:"sqlite" help:"Test on a temporary SQLite file instead of a Postgres container. It needs no Docker, and the other test options do not apply."`
	Image    string   `name:"test-image" help:"Postgres image name to test on."`
	Database string   `name:"test-database" help:"Database name to test on."`
	Username string   `name:"test-username" help:"Username to test on."`
	Password string   `name:"test-password" help:"Password to test on."`
	Paths    []string `arg:"" help:"Paths to test."`
}

type Printer struct{}

func (Printer) Accept(l testcontainers.Log) {
	slog.Debug("postgres", "log", strings.TrimRight(string(l.Content), "\n"))
}

func (t TestCmd) Run(ctx context.Context) error {
	if t.SQLite {
		return t.runSQLite(ctx)
	}
	var image = "postgres:14"
	if t.Image != "" {
		image = t.Image
	}
	if t.Database == "" {
		t.Database = "test"
	}
	if t.Username == "" {
		t.Username = "test"
	}
	if t.Password == "" {
		t.Password = "test"
	}

	project, err := mutations.LoadProject(t.Paths...)
	if err != nil {
		return err
	}

	slog.Info("testing mutations", "image", image)
	container, err := postgres.Run(ctx,
		image,
		postgres.WithDatabase(t.Database),
		postgres.WithUsername(t.Username),
		postgres.WithPassword(t.Password),
		testcontainers.WithWaitStrategy(
			wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(30*time.Second),
		),
	)
	if err != nil {
		return err
	}
	// The container must go away even when ctx was cancelled.
	defer func() {
		cleanup_ctx, cancel := mutations.CleanupContext(ctx)
		defer cancel()
		container.Terminate(cleanup_ctx)
	}()

	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		printer := Printer{}
		container.FollowOutput(printer)
		container.StartLogProducer(ctx)
	}

	slog.Info("container started, waiting for it to be ready")

	uri, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return err
	}

	runner, err := mutations.NewRunner(ctx, uri, nil)
	if err != nil {
		return err
	}
	defer runner.Close(ctx)
	return runner.ApplyProject(ctx, project, mutations.Options{All: t.All})
}

// runSQLite applies the mutations to a temporary database file, which is deleted at the end,
// and rolls back: what is tested is the run and its test phase.
func (t TestCmd) runSQLite(ctx context.Context) error {
	dir, err := os.MkdirTemp("", "dmut-test-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "test.db")
	// An empty file is a database; the dry run of a missing one would happen in memory.
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		return err
	}
	slog.Info("testing mutations", "database", "sqlite")
	return sqlite.Apply(ctx, path, t.Paths, mutations.Options{All: t.All})
}
