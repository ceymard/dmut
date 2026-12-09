package main

import (
	"context"

	"github.com/ceymard/dmut/v3/mutations"
	"github.com/ceymard/dmut/v3/mutations/engine"
	"github.com/ceymard/dmut/v3/mutations/sqlite"
)

type DownCmd struct {
	Uri       string `arg:"" help:"Database: a postgres:// URI or connection string, or a SQLite file (a path, or sqlite:path)."`
	Namespace string `arg:"" help:"Namespace to down."`
	Dry       bool   `short:"d" help:"Dry run, don't down the mutations."`
}

func (c DownCmd) Run(ctx context.Context) error {
	if databaseDialect(c.Uri) == engine.DialectSQLite {
		return sqlite.Down(ctx, engine.SQLitePath(c.Uri), c.Namespace, sqlite.Options{Commit: !c.Dry})
	}
	runner, err := mutations.NewRunner(ctx, c.Uri, nil)
	if err != nil {
		return err
	}
	defer runner.Close(ctx)
	return runner.DownNamespace(ctx, c.Namespace, !c.Dry)
}
