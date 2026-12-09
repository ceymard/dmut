// Command sqlite-app is a program that carries its mutations and upgrades its own database when
// it starts, which is the main use of dmut with SQLite.
//
//	go run ./examples/sqlite-app [database file]
package main

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"log/slog"
	"os"

	"github.com/ceymard/dmut/v3/mutations/sqlite"
	_ "modernc.org/sqlite"
)

//go:embed mutations
var embedded embed.FS

// upgrade brings the database behind db to the latest revision of the embedded mutations. It
// borrows one connection of the pool, and dmut leaves it as it found it.
func upgrade(ctx context.Context, db *sql.DB) error {
	mutations, err := fs.Sub(embedded, "mutations")
	if err != nil {
		return err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return sqlite.ApplyConnFS(ctx, conn, mutations, sqlite.Options{
		// Without Commit dmut runs everything and rolls back.
		Commit: true,
		// A program that applies its own mutations at every start has no use for the test
		// phase there: dmut test --sqlite runs it where the mutations are written.
		SkipTests: true,
	})
}

func main() {
	path := "notes.db"
	if len(os.Args) > 1 {
		path = os.Args[1]
	}
	ctx := context.Background()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		slog.Error("can't open the database", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	if err := upgrade(ctx, db); err != nil {
		slog.Error("can't upgrade the database", "error", err)
		os.Exit(1)
	}

	rows, err := db.QueryContext(ctx, "select id, title from pinned_notes")
	if err != nil {
		slog.Error("can't read the notes", "error", err)
		os.Exit(1)
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		var title string
		if err := rows.Scan(&id, &title); err != nil {
			slog.Error("can't read a note", "error", err)
			os.Exit(1)
		}
		fmt.Printf("%d: %s\n", id, title)
	}
}
