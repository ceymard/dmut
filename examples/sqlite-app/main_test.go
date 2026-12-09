package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestTheProgramUpgradesItsOwnDatabase(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "notes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	// Twice: the second start finds nothing to do.
	for range 2 {
		if err := upgrade(ctx, db); err != nil {
			t.Fatalf("%+v", err)
		}
	}
	var title string
	if err := db.QueryRowContext(ctx, "select title from pinned_notes").Scan(&title); err != nil || title != "Welcome" {
		t.Errorf("want the pinned note, got %q, %v", title, err)
	}
	if _, err := db.ExecContext(ctx, "update notes set body = 'edited' where id = 1"); err != nil {
		t.Fatal(err)
	}
	var touched sql.NullString
	if err := db.QueryRowContext(ctx, "select updated_at from notes where id = 1").Scan(&touched); err != nil || !touched.Valid {
		t.Errorf("the trigger sets updated_at: %v %v", touched, err)
	}
	if _, err := db.ExecContext(ctx, "update notes set title = '' where id = 1"); err == nil {
		t.Error("the trigger refuses an empty title")
	}
	// foreign_keys is what the program had: dmut gave the connection back as it was.
	var fk int
	if err := db.QueryRowContext(ctx, "pragma foreign_keys").Scan(&fk); err != nil || fk != 0 {
		t.Errorf("got %d, %v", fk, err)
	}
}
