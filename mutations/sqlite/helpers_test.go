package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ceymard/dmut/v3/mutations/engine"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	os.Exit(m.Run())
}

// dir writes files into a new directory and returns it.
func dir(t *testing.T, files map[string]string) string {
	t.Helper()
	d := t.TempDir()
	for name, content := range files {
		p := filepath.Join(d, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

// dbPath is a database file that does not exist yet.
func dbPath(t *testing.T) string { return filepath.Join(t.TempDir(), "app.db") }

// logs collects what a run logs.
type logs struct {
	mu      sync.Mutex
	records []slog.Record
	hook    func(slog.Record)
}

func (l *logs) Enabled(context.Context, slog.Level) bool { return true }
func (l *logs) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	l.records = append(l.records, r)
	hook := l.hook
	l.mu.Unlock()
	if hook != nil {
		hook(r)
	}
	return nil
}
func (l *logs) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logs) WithGroup(string) slog.Handler      { return l }

// messages lists the messages of the records of the level, with their attributes.
func (l *logs) messages(level slog.Level) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, r := range l.records {
		if r.Level != level {
			continue
		}
		msg := r.Message
		r.Attrs(func(a slog.Attr) bool {
			msg += fmt.Sprintf(" %s=%v", a.Key, a.Value)
			return true
		})
		out = append(out, msg)
	}
	return out
}

// has says whether a record has exactly this message.
func (l *logs) has(msg string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.records {
		if r.Message == msg {
			return true
		}
	}
	return false
}

func opts(l *logs) Options {
	o := Options{Commit: true}
	if l != nil {
		o.Logger = slog.New(l)
	}
	return o
}

// apply applies the files to the database file at path and commits.
func apply(t *testing.T, path string, files map[string]string) error {
	t.Helper()
	return Apply(context.Background(), path, []string{dir(t, files)}, Options{Commit: true})
}

func mustApply(t *testing.T, path string, files map[string]string) {
	t.Helper()
	if err := apply(t, path, files); err != nil {
		t.Fatalf("%+v", err)
	}
}

// raw opens the database file for the test's own queries.
func raw(t *testing.T, path string) *sql.DB {
	t.Helper()
	uri, err := fileURI(path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

// query returns the rows of query, each as its columns joined with |, the rows joined with ;.
func query(t *testing.T, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, text string) string {
	t.Helper()
	rows, err := q.QueryContext(context.Background(), text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		values, err := scanAny(rows)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		cols := make([]string, len(values))
		for i, v := range values {
			switch x := v.(type) {
			case nil:
				cols[i] = "null"
			case []byte:
				cols[i] = string(x)
			default:
				cols[i] = fmt.Sprint(x)
			}
		}
		out = append(out, strings.Join(cols, "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return strings.Join(out, ";")
}

// want checks the result of a query on the database file at path.
func want(t *testing.T, path, text, expected string) {
	t.Helper()
	if got := query(t, raw(t, path), text); got != expected {
		t.Errorf("%s\n got  %q\n want %q", text, got, expected)
	}
}

// exec runs statements on the database file at path.
func exec(t *testing.T, path string, statements ...string) {
	t.Helper()
	db := raw(t, path)
	for _, s := range statements {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

// failure asserts that err mentions all of the words.
func failure(t *testing.T, err error, words ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an error mentioning %v", words)
	}
	text := err.Error()
	for _, a := range engine.ErrorAttrs(err) {
		text += fmt.Sprintf(" %v", a)
	}
	for _, w := range words {
		if !strings.Contains(text, w) {
			t.Errorf("the error should mention %q: %v", w, text)
		}
	}
}

// within fails the test if f takes longer than d.
func within(t *testing.T, d time.Duration, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("still running after %v", d)
	}
}
