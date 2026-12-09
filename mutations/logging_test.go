package mutations

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/samber/oops"
)

// recorder is a slog.Handler remembering every record it is given, with the
// attributes of the logger that emitted it.
type recorder struct {
	attrs []slog.Attr
	out   *[]map[string]any
}

func newRecorder() *recorder { return &recorder{out: &[]map[string]any{}} }

func (r *recorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *recorder) Handle(_ context.Context, rec slog.Record) error {
	m := map[string]any{"msg": rec.Message}
	for _, a := range r.attrs {
		m[a.Key] = a.Value.Any()
	}
	rec.Attrs(func(a slog.Attr) bool {
		m[a.Key] = a.Value.Any()
		return true
	})
	*r.out = append(*r.out, m)
	return nil
}

func (r *recorder) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &recorder{attrs: append(append([]slog.Attr{}, r.attrs...), attrs...), out: r.out}
}

func (r *recorder) WithGroup(string) slog.Handler { return r }

func TestRedactURIHidesThePassword(t *testing.T) {
	got := redactURI("postgres://user:s3cret@localhost:5432/db?sslmode=disable")
	if strings.Contains(got, "s3cret") {
		t.Errorf("password leaked: %s", got)
	}
	if !strings.Contains(got, "user") || !strings.Contains(got, "localhost:5432/db") {
		t.Errorf("only the password should be hidden, got %s", got)
	}
	if got := redactURI("postgres://localhost/db"); got != "postgres://localhost/db" {
		t.Errorf("a uri without password must be unchanged, got %s", got)
	}
	if got := redactURI("postgres://user:pw@host:notaport/db"); strings.Contains(got, "pw") {
		t.Errorf("an unparsable uri must not be echoed back, got %s", got)
	}
}

func TestErrorAttrsFlattensOopsContextWithoutStack(t *testing.T) {
	inner := oops.In("pg").With("sql", "select 1").With("position", 7).Errorf("boom")
	outer := oops.With("mutation", "api.users").Wrap(inner)

	attrs := ErrorAttrs(outer)
	got := map[string]any{}
	for i := 0; i < len(attrs); i += 2 {
		got[attrs[i].(string)] = attrs[i+1]
	}

	if got["error"] != "boom" {
		t.Errorf("expected error=boom, got %v", got["error"])
	}
	for key, want := range map[string]any{"sql": "select 1", "position": 7, "mutation": "api.users"} {
		if got[key] != want {
			t.Errorf("expected %s=%v from anywhere in the chain, got %v", key, want, got[key])
		}
	}
	if _, ok := got["stacktrace"]; ok || len(got) != 4 {
		t.Errorf("only error and context entries are expected, got %v", got)
	}
	if ErrorAttrs(nil) != nil {
		t.Error("a nil error has no attributes")
	}
}
