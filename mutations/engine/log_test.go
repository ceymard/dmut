package engine

import (
	"context"
	"log/slog"
	"testing"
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

func TestCaptureHandlerPassesThroughWhenNotCapturing(t *testing.T) {
	rec := newRecorder()
	state := &captureState{}
	log := slog.New(captureHandler{state: state, inner: rec})

	log.Info("hello", "k", "v")

	if len(*rec.out) != 1 || (*rec.out)[0]["msg"] != "hello" {
		t.Fatalf("expected the record to go straight through, got %v", *rec.out)
	}
	if _, ok := (*rec.out)[0]["phase"]; ok {
		t.Error("a record emitted outside of a capture must not be tagged with a phase")
	}
}

func TestCaptureHandlerReplaysHeldRecordsInOrderWithTheirAttributes(t *testing.T) {
	rec := newRecorder()
	state := &captureState{}
	log := slog.New(captureHandler{state: state, inner: rec})
	child := log.With("namespace", "api")

	state.beginCapture(Capture{Phase: "test"})
	log.Info("first")
	child.Info("second", "n", 2)
	if len(*rec.out) != 0 {
		t.Fatalf("nothing must be emitted while capturing, got %v", *rec.out)
	}

	state.endCapture(true, nil)
	got := *rec.out
	if len(got) != 2 || got[0]["msg"] != "first" || got[1]["msg"] != "second" {
		t.Fatalf("expected both records replayed in order, got %v", got)
	}
	if got[1]["namespace"] != "api" || got[1]["n"] != int64(2) {
		t.Errorf("a replayed record must keep the attributes of its logger, got %v", got[1])
	}
	for _, m := range got {
		if m["phase"] != "test" {
			t.Errorf("replayed records must carry phase=test, got %v", m)
		}
	}

	log.Info("after")
	if len(*rec.out) != 3 || (*rec.out)[2]["phase"] != nil {
		t.Errorf("logging must be back to normal after the capture, got %v", *rec.out)
	}
}

func TestCaptureHandlerDropsHeldRecordsWithoutReplay(t *testing.T) {
	rec := newRecorder()
	state := &captureState{}
	log := slog.New(captureHandler{state: state, inner: rec})

	state.beginCapture(Capture{Phase: "test"})
	log.Info("hidden")
	state.endCapture(false, nil)

	if len(*rec.out) != 0 {
		t.Fatalf("records of a successful capture must be dropped, got %v", *rec.out)
	}
	// a later capture must not resurrect them either
	state.beginCapture(Capture{Phase: "test"})
	state.endCapture(true, nil)
	if len(*rec.out) != 0 {
		t.Fatalf("dropped records came back: %v", *rec.out)
	}
}

func TestCaptureOnlyHoldsWhatMatchAccepts(t *testing.T) {
	rec := newRecorder()
	state := &captureState{}
	log := slog.New(captureHandler{state: state, inner: rec})

	state.beginCapture(Capture{Match: func(r slog.Record) bool { return r.Message == "held" }})
	log.Info("live")
	log.Info("held")
	if len(*rec.out) != 1 || (*rec.out)[0]["msg"] != "live" {
		t.Fatalf("only the rejected record goes through while capturing, got %v", *rec.out)
	}

	state.endCapture(true, nil)
	if len(*rec.out) != 2 || (*rec.out)[1]["msg"] != "held" {
		t.Fatalf("expected the held record to be replayed, got %v", *rec.out)
	}
	if _, ok := (*rec.out)[1]["phase"]; ok {
		t.Error("a capture without a Phase must not tag its records")
	}
}

func TestCaptureNoteIntroducesAReplayOnlyWhenThereIsOne(t *testing.T) {
	rec := newRecorder()
	state := &captureState{}
	log := slog.New(captureHandler{state: state, inner: rec})
	note := func() { log.Info("note") }

	state.beginCapture(Capture{})
	state.endCapture(true, note)
	if len(*rec.out) != 0 {
		t.Fatalf("nothing was held, so no note either, got %v", *rec.out)
	}

	state.beginCapture(Capture{})
	log.Info("a")
	state.endCapture(true, note)
	if len(*rec.out) != 2 || (*rec.out)[0]["msg"] != "note" || (*rec.out)[1]["msg"] != "a" {
		t.Fatalf("expected the note before the replayed record, got %v", *rec.out)
	}
}
