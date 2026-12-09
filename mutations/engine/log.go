package engine

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/samber/oops"
)

// IconKey is the attribute carrying the icon of a milestone record (see the Icon
// constants). The dmut CLI turns it into a prefix of the message in plain text
// logs and drops it from JSON logs; a handler that knows nothing about it just
// sees an ordinary string attribute.
const IconKey = "icon"

// Icons of the milestones, passed as the IconKey attribute.
const (
	IconTestsStarted = "🧪"
	IconTestsPassed  = "🆗"
	IconNoErrors     = "🎉"
	IconCommitted    = "✅"
	IconRolledBack   = "⛔"
	IconUp           = "🟢" // a runnable going up
	IconDown         = "🔴" // a runnable going down
)

// Capture selects which records a capture holds back and how they are tagged.
type Capture struct {
	// Phase, when not empty, is added to every held record as the "phase" attribute.
	Phase string
	// Match, when not nil, restricts the capture to the records it accepts; the
	// others are emitted live. nil holds every record.
	Match func(slog.Record) bool
}

// Log is a logger whose records can be held back for a while, so that the test phase shows
// its output only if it fails. It is not safe to start a capture from two goroutines at once.
type Log struct {
	logger *slog.Logger
	state  *captureState
}

// NewLog returns a Log that forwards to inner, or to slog.Default() when inner is nil.
func NewLog(inner *slog.Logger) *Log {
	if inner == nil {
		inner = slog.Default()
	}
	state := &captureState{}
	return &Log{state: state, logger: slog.New(captureHandler{state: state, inner: inner.Handler()})}
}

// Logger returns the logger. While a capture is active its records are held back instead of
// being emitted.
func (l *Log) Logger() *slog.Logger { return l.logger }

// BeginCapture holds back the records capture accepts, logged through Logger() from now on,
// until EndCapture. Captures don't nest.
func (l *Log) BeginCapture(capture Capture) { l.state.beginCapture(capture) }

// EndCapture stops the capture started by BeginCapture. The held records are emitted in
// order if replay is true, and dropped otherwise. A non-empty note is logged before a
// replay that has records.
func (l *Log) EndCapture(replay bool, note string) {
	var announce func()
	if note != "" {
		announce = func() { l.logger.Info(note) }
	}
	l.state.endCapture(replay, announce)
}

// captureState is the state shared by every logger derived from one runner's
// Logger(): whether records are currently being held back, which ones, and the
// held records.
type captureState struct {
	mu        sync.Mutex
	capturing bool
	capture   Capture
	held      []heldRecord
}

// heldRecord keeps the handler a record was addressed to (with the attributes
// of the logger that emitted it already applied), so a replay prints it exactly
// as it would have been printed live.
type heldRecord struct {
	handler slog.Handler
	record  slog.Record
}

// captureHandler forwards records to inner, unless its state is capturing: then
// records the capture accepts are held until the state is flushed.
type captureHandler struct {
	state *captureState
	inner slog.Handler
}

func (h captureHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h captureHandler) Handle(ctx context.Context, r slog.Record) error {
	h.state.mu.Lock()
	if h.state.capturing && (h.state.capture.Match == nil || h.state.capture.Match(r)) {
		r = r.Clone()
		if h.state.capture.Phase != "" {
			r.AddAttrs(slog.String("phase", h.state.capture.Phase))
		}
		h.state.held = append(h.state.held, heldRecord{handler: h.inner, record: r})
		h.state.mu.Unlock()
		return nil
	}
	h.state.mu.Unlock()
	return h.inner.Handle(ctx, r)
}

func (h captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return captureHandler{state: h.state, inner: h.inner.WithAttrs(attrs)}
}

func (h captureHandler) WithGroup(name string) slog.Handler {
	return captureHandler{state: h.state, inner: h.inner.WithGroup(name)}
}

// beginCapture starts holding back the records c accepts instead of emitting them.
func (c *captureState) beginCapture(capture Capture) {
	c.mu.Lock()
	c.capturing = true
	c.capture = capture
	c.held = nil
	c.mu.Unlock()
}

// endCapture stops holding records back; when replay is true the held records
// are emitted, in order, otherwise they are dropped. note, when not nil, is
// called right before a non-empty replay so it can introduce it.
func (c *captureState) endCapture(replay bool, note func()) {
	c.mu.Lock()
	held := c.held
	c.held = nil
	c.capturing = false
	c.mu.Unlock()
	if !replay || len(held) == 0 {
		return
	}
	if note != nil {
		note()
	}
	for _, h := range held {
		_ = h.handler.Handle(context.Background(), h.record)
	}
}

// ErrorAttrs returns err as a flat run of alternating key/value arguments,
// meant to be spread into a slog call: "error" holds err.Error(), followed by
// every oops .With(key, value) context entry attached anywhere in err's chain
// as a sibling pair (sql, position, detail, hint, sqlstate, mutation, ...).
// The stack trace is deliberately left out.
func ErrorAttrs(err error) []any {
	if err == nil {
		return nil
	}
	attrs := []any{"error", err.Error()}
	if oopsErr, ok := oops.AsOops(err); ok {
		keys := make([]string, 0, len(oopsErr.Context()))
		for k := range oopsErr.Context() {
			keys = append(keys, k)
		}
		sort.Strings(keys) // map order is random; keep the output stable
		for _, k := range keys {
			attrs = append(attrs, k, oopsErr.Context()[k])
		}
	}
	return attrs
}

// CleanupTimeout bounds the work done after a cancellation (rolling back,
// closing the connection). When it expires the connection is dropped and the
// database rolls back the open transaction by itself.
const CleanupTimeout = 5 * time.Second

// CleanupContext returns a context for cleanup work: it keeps the values of
// ctx but ignores its cancellation, and expires after CleanupTimeout. The
// caller must call the returned cancel function.
func CleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), CleanupTimeout)
}
