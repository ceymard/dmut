package mutations

import (
	"net/url"

	"github.com/ceymard/dmut/v3/mutations/engine"
)

// IconKey is the attribute carrying the icon of a milestone record (see the Icon
// constants). The dmut CLI turns it into a prefix of the message in plain text
// logs and drops it from JSON logs; a handler that knows nothing about it just
// sees an ordinary string attribute.
const IconKey = engine.IconKey

// Icons of the milestones, passed as the IconKey attribute.
const (
	IconTestsStarted = engine.IconTestsStarted
	IconTestsPassed  = engine.IconTestsPassed
	IconNoErrors     = engine.IconNoErrors
	IconCommitted    = engine.IconCommitted
	IconRolledBack   = engine.IconRolledBack
	IconUp           = engine.IconUp   // a runnable going up
	IconDown         = engine.IconDown // a runnable going down
)

// Capture selects which records a capture holds back and how they are tagged.
type Capture = engine.Capture

// redactURI hides the password of a connection URI, so it can be logged.
// Anything that doesn't parse as a URI with a password is returned unchanged
// unless it can't be parsed at all, in which case it is dropped entirely.
func redactURI(uri string) string {
	u, err := url.Parse(uri)
	if err != nil {
		return "<unparsable uri>"
	}
	return u.Redacted()
}

// ErrorAttrs returns err as a flat run of alternating key/value arguments,
// meant to be spread into a slog call: "error" holds err.Error(), followed by
// every oops .With(key, value) context entry attached anywhere in err's chain
// as a sibling pair (sql, position, detail, hint, sqlstate, mutation, ...).
// The stack trace is deliberately left out.
func ErrorAttrs(err error) []any { return engine.ErrorAttrs(err) }
