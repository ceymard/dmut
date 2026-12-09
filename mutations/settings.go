package mutations

import (
	"context"

	"github.com/ceymard/dmut/v3/mutations/engine"
)

// setSettings sets names to values for the rest of the transaction; a nil value is set empty.
func (r *Runner) setSettings(ctx context.Context, loc engine.Location, names []string, values []*string) error {
	texts := make([]string, len(values))
	for i, v := range values {
		if v != nil {
			texts[i] = *v
		}
	}
	return r.execAt(ctx, loc, `select set_config(n, v, true) from unnest($1::text[], $2::text[]) as t(n, v)`, names, texts)
}
