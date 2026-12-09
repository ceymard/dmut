package engine

import (
	"context"
	"sort"

	"github.com/ceymard/dmut/v3/mutations/model"
)

// up runs the statements of m from index from, each with the settings it lists.
func (a *applier) up(ctx context.Context, ns string, m *model.Mutation, from int) error {
	for i := from; i < len(m.Statements); i++ {
		st := m.Statements[i]
		loc := Location{Namespace: ns, Mutation: m.Name, File: m.File, Position: i + 1}
		names := make([]string, len(st.Settings))
		values := make([]*string, len(st.Settings))
		for j, s := range st.Settings {
			names[j], values[j] = s.Name, a.values[s.Name]
		}
		if err := a.setSettings(ctx, loc, names, values); err != nil {
			return err
		}
		runs := 1
		if a.seedsTwice && st.Kind == model.KindSeed {
			runs = 2
		}
		for range runs {
			var err error
			switch {
			case st.Kind == model.KindCheck:
				err = a.b.Check(ctx, loc, st.Up)
			case st.Data != nil:
				err = a.b.ExecRows(ctx, loc, st.Up, st.Data)
			default:
				err = a.b.ExecStatement(ctx, loc, st.Up)
			}
			if err != nil {
				return err
			}
		}
		if err := a.clearSettings(ctx, loc, names); err != nil {
			return err
		}
	}
	return nil
}

// down runs the downs of the recorded statements of rec from the last one back to index from.
// Seeds and checks have none. A down sees the settings its statement saved, and nothing else.
func (a *applier) down(ctx context.Context, ns string, rec *model.RecordedMutation, from int) error {
	for i := len(rec.Statements) - 1; i >= from; i-- {
		st := rec.Statements[i]
		if st.Kind != model.KindReversible {
			continue
		}
		loc := Location{Namespace: ns, Mutation: rec.Name, File: rec.File, Position: i + 1}
		names := make([]string, 0, len(st.Saved))
		for name := range st.Saved {
			names = append(names, name)
		}
		sort.Strings(names)
		values := make([]*string, len(names))
		for j, name := range names {
			values[j] = st.Saved[name]
		}
		if err := a.setSettings(ctx, loc, names, values); err != nil {
			return err
		}
		if err := a.b.ExecStatement(ctx, loc, st.Down); err != nil {
			return err
		}
		if err := a.clearSettings(ctx, loc, names); err != nil {
			return err
		}
	}
	return nil
}
