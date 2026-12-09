package engine

import (
	"context"
	"log/slog"
	"maps"
	"slices"

	"github.com/ceymard/dmut/v3/mutations/model"
	"github.com/samber/oops"
)

// applier is a run in progress.
type applier struct {
	b      Backend
	log    *slog.Logger
	opts   Options
	values settingValues
	// seedsTwice makes up() run each seed two times in a row, as the test phase does.
	seedsTwice bool
}

// newApplier starts a run on b.
func newApplier(b Backend, opts Options, values settingValues) *applier {
	return &applier{b: b, log: b.Log().Logger(), opts: opts, values: values}
}

// Apply applies the namespaces of project, in order, in one transaction. A namespace starts
// from the revision the database is at, or from its highest one on an empty database. The
// transaction is rolled back on error, and unless opts.Commit is set. The project must have
// been loaded with the dialect of b.
func Apply(ctx context.Context, b Backend, project *model.Project, opts Options) error {
	if err := checkProject(b, project); err != nil {
		return err
	}
	a := newApplier(b, opts, resolveSettings(project, opts))
	for _, w := range project.Warnings {
		a.log.Warn(w.Message, "file", w.File, "mutation", w.Mutation, "statement", w.Position)
	}
	return a.transact(ctx, func() error {
		for _, ns := range project.Namespaces {
			if err := a.applyNamespace(ctx, project, ns); err != nil {
				return err
			}
		}
		a.log.Info("no errors", IconKey, IconNoErrors)
		if opts.Commit {
			return b.Commit(ctx)
		}
		a.log.Info("rolling back, nothing to commit")
		return b.Rollback(ctx)
	})
}

// checkProject refuses a project that cannot run on b: one read as written, or with the
// dialect of another database. A project made by hand with no dialect is a Postgres one.
func checkProject(b Backend, project *model.Project) error {
	dialect := project.Dialect
	if dialect == nil {
		dialect = model.Postgres
	}
	switch {
	case dialect == model.Neutral:
		return oops.In("apply").Errorf("the project was read without a dialect and cannot be applied")
	case dialect != b.Dialect():
		return oops.In("apply").Errorf("the project was read as %s, and the database speaks %s", dialect, b.Dialect())
	}
	return nil
}

// transact runs body in a transaction, which body ends by committing or rolling back when it
// succeeds. If it fails, or the transaction cannot begin, the transaction is rolled back: a
// backend whose Begin failed ignores a Rollback it has no transaction for.
func (a *applier) transact(ctx context.Context, body func() error) (err error) {
	if err := a.b.Prepare(ctx); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := CleanupContext(ctx)
		defer cancel()
		if ferr := a.b.Finish(cleanup); ferr != nil {
			if err == nil {
				err = ferr
			} else {
				a.log.Warn("could not restore the connection", ErrorAttrs(ferr)...)
			}
		}
	}()
	// The rollback is deferred before Begin: a Begin that failed halfway may have left a transaction.
	defer func() {
		if err != nil {
			a.log.Info("rolling back", IconKey, IconRolledBack)
			cleanup, cancel := CleanupContext(ctx)
			defer cancel()
			_ = a.b.Rollback(cleanup)
		}
	}()
	if err := a.b.Begin(ctx); err != nil {
		return err
	}
	return body()
}

func (a *applier) applyNamespace(ctx context.Context, project *model.Project, ns *model.Namespace) error {
	_, current, err := a.b.LoadState(ctx, ns.Name)
	if err != nil {
		return err
	}
	if current > ns.Max {
		return oops.In("apply").With("namespace", ns.Name).With("revision", current).With("highest", ns.Max).
			Errorf("the database holds namespace %q at revision %d, but its files only go up to revision %d", ns.Name, current, ns.Max)
	}
	start := max(current, ns.Min)
	if current == 0 {
		start = ns.Max
		if a.opts.All {
			start = ns.Min
		} else {
			a.log.Info("no database mutations, applying highest local revision", "namespace", ns.Name, "revision", ns.Max)
		}
	}
	for n := start; n <= ns.Max; n++ {
		if rev, ok := ns.Revisions[n]; ok {
			if err := a.applyRevision(ctx, project, rev); err != nil {
				return err
			}
		}
	}
	return nil
}

// applyRevision carries the recorded state of a namespace to one revision.
func (a *applier) applyRevision(ctx context.Context, project *model.Project, rev *model.Revision) error {
	state, current, err := a.b.LoadState(ctx, rev.Namespace)
	if err != nil {
		return err
	}
	mode := a.opts.Mode
	if rev.Mode != "" {
		mode = rev.Mode
	}
	// A revision the database is already at is compared to what it recorded, which may be the
	// override entries and not the mutations that ran.
	target := rev
	if current == rev.Number {
		target = rev.AsApplied()
	}
	input := model.PlanInput{Recorded: state, Revision: target, Mode: mode, Settings: a.values.digests(rev.Namespace), Dialect: a.b.Dialect()}
	plan, err := model.BuildPlan(input)
	if err != nil {
		return err
	}

	// Every name a statement may read exists from now on, empty.
	names := usedSettingNames(project, state)
	if err := a.clearSettings(ctx, Location{}, names); err != nil {
		return err
	}

	if !plan.Runs() {
		a.log.Info("no changes to apply", "namespace", rev.Namespace, "revision", rev.Number)
	}
	if !plan.Empty() {
		a.log.Info("applying mutations", "namespace", rev.Namespace, "revision", rev.Number)
		if plan, err = a.run(ctx, rev, state, input, plan); err != nil {
			return err
		}
		if err := a.writeRecords(ctx, rev, state, plan); err != nil {
			return err
		}
	}
	if current != rev.Number || !plan.Empty() {
		if err := a.b.SetRevision(ctx, rev.Namespace, rev.Number); err != nil {
			return err
		}
	}
	if plan.Runs() && !a.opts.SkipTests {
		if err := a.testPhase(ctx, rev); err != nil {
			return err
		}
	}
	if err := a.recordOverrides(ctx, rev); err != nil {
		return err
	}
	// What is recorded in place of what ran must round-trip as well.
	if set := rev.OverrideSet(); set != nil && !a.opts.SkipTests {
		return a.testPhase(ctx, set)
	}
	return nil
}

// run executes the plan. In the mode force, a failing plan is rolled back and tried again with
// the mutations that needed a down, and their dependents, reapplied in full. It returns the plan
// that ran.
func (a *applier) run(ctx context.Context, rev *model.Revision, state model.State, input model.PlanInput, plan *model.Plan) (*model.Plan, error) {
	if a.opts.Override && rev.Namespace != DmutNamespace {
		return plan, nil
	}
	if input.Mode != model.ModeForce {
		return plan, a.execute(ctx, rev, state, plan)
	}

	const savepoint = "dmut_attempt"
	if err := a.b.SavePoint(ctx, savepoint); err != nil {
		return nil, err
	}
	err := a.execute(ctx, rev, state, plan)
	if err == nil {
		return plan, a.b.ReleaseSavepoint(ctx, savepoint)
	}
	var forced []string
	for _, step := range plan.Downs {
		if step.Kind == model.StepTail || step.Kind == model.StepReapply {
			forced = append(forced, step.Mutation)
		}
	}
	if len(forced) == 0 {
		return nil, err
	}
	a.log.Info("the change failed, reapplying the mutations that went down and their dependents", append([]any{"namespace", rev.Namespace, "revision", rev.Number}, ErrorAttrs(err)...)...)
	if err := a.b.RollbackToSavepoint(ctx, savepoint); err != nil {
		return nil, err
	}
	input.ForceFull = forced
	if plan, err = model.BuildPlan(input); err != nil {
		return nil, err
	}
	if err := a.execute(ctx, rev, state, plan); err != nil {
		return nil, err
	}
	return plan, a.b.ReleaseSavepoint(ctx, savepoint)
}

// execute runs the downs, then the ups, of a plan, and has the backend verify the result.
func (a *applier) execute(ctx context.Context, rev *model.Revision, state model.State, plan *model.Plan) error {
	for _, step := range plan.Downs {
		a.logStep(rev, step, "down", IconDown, state[step.Mutation].Structural)
		if err := a.down(ctx, rev.Namespace, state[step.Mutation], step.From); err != nil {
			return err
		}
	}
	for _, step := range plan.Ups {
		m, _ := rev.Mutation(step.Mutation)
		a.logStep(rev, step, "up", IconUp, m.Structural)
		if err := a.up(ctx, rev.Namespace, m, step.From); err != nil {
			return err
		}
	}
	return a.b.Verify(ctx)
}

func (a *applier) logStep(rev *model.Revision, step model.Step, dir, icon string, structural bool) {
	attrs := []any{IconKey, icon, "namespace", rev.Namespace, "revision", rev.Number, "mutation", step.Mutation, "dir", dir}
	if structural {
		attrs = append(attrs, "structural", true)
	}
	if step.Reason != "" {
		attrs = append(attrs, "reason", step.Reason, "cause", step.Cause)
	}
	a.log.Info("run", attrs...)
}

// recordOf is what is stored for m: its statements with their digests and saved settings.
func (a *applier) recordOf(rev *model.Revision, m *model.Mutation) *model.RecordedMutation {
	rec := model.Record(m, rev.Number, a.values.digests(rev.Namespace))
	for i := range rec.Statements {
		rec.Statements[i].Saved = a.values.saved(m, i)
	}
	return rec
}

// writeRecords makes the stored state match the plan that ran: it forgets the statements that
// went down, records the new mutations and the changed rows, and records the statements that went up.
func (a *applier) writeRecords(ctx context.Context, rev *model.Revision, state model.State, plan *model.Plan) error {
	var removed []string
	for _, step := range plan.Downs {
		switch step.Kind {
		case model.StepRemove:
			removed = append(removed, step.Mutation)
		default:
			if err := a.b.DeleteStatementsFrom(ctx, rev.Namespace, step.Mutation, step.From); err != nil {
				return err
			}
		}
	}
	if err := a.b.DeleteMutations(ctx, rev.Namespace, removed); err != nil {
		return err
	}

	saved := map[string]bool{}
	for _, name := range plan.Save {
		saved[name] = true
	}
	ups := map[string]model.Step{}
	// named holds each mutation to write once, whether it is saved, has ups, or both.
	named := maps.Clone(saved)
	for _, step := range plan.Ups {
		ups[step.Mutation] = step
		named[step.Mutation] = true
		if state[step.Mutation] == nil {
			saved[step.Mutation] = true
		}
	}
	names := slices.Sorted(maps.Keys(named))
	for _, name := range names {
		m, _ := rev.Mutation(name)
		rec := a.recordOf(rev, m)
		if saved[name] {
			if err := a.b.SaveMutation(ctx, rev.Namespace, rec); err != nil {
				return err
			}
		}
		if step, ok := ups[name]; ok {
			if err := a.b.InsertStatements(ctx, rev.Namespace, name, step.From, rec.Statements[step.From:]); err != nil {
				return err
			}
		}
	}
	return nil
}

// recordOverrides applies the bookkeeping of a revision: the mutations in delete: are forgotten
// without running anything, and those in override: are recorded in place of what ran.
func (a *applier) recordOverrides(ctx context.Context, rev *model.Revision) error {
	if err := a.b.DeleteMutations(ctx, rev.Namespace, rev.Delete); err != nil {
		return err
	}
	deleted := map[string]bool{}
	for _, name := range rev.Delete {
		deleted[name] = true
	}
	for _, m := range rev.Override {
		if deleted[m.Name] {
			continue
		}
		rec := a.recordOf(rev, m)
		if err := a.b.DeleteStatementsFrom(ctx, rev.Namespace, m.Name, 0); err != nil {
			return err
		}
		if err := a.b.SaveMutation(ctx, rev.Namespace, rec); err != nil {
			return oops.In("apply").With("mutation", m.Name).Wrap(err)
		}
		if err := a.b.InsertStatements(ctx, rev.Namespace, m.Name, 0, rec.Statements); err != nil {
			return err
		}
	}
	return nil
}

// DownNamespace takes every recorded mutation of a namespace down, in reverse dependency order,
// and forgets them, in one transaction that is committed only if commit is set. dmut's own
// namespace cannot be taken down.
func DownNamespace(ctx context.Context, b Backend, namespace string, commit bool) error {
	if namespace == DmutNamespace {
		return oops.In("down").Errorf("the namespace %s holds dmut's own state and cannot be taken down", namespace)
	}
	a := newApplier(b, Options{}, nil)
	return a.transact(ctx, func() error {
		state, current, err := b.LoadState(ctx, namespace)
		if err != nil {
			return err
		}
		empty := &model.Revision{Namespace: namespace, Number: current}
		plan, err := model.BuildPlan(model.PlanInput{Recorded: state, Revision: empty, Mode: model.ModeNormal, Dialect: b.Dialect()})
		if err != nil {
			return err
		}
		if err := a.clearSettings(ctx, Location{}, usedSettingNames(&model.Project{}, state)); err != nil {
			return err
		}
		if err := a.execute(ctx, empty, state, plan); err != nil {
			return err
		}
		if err := a.writeRecords(ctx, empty, state, plan); err != nil {
			return err
		}
		if commit {
			return b.Commit(ctx)
		}
		a.log.Info("rolling back, dry run")
		return b.Rollback(ctx)
	})
}
