package sqlite

import (
	"context"
	"strings"
	"testing"

	"github.com/ceymard/dmut/v3/mutations/model"
)

// family is a parent table whose rows are seeded, and a child table that points at it.
func family(parentColumns, seed, action string) map[string]string {
	return map[string]string{
		"p.yml": "structural: true\nsql:\n  - create table p (id integer primary key" + parentColumns + ")\n  - seed: " + seed + "\n",
		"c.yml": "structural: true\ndeps: [p]\nsql:\n  - create table c (id integer primary key, pid int references p (id) " + action + ")\n",
	}
}

const rows12 = "insert or replace into p (id) values (1), (2)"

func TestChildRowsSurviveTheirParentBeingRecreated(t *testing.T) {
	for _, action := range []string{"on delete cascade", "on delete set null", "on delete restrict", ""} {
		t.Run(action, func(t *testing.T) {
			path := dbPath(t)
			mustApply(t, path, family("", rows12, action))
			exec(t, path, "insert into c values (10, 1), (11, 1), (12, 2)")
			// The table of the parent changes, so it is dropped and made again, and its rows come back.
			mustApply(t, path, family(", name text", rows12, action))
			want(t, path, "select * from c order by id", "10|1;11|1;12|2")
			want(t, path, "select count(*) from p", "2")
			want(t, path, "select count(*) from pragma_table_info('p')", "2")
		})
	}
}

func TestChildRowsLeftWithoutAParentFailTheRun(t *testing.T) {
	for _, action := range []string{"on delete cascade", "on delete set null"} {
		t.Run(action, func(t *testing.T) {
			path := dbPath(t)
			mustApply(t, path, family("", rows12, action))
			exec(t, path, "insert into c values (10, 1), (11, 1), (12, 2)")
			// This time the parent's rows are others.
			err := apply(t, path, family(", name text", "insert or replace into p (id) values (7)", action))
			failure(t, err, "no parent", `"c"`, `"p"`, "pid")
			want(t, path, "select * from c order by id", "10|1;11|1;12|2")
			want(t, path, "select * from p order by id", "1;2")
			want(t, path, "select count(*) from pragma_table_info('p')", "1")
		})
	}
}

func TestForceFallsBackToReapplyingTheDependentsWhenTheVerificationFails(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, family("", rows12, "on delete cascade"))
	exec(t, path, "insert into c values (10, 1)")

	l := &logs{}
	o := opts(l)
	o.Mode = model.ModeForce
	files := family(", name text", "insert or replace into p (id) values (7)", "on delete cascade")
	if err := Apply(context.Background(), path, []string{dir(t, files)}, o); err != nil {
		t.Fatalf("%+v", err)
	}
	var fallback string
	for _, m := range l.messages(0) {
		if strings.HasPrefix(m, "the change failed, reapplying") {
			fallback = m
		}
	}
	if !strings.Contains(fallback, "no parent") {
		t.Errorf("the fallback comes from the verification: %q", fallback)
	}
	// The child was reapplied in full, as force says: its rows went with it.
	want(t, path, "select count(*) from c", "0")
	want(t, path, "select * from p", "7|null")
	want(t, path, "pragma foreign_key_check", "")
}

func TestOldProblemsAreWarningsAndNewOnesFail(t *testing.T) {
	path := dbPath(t)
	exec(t, path,
		"create table p (id integer primary key)",
		"create table c (id integer primary key, pid int references p (id))",
		"insert into c values (1, 99), (2, 99)",
		"create table gone (a)",
		"create view broken as select a from gone",
		"create table log (x)",
		"create trigger bad after insert on log begin insert into gone values (1); end",
		"drop table gone",
	)
	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": table})}, opts(l)); err != nil {
		t.Fatalf("%+v", err)
	}
	var warned []string
	for _, m := range l.messages(4) {
		if strings.HasPrefix(m, "the database was already broken") {
			warned = append(warned, m)
		}
	}
	if len(warned) != 4 {
		t.Errorf("want two violations, a view and a trigger warned about once each, got %v", warned)
	}
	want(t, path, "select count(*) from sqlite_master where name = 't'", "1")

	// One more orphan row is a new problem, even if the same constraint is already violated.
	err := apply(t, path, map[string]string{"a.yml": table, "b.yml": "sql:\n  - seed: insert into c values (3, 99)\n"})
	failure(t, err, "no parent")
	want(t, path, "select count(*) from c", "2")
}

func TestANewlyBrokenViewFailsTheRun(t *testing.T) {
	path := dbPath(t)
	files := func(columns string) map[string]string {
		return map[string]string{
			"t.yml": "structural: true\nsql:\n  - create table t (a" + columns + ")\n",
			"v.yml": "deps: [t]\nsql:\n  - create view v as select a, b from t\n",
		}
	}
	mustApply(t, path, files(", b"))
	err := apply(t, path, files(""))
	failure(t, err, "view", `"v"`, "no such column")
	want(t, path, "select sql from sqlite_master where name = 't'", "CREATE TABLE t (a, b)")
}

func TestANewlyBrokenTriggerFailsTheRun(t *testing.T) {
	for name, tc := range map[string]struct{ on, trigger, event string }{
		"insert":            {"t", "create trigger g after insert on t begin insert into u values (new.a); end", "insert"},
		"delete":            {"t", "create trigger g before delete on t begin insert into u values (old.a); end", "delete"},
		"update":            {"t", "create trigger g after update on t begin insert into u values (new.a); end", "update"},
		"update of":         {"t", "create trigger g after update of b on t begin insert into u values (new.a); end", "update"},
		"instead of":        {"v", "create trigger g instead of insert on v begin insert into u values (new.a); end", "insert"},
		"instead of update": {"v", "create trigger g instead of update of b on v begin insert into u values (new.a); end", "update"},
	} {
		t.Run(name, func(t *testing.T) {
			path := dbPath(t)
			files := func(withU bool) map[string]string {
				f := map[string]string{
					"t.yml": "structural: true\nsql:\n  - create table t (a, b)\n",
					"v.yml": "deps: [t]\nsql:\n  - create view v as select a, b from t\n",
					"g.yml": "deps: [t, v]\nsql:\n  - " + tc.trigger + "\n",
				}
				if withU {
					f["u.yml"] = "structural: true\nsql:\n  - create table u (a)\n"
				}
				return f
			}
			mustApply(t, path, files(true))
			// Without its table, the trigger fires into the void: that is a new problem.
			err := apply(t, path, files(false))
			failure(t, err, "trigger on "+quote(tc.on), "fires on "+tc.event, "no such table")
			want(t, path, "select count(*) from sqlite_master where name = 'u'", "1")
		})
	}
}

func TestViewsWithoutTriggersAreNotTriedForWriting(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{
		"t.yml": "structural: true\nsql:\n  - create table t (a, b, c as (a + 1), unique (a))\n",
		"v.yml": "deps: [t]\nsql:\n  - create view v as select a, b from t\n  - create trigger tv instead of insert on v begin insert into t (a, b) values (new.a, new.b); end\n",
		"g.yml": "deps: [t]\nsql:\n  - create trigger tg after update of b, c on t begin select 1; end\n  - create trigger td after delete on t begin select 1; end\n",
	})
	exec(t, path, "insert into v values (1, 2)")
	want(t, path, "select a, b, c from t", "1|2|2")
}

func TestAForeignKeyThatCannotBeCheckedIsAProblemOnlyWhenNew(t *testing.T) {
	path := dbPath(t)
	exec(t, path,
		"create table p (id)", // not unique: a foreign key to it is a mismatch
		"create table c (pid references p (id))",
		"insert into c values (1)",
	)
	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": table})}, opts(l)); err != nil {
		t.Fatalf("%+v", err)
	}
	if got := l.messages(4); len(got) == 0 || !strings.Contains(strings.Join(got, "\n"), "foreign key check of table") {
		t.Errorf("the baseline warns about it: %v", got)
	}

	other := dbPath(t)
	mustApply(t, other, map[string]string{"a.yml": table})
	err := apply(t, other, map[string]string{
		"a.yml": table,
		"b.yml": "structural: true\nsql:\n  - create table q (id)\n  - create table r (qid references q (id))\n  - seed: insert into r values (1)\n",
	})
	failure(t, err, "foreign key check of table")
}

func TestAMismatchInOneTableDoesNotHideOrphansInAnother(t *testing.T) {
	path := dbPath(t)
	exec(t, path,
		"create table p1 (id)", // a mismatch for c1, already there when the run begins
		"create table c1 (pid references p1 (id))",
		"create table p2 (id integer primary key)",
		"create table c2 (pid references p2 (id))",
		"insert into p2 values (1)",
		"insert into c2 values (1)",
	)
	files := map[string]string{"a.yml": table}
	mustApply(t, path, files)
	files["b.yml"] = "sql:\n  - seed: delete from p2\n"
	failure(t, apply(t, path, files), "table \"c2\"")
}

func TestForeignKeyViolationsOfATableWithoutRowidAreCountedNotNamed(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{
		"p.yml": "structural: true\nsql:\n  - create table p (id integer primary key)\n",
		"c.yml": "structural: true\ndeps: [p]\nsql:\n  - create table c (k text primary key, pid int references p (id)) without rowid\n",
	})
	exec(t, path, "insert into p values (1)", "insert into c values ('a', 1)")
	err := apply(t, path, map[string]string{
		"p.yml": "structural: true\nsql:\n  - create table p (id integer primary key)\n",
		"c.yml": "structural: true\ndeps: [p]\nsql:\n  - create table c (k text primary key, pid int references p (id)) without rowid\n",
		"d.yml": "sql:\n  - seed: insert or replace into c values ('b', 5)\n",
	})
	failure(t, err, "a row of table")
}

func TestDroppingAParentThatStillHasChildRowsFails(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{
		"p.yml": "structural: true\nsql:\n  - create table p (id integer primary key)\n  - seed: insert or ignore into p values (1)\n",
		"c.yml": "structural: true\ndeps: [p]\nsql:\n  - create table c (pid references p (id))\n  - seed: insert into c values (1)\n",
	})
	failure(t, apply(t, path, map[string]string{
		"c.yml": "structural: true\nsql:\n  - create table c (pid references p (id))\n  - seed: insert into c values (1)\n",
	}), "table \"c\"", "no parent")
	want(t, path, "select count(*) from p", "1")
}

// otherTable creates a table that none of the tests of this file have.
const otherTable = "structural: true\nsql:\n  - create table z (id integer primary key)\n"

func TestABrokenTriggerDoesNotHideANewlyBrokenOne(t *testing.T) {
	path := dbPath(t)
	exec(t, path,
		"create table t (a)", "create table u (a)",
		"create trigger bad after insert on t begin insert into gone values (1); end",
		"create trigger good after insert on t begin insert into u values (new.a); end",
	)
	// The trigger that is broken already is a warning, and the one that the run breaks is an error.
	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": otherTable})}, opts(l)); err != nil {
		t.Fatalf("%+v", err)
	}
	if got := strings.Join(l.messages(4), "\n"); !strings.Contains(got, `trigger "bad"`) || strings.Contains(got, `trigger "good"`) {
		t.Errorf("only the first trigger was broken: %v", got)
	}
	err := apply(t, path, map[string]string{"a.yml": otherTable, "b.yml": "structural: true\nsql:\n  - seed: drop table u\n"})
	failure(t, err, `trigger "good"`, "no such table")
	if strings.Contains(err.Error(), `trigger "bad"`) {
		t.Errorf("the trigger that was broken before is not news: %v", err)
	}
	want(t, path, "select count(*) from sqlite_master where name in ('u', 'good', 'bad')", "3")
}

func TestAProblemWhoseMessageChangedIsNew(t *testing.T) {
	path := dbPath(t)
	exec(t, path, "create view v as select a from gone")
	mustApply(t, path, map[string]string{"a.yml": otherTable})
	// The view was broken because its table was missing; with the table back, it is broken for another reason.
	err := apply(t, path, map[string]string{"a.yml": otherTable, "b.yml": "structural: true\nsql:\n  - create table gone (b)\n"})
	failure(t, err, `view "v"`, "no such column")
	want(t, path, "select count(*) from sqlite_master where name = 'gone'", "0")
}

func TestTheOtherTriggersOfATableAreBackAfterTheyWereLookedAtOneByOne(t *testing.T) {
	path := dbPath(t)
	exec(t, path,
		"create table t (a)",
		"create trigger bad after insert on t begin insert into gone values (1); end",
		"create trigger g2 after insert on t begin select 1; end",
		"create trigger g3 after update on t begin select 1; end",
		"create temp trigger g4 after insert on main.t begin select 1; end",
	)
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": otherTable})}, opts(nil)); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select name from sqlite_master where type = 'trigger' order by name", "bad;g2;g3")
}
