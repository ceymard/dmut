package sqlite

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const table = "structural: true\nsql:\n  - create table t (id integer primary key, name text)\n"

func TestFirstApplyCreatesTheDatabaseAndTheRecords(t *testing.T) {
	path := dbPath(t)
	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": table})}, opts(l)); err != nil {
		t.Fatalf("%+v", err)
	}
	if !l.has("creating the database") || !l.has("committed") {
		t.Errorf("expected the creation and the commit to be logged: %v", l.messages(0))
	}
	want(t, path, "select name from sqlite_master where type = 'table' order by name", "__dmut_deps;__dmut_mutations;__dmut_statements;t")
	want(t, path, "select namespace, name, revision, structural from __dmut_mutations order by namespace, name", "|a|1|1;__dmut__|dmut.deps|1|1;__dmut__|dmut.mutations|1|1;__dmut__|dmut.statements|1|1")
	want(t, path, "select position, kind, up, down from __dmut_statements where mutation = 'a'", "1|reversible|create table t (id integer primary key, name text)|DROP table t;")
	want(t, path, "select reapply_on from __dmut_mutations where name = 'a'", "null")
}

func TestReapplyDoesNothingAndAppendRunsOnlyTheNewStatement(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{"a.yml": table})
	exec(t, path, "insert into t values (1, 'kept')")

	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": table})}, opts(l)); err != nil {
		t.Fatal(err)
	}
	if !l.has("no changes to apply") {
		t.Errorf("a second run changes nothing: %v", l.messages(0))
	}

	mustApply(t, path, map[string]string{"a.yml": table + "  - create index t_name on t (name)\n"})
	want(t, path, "select * from t", "1|kept")
	want(t, path, "select name from sqlite_master where type = 'index' and name = 't_name'", "t_name")
	want(t, path, "select count(*) from __dmut_statements where mutation = 'a'", "2")
}

func TestAChangedTailGoesDownAndUp(t *testing.T) {
	path := dbPath(t)
	files := func(extra string) map[string]string {
		return map[string]string{"a.yml": table + "  - create index t_name on t (name)\n" + extra}
	}
	mustApply(t, path, files("  - create index t_id2 on t (id, name)\n"))
	exec(t, path, "insert into t values (1, 'kept')")
	// The second statement changes: it and the one after it are redone, the table stays.
	mustApply(t, path, map[string]string{"a.yml": table + "  - create index t_name on t (name desc)\n  - create index t_id2 on t (id, name)\n"})
	want(t, path, "select * from t", "1|kept")
	want(t, path, "select sql from sqlite_master where name = 't_name'", "CREATE INDEX t_name on t (name desc)")
	want(t, path, "select count(*) from __dmut_statements where mutation = 'a'", "3")
}

func TestARemovedMutationIsTakenDownAndForgotten(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{"a.yml": table, "b.yml": "structural: true\nsql:\n  - create table b (x)\n"})
	mustApply(t, path, map[string]string{"a.yml": table})
	want(t, path, "select name from sqlite_master where type = 'table' and name in ('t', 'b') order by name", "t")
	want(t, path, "select count(*) from __dmut_mutations where name = 'b'", "0")
	want(t, path, "select count(*) from __dmut_statements where mutation = 'b'", "0")
	want(t, path, "select count(*) from __dmut_deps where mutation = 'b'", "0")
}

func TestNoRecordIsLeftOrphanWhenForeignKeysAreOff(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{
		"a.yml": table,
		"b.yml": "deps: [a]\nstructural: true\nsql:\n  - create table b (x)\n  - create table c (y)\n",
	})
	// A change of the tail deletes statements; a removal deletes the mutation, its statements and its dependencies.
	mustApply(t, path, map[string]string{"a.yml": table, "b.yml": "deps: [a]\nstructural: true\nsql:\n  - create table b (x)\n"})
	want(t, path, "select count(*) from __dmut_statements where mutation = 'b'", "1")
	mustApply(t, path, map[string]string{"a.yml": table})
	want(t, path, "select count(*) from __dmut_statements s where not exists (select 1 from __dmut_mutations m where m.namespace = s.namespace and m.name = s.mutation)", "0")
	want(t, path, "select count(*) from __dmut_deps s where not exists (select 1 from __dmut_mutations m where m.namespace = s.namespace and m.name = s.mutation)", "0")
	want(t, path, "select count(*) from __dmut_deps", "2")
	want(t, path, "pragma foreign_key_check", "")
}

func TestViewsAndTriggersAreReappliedThroughTheirDependencies(t *testing.T) {
	path := dbPath(t)
	files := func(extra string) map[string]string {
		return map[string]string{
			"t.yml": table,
			"l.yml": "structural: true\nsql:\n  - create table log (id)\n",
			"v.yml": "deps: [t]\nsql:\n  - create view v as select id, name from t\n" + extra,
			"w.yml": "deps: [v]\nreapply_on: [dep_appended]\nsql:\n  - create view w as select * from v\n",
			"g.yml": "deps: [t, l, v]\nreapply_on: [dep_appended]\nsql:\n  - |\n    create trigger g after insert on t begin\n      insert into log values (new.id);\n    end\n",
		}
	}
	mustApply(t, path, files(""))
	exec(t, path, "insert into t values (1, 'a')")
	want(t, path, "select * from log", "1")
	want(t, path, "select * from w", "1|a")

	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, files("  - seed: select 1\n"))}, opts(l)); err != nil {
		t.Fatalf("%+v", err)
	}
	exec(t, path, "insert into t values (2, 'b')")
	want(t, path, "select * from log", "1;2")
	want(t, path, "select * from w order by 1", "1|a;2|b")
	reapplied := map[string]bool{}
	for _, m := range l.messages(0) {
		if strings.HasPrefix(m, "run ") && strings.Contains(m, "reason=dep_appended cause=v") && strings.Contains(m, "dir=up") && !strings.Contains(m, "phase=test") {
			for _, name := range []string{"w", "g"} {
				if strings.Contains(m, "mutation="+name+" ") {
					reapplied[name] = true
				}
			}
		}
	}
	if !reapplied["w"] || !reapplied["g"] {
		t.Errorf("the view and the trigger are reapplied because v had a statement appended: %v", l.messages(0))
	}
}

func TestSafeRefusesAChangeThatIsNotAnAppend(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{"a.yml": table})
	err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": "structural: true\nsql:\n  - create table t (id integer primary key)\n"})},
		Options{Commit: true, Mode: "safe"})
	failure(t, err, "safe")
	want(t, path, "select sql from sqlite_master where name = 't'", "CREATE TABLE t (id integer primary key, name text)")
}

func TestDryRunRollsBackOnAnExistingFileAndHappensInMemoryOnAMissingOne(t *testing.T) {
	files := []string{dir(t, map[string]string{"a.yml": table})}
	path := dbPath(t)
	mustApply(t, path, map[string]string{"b.yml": "structural: true\nsql:\n  - create table b (x)\n"})
	if err := Apply(context.Background(), path, files, Options{}); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select count(*) from sqlite_master where name = 't'", "0")
	want(t, path, "select count(*) from __dmut_mutations where name = 'a'", "0")

	missing := dbPath(t)
	l := &logs{}
	if err := Apply(context.Background(), missing, files, Options{Logger: opts(l).Logger}); err != nil {
		t.Fatalf("%+v", err)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Errorf("a dry run creates nothing: %v", err)
	}
	if !l.has("the database does not exist: a dry run happens in memory and creates nothing") {
		t.Errorf("the dry run says so: %v", l.messages(0))
	}
}

func TestDownTakesANamespaceDown(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{"a.yml": table, "b.yml": "deps: [a]\nsql:\n  - create view v as select * from t\n"})
	exec(t, path, "insert into t values (1, 'a')")
	if err := Down(context.Background(), path, "", Options{}); err != nil {
		t.Fatal(err)
	}
	want(t, path, "select count(*) from sqlite_master where name in ('t', 'v')", "2") // a dry run
	if err := Down(context.Background(), path, "", Options{Commit: true}); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select name from sqlite_master where name in ('t', 'v')", "")
	want(t, path, "select count(*) from __dmut_mutations where namespace = ''", "0")

	failure(t, Down(context.Background(), path, "__dmut__", Options{Commit: true}), "cannot be taken down")
	failure(t, Down(context.Background(), dbPath(t), "", Options{Commit: true}), "does not exist")
}

func TestATestPhaseFailsForABadDown(t *testing.T) {
	path := dbPath(t)
	err := apply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - up: create table t (id)\n    down: drop table nothing_here\n"})
	failure(t, err, "test phase", "nothing_here")
	want(t, path, "select count(*) from sqlite_master where name = 't'", "0")
}

func TestSeedsRunTwiceInTheTestPhase(t *testing.T) {
	path := dbPath(t)
	seed := "structural: true\nsql:\n  - create table t (id primary key)\n  - seed: insert into t values (1)\n"
	err := apply(t, path, map[string]string{"a.yml": seed})
	failure(t, err, "test phase")
	want(t, path, "select count(*) from sqlite_master where name = 't'", "0")

	mustApply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - create table t (id primary key)\n  - seed: insert or ignore into t values (1)\n"})
	want(t, path, "select * from t", "1")
	// And they run again with every run that goes up.
	exec(t, path, "delete from t")
	mustApply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - create table t (id primary key)\n  - seed: insert or ignore into t values (1)\n  - seed: insert or ignore into t values (2)\n"})
	want(t, path, "select * from t order by 1", "2")
}

func TestSkipTestsSkipsTheTestPhase(t *testing.T) {
	bad := map[string]string{"a.yml": "structural: true\nsql:\n  - up: create table t (id)\n    down: drop table nothing_here\n"}
	path := dbPath(t)
	l := &logs{}
	o := opts(l)
	o.SkipTests = true
	if err := Apply(context.Background(), path, []string{dir(t, bad)}, o); err != nil {
		t.Fatalf("%+v", err)
	}
	if l.has("performing tests") {
		t.Error("the test phase did not run")
	}
	want(t, path, "select count(*) from sqlite_master where name = 't'", "1")
}

func TestChecks(t *testing.T) {
	for check, outcome := range map[string]string{
		"select 1":                    "",
		"select count(*) = 0 from t":  "",
		"select 0":                    "check failed",
		"select 2":                    "integer 0 or 1",
		"select null":                 "null",
		"select 'yes'":                "text",
		"select 1.0":                  "real",
		"select 1 union all select 1": "exactly one row, got 2",
		"select 1 where 0":            "exactly one row, got 0",
		"select 1, 1":                 "one column, got 2",
		"select count(*) > 5 from t":  "check failed",
		"with x(a) as (select 1) select a from x": "",
	} {
		path := dbPath(t)
		err := apply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - create table t (id)\n  - check: " + check + "\n"})
		if outcome == "" {
			if err != nil {
				t.Errorf("%s: %+v", check, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), outcome) {
			t.Errorf("%s: want an error with %q, got %v", check, outcome, err)
		}
		want(t, path, "select count(*) from sqlite_master where name = 't'", "0")
	}
}

func TestDataRowsAreTextAndBindByNumber(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{"a.yml": `structural: true
sql:
  - create table t (a, b integer, c text, d blob, e real)
  - seed: |
      insert or replace into t (a, b, c, d, e) values ($2, $1, '$1 $$', $4, $3) -- $9
    data:
      - [7, a, 1.5, x]
      - [8, null, null, null]
`})
	// Text is converted by the affinity of its column: an integer column holds 7, a column with no
	// type or a blob one keeps the text.
	want(t, path, "select typeof(a), a, typeof(b), b, c, typeof(d), typeof(e) from t order by b is null, b", "text|a|integer|7|$1 $$|text|real;null|null|integer|8|$1 $$|null|null")
}

func TestSettingsAndCommentOnAreRefused(t *testing.T) {
	path := dbPath(t)
	failure(t, apply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - seed: select 1\n    settings: [dmut.env.X]\n"}), "settings are not available")
	failure(t, apply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - comment on table t is 'x'\n"}), "COMMENT ON")
	failure(t, apply(t, path, map[string]string{"a.yml": "structural: true\nsql:\n  - up: comment on table t is 'x'\n    down: select 1\n"}), "COMMENT ON")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the load fails before the database is touched: %v", err)
	}
}

func TestTriggersWithBodiesWorkEverywhere(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{
		"a.yml": `structural: true
sql:
  - create table t (id integer primary key, n int)
  - create table log (msg text)
  - up: |
      create trigger tg after insert on t when case when new.n is null then 0 else 1 end
      begin
        insert into log values ('one;' || new.id);
        update t set n = case when n > 5 then 5 else n end where id = new.id;
        insert into log select 'end' where new.n is not null;
      end;
      create trigger tg2 before delete on t begin select 1; end;
      create view lv as select * from log
    down: |
      drop view lv;
      drop trigger tg2;
      drop trigger tg
  - create trigger "end" after update of n on t begin insert into log values ('upd'); end
`})
	exec(t, path, "insert into t values (1, 9)", "update t set n = 1")
	want(t, path, "select * from log order by rowid", "one;1;upd;end;upd")
	want(t, path, "select n from t", "1")
}

func TestPathsAreNotDSNs(t *testing.T) {
	for _, name := range []string{"with space.db", "q?mark.db", "hash#tag.db", "percent%20.db", "a=b.db", "x&y.db", "uni é.db"} {
		path := filepath.Join(t.TempDir(), name)
		mustApply(t, path, map[string]string{"a.yml": table})
		if _, err := os.Stat(path); err != nil {
			t.Errorf("%s: the file must be where the path says: %v", name, err)
		}
		want(t, path, "select count(*) from sqlite_master where name = 't'", "1")
		// And the file is found again by name.
		mustApply(t, path, map[string]string{"a.yml": table + "  - create index i on t (name)\n"})
		want(t, path, "select count(*) from sqlite_master where name = 'i'", "1")
	}
}

func TestMemoryDatabase(t *testing.T) {
	if err := Apply(context.Background(), ":memory:", []string{dir(t, map[string]string{"a.yml": table})}, Options{Commit: true}); err != nil {
		t.Fatalf("%+v", err)
	}
}

// The recorded text must be hashed as the new one is: with the Postgres lexer, a backtick made
// an unchanged table look edited, and every run dropped it.
func TestUnchangedStatementsThatPostgresReadsDifferentlyStayInPlace(t *testing.T) {
	for name, create := range map[string]string{
		"backticks":       "create table `t` (`id` integer primary key, name text)",
		"backtick quote":  "create table t (id integer primary key, name text, `it's` int)",
		"blob":            "create table t (id integer primary key, name text, b blob default x'00ff')",
		"dollar":          "create table t (id integer primary key, name text, a$b$ int)",
		"doc comment":     "create table t (--? the key\n id integer primary key, name text /*? the name */)",
		"nested comment":  "create table t (id integer primary key, /* /* */ name text)",
		"brackets":        "create table [t] ([id] integer primary key, [name] text)",
		"non ascii":       "create table t (id integer primary key, name text, \u00e9t\u00e9 int)",
		"json arrow":      "create table t (id integer primary key, name text, j text check (j ->> '$.a' is not 1))",
		"trailing dashes": "create table t (id integer primary key, name text -- end\n)",
	} {
		t.Run(name, func(t *testing.T) {
			path := dbPath(t)
			file := "structural: true\nsql:\n  - " + strconv.Quote(create) + "\n"
			mustApply(t, path, map[string]string{"a.yml": file})
			exec(t, path, "insert into t (id, name) values (1, 'kept')")
			l := &logs{}
			if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": file})}, opts(l)); err != nil {
				t.Fatalf("%+v", err)
			}
			if !l.has("no changes to apply") {
				t.Errorf("a second run changes nothing: %v", l.messages(0))
			}
			mustApply(t, path, map[string]string{"a.yml": file + "  - create index t_name on t (name)\n"})
			want(t, path, "select id, name from t", "1|kept")
		})
	}
}
