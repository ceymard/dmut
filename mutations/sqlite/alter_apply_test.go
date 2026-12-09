package sqlite

import (
	"context"
	"strings"
	"testing"

	"github.com/ceymard/dmut/v3/mutations/model"
)

const baseTable = `structural: true
sql:
  - create table t (id integer primary key, a int, b text default 'old', c int constraint ck check (c is null or c >= 0), d int)
  - create index tb on t (b)
  - seed: insert or replace into t values (1, 1, 'x', 10, null), (2, 2, 'y', 20, null), (3, 3, null, null, null)
  - create table u (id integer primary key)
`

// emulated is a mutation of every alter that SQLite lacks, in plain strings.
func emulated(statements ...string) map[string]string {
	text := "structural: true\ndeps: [base]\nsql:\n"
	for _, s := range statements {
		text += "  - " + s + "\n"
	}
	return map[string]string{"base.yml": baseTable, "alters.yml": text}
}

func TestInferredDownsOfEmulatedAltersRun(t *testing.T) {
	for name, statements := range map[string][]string{
		"add constraint unique":           {"alter table t add constraint k unique (a)"},
		"add constraint foreign key":      {"alter table t add constraint k foreign key (d) references u (id)"},
		"add constraint check":            {"alter table t add constraint k check (a > 0)"},
		"set default":                     {"alter table t alter column a set default 5"},
		"add column":                      {"alter table t add column e int default (1 + 1)"},
		"add column, no word column":      {"alter table t add e int default (abs(-1))"},
		"add column, plain":               {"alter table t add column e text"},
		"add stored column":               {"alter table t add column e int generated always as (a * 2) stored"},
		"several, in reverse":             {"alter table t add column e int default (3), add constraint k unique (e, id), alter column a set default 4"},
		"several, one after the other":    {"alter table t add column e int default (3)", "alter table t add constraint k unique (b)", "alter table t alter column a set default 4"},
		"rename and an emulated action":   {"alter table t add column e int default (1), rename column c to cc"},
		"add constraint after a rename":   {"alter table t rename column c to cc", "alter table t add constraint k unique (cc)"},
		"main schema":                     {"alter table main.t add constraint k unique (a)"},
		"quoted":                          {`alter table "t" add constraint "k k" unique ("a")`},
		"foreign key then unique, in one": {"alter table t add constraint k1 foreign key (d) references u (id), add constraint k2 unique (b)"},
	} {
		t.Run(name, func(t *testing.T) {
			path := dbPath(t)
			// With the test phase on, every statement goes up, down, and up again, rolled back each time.
			files := emulated(statements...)
			mustApply(t, path, map[string]string{"base.yml": baseTable})
			plain := everything(t, raw(t, path))
			mustApply(t, path, files)
			with := everything(t, raw(t, path))
			if strings.Join(plain, "\n") == strings.Join(with, "\n") {
				t.Errorf("the alters did nothing")
			}
			// The mutation goes away, and with it what it did.
			mustApply(t, path, map[string]string{"base.yml": baseTable})
			after := everything(t, raw(t, path))
			// pragma table_xinfo, foreign_key_list and index_list are back, and so are the rows.
			sameLines(t, "the database after the down", plain, after)
		})
	}
}

func TestADownThatLosesAnEarlierDefaultSaysSo(t *testing.T) {
	// The inferred down of SET DEFAULT is DROP DEFAULT, as in Postgres: it does not bring the earlier default back.
	path := dbPath(t)
	files := emulated("alter table t alter column b set default 'new'")
	mustApply(t, path, files)
	want(t, path, "select dflt_value from pragma_table_info('t') where name = 'b'", "'new'")
	mustApply(t, path, map[string]string{"base.yml": baseTable})
	want(t, path, "select dflt_value from pragma_table_info('t') where name = 'b'", "null")
}

func TestEmulatedAltersWithTheTestPhaseAndForce(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, emulated("alter table t add constraint k unique (a)"))
	exec(t, path, "insert into t (id, a, b) values (10, 10, 'z')")
	// The statement changes: its tail comes down and up again, in savepoints, with rows in the table.
	files := emulated("alter table t add constraint k unique (a)", "alter table t add column e int default (2 + 2)", "alter table t alter column b set default 'f'")
	l := &logs{}
	o := opts(l)
	o.Mode = model.ModeForce
	if err := Apply(context.Background(), path, []string{dir(t, files)}, o); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select id, a, e from t order by id", "1|1|4;2|2|4;3|3|4;10|10|4")
	want(t, path, "select count(*) from sqlite_schema where name = 'sqlite_autoindex_t_1'", "1")
	// A failing statement is undone, rows and schema, in force mode as well: the mutation is reapplied then.
	files = emulated("alter table t add constraint k unique (a)", "alter table t add column e int default (2 + 2)", "alter table t add constraint dup unique (b)")
	exec(t, path, "insert into t (id, a, b) values (11, 11, 'z')")
	err := Apply(context.Background(), path, []string{dir(t, files)}, opts(nil))
	failure(t, err, "alter table t add constraint dup unique (b)", "UNIQUE constraint failed: t.b")
	want(t, path, "select count(*) from t", "5")
}

func TestVerificationAfterAnEmulatedAlterSeesWhatItBreaks(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, map[string]string{
		"base.yml": baseTable,
		"c.yml":    "structural: true\ndeps: [base]\nsql:\n  - create table child (a int references t (a))\n",
		"k.yml":    "structural: true\ndeps: [base]\nsql:\n  - alter table t add constraint ka unique (a)\n",
	})
	// Dropping the unique key that the child points to leaves the foreign key without a parent key.
	err := apply(t, path, map[string]string{
		"base.yml": baseTable,
		"c.yml":    "structural: true\ndeps: [base]\nsql:\n  - create table child (a int references t (a))\n",
		"k.yml":    "structural: true\ndeps: [base]\nsql:\n  - seed: select 1\n",
	})
	failure(t, err, `"child"`, "foreign key")
	want(t, path, "select count(*) from sqlite_schema where name = 'sqlite_autoindex_t_1'", "1")
}
