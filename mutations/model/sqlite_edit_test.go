package model

import (
	"strings"
	"testing"
)

// edited applies the actions of an ALTER TABLE statement to a CREATE TABLE text, as the copy of
// a table does. An action that SQLite does itself is left out and its text is returned apart.
func edited(t *testing.T, create, alter string) (text string, native []string, err error) {
	t.Helper()
	parts, err := SQLite.Split(alter)
	if err != nil || len(parts) != 1 {
		t.Fatalf("%s: %v", alter, err)
	}
	at, err := ParseAlterTable(parts[0])
	if err != nil || at == nil {
		return "", nil, err
	}
	ed, err := NewTableEditor(create)
	if err != nil {
		return "", nil, err
	}
	for _, a := range at.Actions {
		route, err := ed.Route(a)
		if err != nil {
			return "", nil, err
		}
		switch route {
		case RouteNative:
			native = append(native, a.Native)
		case RouteCopy:
			if err := ed.Apply(a); err != nil {
				return "", nil, err
			}
		}
	}
	return ed.SQL(), native, nil
}

func TestEditTable(t *testing.T) {
	for _, tc := range []struct{ name, create, alter, want string }{
		// Unique constraints, added and dropped.
		{"add unique", "CREATE TABLE t (a int, b text)", "alter table t add constraint k unique (a, b)",
			"CREATE TABLE t (a int, b text, constraint k unique (a, b))"},
		{"add unique with no name", "CREATE TABLE t (a int)", "alter table t add unique (a)", "CREATE TABLE t (a int, unique (a))"},
		{"add unique after table constraints", "CREATE TABLE t (a int, b, primary key (a), check (b > 0))", "alter table t add constraint k unique (b)",
			"CREATE TABLE t (a int, b, primary key (a), check (b > 0), constraint k unique (b))"},
		{"add unique before a comment and the paren", "CREATE TABLE t (a int -- the key\n)", "alter table t add constraint k unique (a)",
			"CREATE TABLE t (a int, constraint k unique (a) -- the key\n)"},
		{"add unique before a block comment", "CREATE TABLE t (a int /* x, y) */ )", "alter table t add constraint k unique (a)",
			"CREATE TABLE t (a int, constraint k unique (a) /* x, y) */ )"},
		{"add unique with a quoted name", "CREATE TABLE t (\"a b\" int)", "alter table t add constraint \"my key\" unique (\"a b\")",
			"CREATE TABLE t (\"a b\" int, constraint \"my key\" unique (\"a b\"))"},
		{"drop a table unique", "CREATE TABLE t (a int, b, constraint k unique (a), constraint j unique (b))", "alter table t drop constraint k",
			"CREATE TABLE t (a int, b, constraint j unique (b))"},
		{"drop the last table unique", "CREATE TABLE t (a int, b, constraint k unique (a), constraint j unique (b))", "alter table t drop constraint j",
			"CREATE TABLE t (a int, b, constraint k unique (a))"},
		{"drop the only table unique", "CREATE TABLE t (a int, constraint k unique (a))", "alter table t drop constraint k", "CREATE TABLE t (a int)"},
		{"drop a unique case-insensitively", "CREATE TABLE t (a int, constraint \"Kk\" unique (a))", "alter table t drop constraint kK", "CREATE TABLE t (a int)"},
		{"drop a unique between constraints with no comma", "CREATE TABLE t (a, b, check (a > 0) constraint k unique (a) check (b > 0))", "alter table t drop constraint k",
			"CREATE TABLE t (a, b, check (a > 0) check (b > 0))"},
		{"drop the last of constraints with no comma", "CREATE TABLE t (a, b, check (a > 0) constraint k unique (a))", "alter table t drop constraint k",
			"CREATE TABLE t (a, b, check (a > 0))"},
		{"drop a unique with a comment before the comma", "CREATE TABLE t (a, constraint k unique (a) -- x\n, check (a > 0))", "alter table t drop constraint k",
			"CREATE TABLE t (a,  -- x\ncheck (a > 0))"},
		{"drop a unique in a column", "CREATE TABLE t (a int constraint k unique not null, b)", "alter table t drop constraint k",
			"CREATE TABLE t (a int not null, b)"},
		{"drop a unique in a column with on conflict", "CREATE TABLE t (a int constraint k unique on conflict replace, b)", "alter table t drop constraint k",
			"CREATE TABLE t (a int, b)"},
		{"drop a unique with if exists", "CREATE TABLE t (a int constraint k unique)", "alter table t drop constraint if exists k", "CREATE TABLE t (a int)"},
		{"drop a unique with restrict", "CREATE TABLE t (a int constraint k unique)", "alter table t drop constraint k restrict", "CREATE TABLE t (a int)"},
		{"drop a unique with a name that has a dot", "CREATE TABLE t (a int constraint \"a.b\" unique)", "alter table t drop constraint \"a.b\"", "CREATE TABLE t (a int)"},
		{"drop a missing constraint if exists", "CREATE TABLE t (a int)", "alter table t drop constraint if exists k", "CREATE TABLE t (a int)"},

		// Foreign keys.
		{"add a foreign key", "CREATE TABLE t (a int)", "alter table t add constraint fk foreign key (a) references p (id) on delete cascade deferrable initially deferred",
			"CREATE TABLE t (a int, constraint fk foreign key (a) references p (id) on delete cascade deferrable initially deferred)"},
		{"add a foreign key with no name", "CREATE TABLE t (a int)", "alter table t add foreign key (a) references p", "CREATE TABLE t (a int, foreign key (a) references p)"},

		// Defaults.
		{"set a default", "CREATE TABLE t (a int, b text)", "alter table t alter column b set default 'x'", "CREATE TABLE t (a int, b text default ('x'))"},
		{"set a default with no type", "CREATE TABLE t (a, b)", "alter table t alter b set default 1", "CREATE TABLE t (a, b default (1))"},
		{"set a default before constraints", "CREATE TABLE t (a int not null primary key)", "alter table t alter column a set default 1",
			"CREATE TABLE t (a int default (1) not null primary key)"},
		{"set a default keeps a parenthesized expression", "CREATE TABLE t (a int)", "alter table t alter column a set default (abs(-2))", "CREATE TABLE t (a int default (abs(-2)))"},
		{"set a default that is only partly parenthesized", "CREATE TABLE t (a int)", "alter table t alter column a set default (1) + (2)", "CREATE TABLE t (a int default ((1) + (2)))"},
		{"set a default replaces one", "CREATE TABLE t (a int default 1 not null)", "alter table t alter column a set default 2", "CREATE TABLE t (a int default (2) not null)"},
		{"set a default replaces a negative one", "CREATE TABLE t (a int default -1.5e-3 not null)", "alter table t alter column a set default 2", "CREATE TABLE t (a int default (2) not null)"},
		{"set a default replaces a default with a name", "CREATE TABLE t (a int constraint d default (1+1), b)", "alter table t alter column a set default 'x'", "CREATE TABLE t (a int constraint d default ('x'), b)"},
		{"set a default replaces a string with a comma", "CREATE TABLE t (a text default 'a, (b' not null, b)", "alter table t alter column a set default ''", "CREATE TABLE t (a text default ('') not null, b)"},
		{"set a default replaces default null", "CREATE TABLE t (a int default null not null)", "alter table t alter column a set default 3", "CREATE TABLE t (a int default (3) not null)"},
		{"set a default replaces current_timestamp", "CREATE TABLE t (a default current_timestamp)", "alter table t alter column a set default 3", "CREATE TABLE t (a default (3))"},
		{"set a default after a foreign key", "CREATE TABLE t (a int references p (id) on delete set null)", "alter table t alter column a set default 3",
			"CREATE TABLE t (a int default (3) references p (id) on delete set null)"},
		{"set a default on a column with a multi-word type", "CREATE TABLE t (a unsigned big int collate nocase)", "alter table t alter column a set default 3",
			"CREATE TABLE t (a unsigned big int default (3) collate nocase)"},
		{"set a default with an expression and a comment", "CREATE TABLE t (a int)", "alter table t alter column a set default 1 /* one */ + 2", "CREATE TABLE t (a int default (1 /* one */ + 2))"},
		{"drop a default", "CREATE TABLE t (a int default 1 not null, b)", "alter table t alter column a drop default", "CREATE TABLE t (a int not null, b)"},
		{"drop a default with a name", "CREATE TABLE t (a int constraint d default (1) not null)", "alter table t alter column a drop default", "CREATE TABLE t (a int not null)"},
		{"drop a default that is not there", "CREATE TABLE t (a int not null)", "alter table t alter column a drop default", "CREATE TABLE t (a int not null)"},
		{"a column named like a keyword", "CREATE TABLE t (key, \"primary\" text default 1, action, match)", "alter table t alter column \"primary\" drop default", "CREATE TABLE t (key, \"primary\" text, action, match)"},

		// Types.
		{"change a type", "CREATE TABLE t (a int, b text)", "alter table t alter column a type bigint", "CREATE TABLE t (a bigint, b text)"},
		{"set data type", "CREATE TABLE t (a int, b text)", "alter table t alter column a set data type text", "CREATE TABLE t (a text, b text)"},
		{"change a multi-word type", "CREATE TABLE t (a unsigned big int not null, b)", "alter table t alter column a type varchar(10)", "CREATE TABLE t (a varchar(10) not null, b)"},
		{"change a type with arguments", "CREATE TABLE t (a numeric(10, 2) not null, b)", "alter table t alter column a type unsigned big int", "CREATE TABLE t (a unsigned big int not null, b)"},
		{"give a type to a column with none", "CREATE TABLE t (a, b)", "alter table t alter column a type int", "CREATE TABLE t (a int, b)"},
		{"give a type to a column with constraints", "CREATE TABLE t (a not null default 1, b)", "alter table t alter column a type text", "CREATE TABLE t (a text not null default 1, b)"},
		{"change a type and keep the following constraints", "CREATE TABLE t (a varchar ( 10 ) collate nocase unique, b)", "alter table t alter column a type text using a || 'x'",
			"CREATE TABLE t (a text collate nocase unique, b)"},
		{"change a generated column's type", "CREATE TABLE t (a int, b int as (a + 1) stored)", "alter table t alter column b type text", "CREATE TABLE t (a int, b text as (a + 1) stored)"},
		{"change a type of a column in a without rowid table", "CREATE TABLE t (a integer primary key, b) WITHOUT ROWID", "alter table t alter column a type text",
			"CREATE TABLE t (a text primary key, b) WITHOUT ROWID"},
		{"change a type of one column of a composite key", "CREATE TABLE t (a integer, b, primary key (a, b))", "alter table t alter column a type text", "CREATE TABLE t (a text, b, primary key (a, b))"},
		{"change a type of a text key", "CREATE TABLE t (a text primary key, b)", "alter table t alter column a type varchar(5)", "CREATE TABLE t (a varchar(5) primary key, b)"},
		{"change a type in a strict table", "CREATE TABLE t (a int, b text) STRICT", "alter table t alter column a type real", "CREATE TABLE t (a real, b text) STRICT"},

		// Columns.
		{"add a unique column", "CREATE TABLE t (a int)", "alter table t add column b text unique", "CREATE TABLE t (a int, b text unique)"},
		{"add a unique column before options", "CREATE TABLE t (a int, primary key (a)) WITHOUT ROWID", "alter table t add b text unique", "CREATE TABLE t (a int, b text unique, primary key (a)) WITHOUT ROWID"},
		{"add a stored column with no type", "CREATE TABLE t (a int)", "alter table t add column b as (a + 1) stored", "CREATE TABLE t (a int, b as (a + 1) stored)"},
		{"add a column with no word column", "CREATE TABLE t (a int, primary key (a))", "alter table t add b text default (lower('X'))",
			"CREATE TABLE t (a int, b text default (lower('X')), primary key (a))"},
		{"add a column with a computed default", "CREATE TABLE t (a int, b)", "alter table t add column c text not null default (strftime('%s', 'now'))",
			"CREATE TABLE t (a int, b, c text not null default (strftime('%s', 'now')))"},
		{"add a column with current_timestamp", "CREATE TABLE t (a int) WITHOUT ROWID", "alter table t add column c default current_timestamp", "CREATE TABLE t (a int, c default current_timestamp) WITHOUT ROWID"},
		{"add a stored column", "CREATE TABLE t (a int) STRICT", "alter table t add column c int generated always as (a * 2) stored", "CREATE TABLE t (a int, c int generated always as (a * 2) stored) STRICT"},
		{"add a column before a comment", "CREATE TABLE t (a int, -- one\n b int -- two\n) STRICT, WITHOUT ROWID", "alter table t add c int default (1)",
			"CREATE TABLE t (a int, -- one\n b int, c int default (1) -- two\n) STRICT, WITHOUT ROWID"},
		{"add a column if not exists, that is not there", "CREATE TABLE t (a int)", "alter table t add column if not exists b int default (1)", "CREATE TABLE t (a int, b int default (1))"},
		{"add a column if not exists, that is there", "CREATE TABLE t (A int)", "alter table t add column if not exists \"a\" int default (1)", "CREATE TABLE t (A int)"},

		// Several actions.
		{"several actions", "CREATE TABLE t (a int, b text)", "alter table t add constraint k unique (a), alter column b set default 'x', add column c int default (3)",
			"CREATE TABLE t (a int, b text default ('x'), c int default (3), constraint k unique (a))"},
		{"set a default and a type of the same column", "CREATE TABLE t (a int)", "alter table t alter a set default 1, alter a type text", "CREATE TABLE t (a text default (1))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, native, err := edited(t, tc.create, tc.alter)
			if err != nil {
				t.Fatalf("%v", err)
			}
			if len(native) > 0 {
				t.Fatalf("left to SQLite: %v", native)
			}
			if got != tc.want {
				t.Errorf("\n got  %q\n want %q", got, tc.want)
			}
		})
	}
}

func TestNativeActionsAreLeftToSQLite(t *testing.T) {
	for alter, want := range map[string]string{
		"alter table t add column b int":                                     "add column b int",
		"alter table t add b int not null default 3":                         "add column b int not null default 3",
		"alter table t add column if not exists c int default -1":            "add column c int default -1",
		"alter table t add column c int default 1.5e-3 check (c > 0)":        "add column c int default 1.5e-3 check (c > 0)",
		"alter table t add column c int default 'x' references p (id)":       "add column c int default 'x' references p (id)",
		"alter table t add column c int as (a + 1)":                          "add column c int as (a + 1)",
		"alter table t add column c int default null not null":               "add column c int default null not null",
		"alter table t drop column a":                                        "drop column a",
		"alter table t drop a":                                               "drop column a",
		"alter table t drop column if exists a":                              "drop column a",
		"alter table t rename to u":                                          "rename to u",
		"alter table t rename column a to c":                                 "rename column a to c",
		"alter table t rename a to c":                                        "rename a to c",
		"alter table t add constraint k check (a > 0)":                       "add constraint k check (a > 0)",
		"alter table t add check (a > 0)":                                    "add check (a > 0)",
		"alter table t alter column a set not null":                          "alter column a set not null",
		"alter table t alter a drop not null":                                "alter a drop not null",
		"alter table t drop constraint nosuch":                               "drop constraint nosuch",
		"alter table t drop constraint ck":                                   "drop constraint ck",
		"alter table t drop constraint fk":                                   "drop constraint fk",
		"alter table t drop constraint if exists ck":                         "drop constraint ck",
		"alter table t something that sqlite may learn":                      "something that sqlite may learn",
		"alter table main.t drop column a, rename to u":                      "drop column a rename to u",
		"alter table t add column b int, alter column a set not null":        "add column b int alter column a set not null",
		"alter table t alter column a set not null, add column b int":        "alter column a set not null add column b int",
		"alter table t alter column a type int, alter column a set not null": "alter column a set not null",
	} {
		_, native, err := edited(t, "CREATE TABLE t (a int constraint ck check (a > 0), b, constraint fk foreign key (b) references p, constraint u unique (a))", alter)
		if alter == "alter table t alter column a type int, alter column a set not null" {
			if err != nil || strings.Join(native, " ") != want {
				t.Errorf("%s: %v %v", alter, native, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", alter, err)
			continue
		}
		if strings.Join(native, " ") != want {
			t.Errorf("%s: handed to SQLite as %q, want %q", alter, strings.Join(native, " "), want)
		}
	}
}

func TestEditRefusals(t *testing.T) {
	const table = "CREATE TABLE t (a integer primary key, b int constraint u unique, c as (b + 1), d int constraint k1 unique, e int constraint k1 unique, constraint pk2 check (a > 0))"
	for alter, words := range map[string][]string{
		"alter table t add constraint k primary key (a)":                           {"primary key", "can't be added"},
		"alter table t add primary key (a)":                                        {"primary key"},
		"alter table t add column x int primary key":                               {"primary key"},
		"alter table t add constraint k exclude using gist (a with =)":             {"can't be added"},
		"alter table t add constraint k foreign key (a) references p match full":   {"MATCH"},
		"alter table t add constraint k foreign key (a) references p not valid":    {"NOT VALID"},
		"alter table t alter column a add generated always as identity":            {"not supported"},
		"alter table t alter column a drop identity":                               {"not supported"},
		"alter table t alter column a set statistics 5":                            {"not supported"},
		"alter table t alter column a drop expression":                             {"not supported"},
		"alter table t alter column a type text collate nocase":                    {"COLLATE"},
		"alter table t alter column a type text":                                   {"INTEGER PRIMARY KEY"},
		"alter table t alter column a type integer":                                {"INTEGER PRIMARY KEY"},
		"alter table t alter column c set default 1":                               {"generated"},
		"alter table t alter column c drop default":                                {"generated"},
		"alter table t alter column c type text using c":                           {"generated"},
		"alter table t alter column zz set default 1":                              {"no column"},
		"alter table t alter column b type text, alter column b type int":          {"both concern"},
		"alter table t add constraint k unique (b), drop constraint k":             {"both concern", "separate statements"},
		"alter table t add column x int default (1), alter column x set default 1": {"both concern"},
		"alter table t drop column x, add column x int":                            {"both concern"},
		"alter table t rename column b to x, alter column x set default 1":         {"both concern"},
		"alter table t add column b int default (1)":                               {"already has a column"},
		"alter table t add constraint u unique (a)":                                {"already exists"},
		"alter table t add constraint k unique (zz)":                               {"no column"},
		"alter table t add constraint k unique (a) check (a > 0)":                  {"not one"},
		"alter table t drop constraint u cascade":                                  {"CASCADE"},
		"alter table t drop constraint pk2 junk":                                   {"unexpected"},
		"alter table t drop constraint k1":                                         {"2 constraints", "k1"},
		"alter table t rename constraint a to b":                                   {"rename a constraint"},
		"alter table t owner to someone":                                           {"not supported"},
		"alter table t set schema other":                                           {"not supported"},
		"alter table t enable row level security":                                  {"not supported"},
		"alter table t inherit p":                                                  {"not supported"},
		"alter table t attach partition p for values in (1)":                       {"not supported"},
		"alter table if exists t add column x int":                                 {"IF EXISTS"},
		"alter table only t add column x int":                                      {"ONLY"},
		"alter table t drop column x cascade":                                      {"CASCADE"},
		"alter table t add column x int default (1), ":                             {"empty action"},
	} {
		_, _, err := edited(t, table, alter)
		if err == nil {
			t.Errorf("%s: expected an error", alter)
			continue
		}
		for _, w := range words {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: the error should mention %q: %v", alter, w, err)
			}
		}
	}
}

func TestEditRefusesTablesItCannotRead(t *testing.T) {
	for create, words := range map[string][]string{
		"CREATE VIRTUAL TABLE t USING fts5(a)": {"virtual"},
		"CREATE TABLE t AS SELECT 1":           {"AS SELECT"},
		"CREATE TABLE t (a int, ,)":            {"empty column"},
		"CREATE TABLE t (a int, b blah blah (": {"unbalanced"},
		"CREATE TABLE t (a int default)":       {"default"},
		"CREATE TABLE t (a int zzz (1) foo)":   {"unknown column constraint"},
		"CREATE TABLE t (a int) FOO":           {"unknown table option"},
		"CREATE TABLE t (a int, unique a)":     {"expected"},
		"CREATE TABLE t (a int, constraint)":   {"constraint name"},
		"CREATE TABLE t (a.b int)":             {"column name"},
	} {
		_, err := NewTableEditor(create)
		if err == nil {
			t.Errorf("%s: expected an error", create)
			continue
		}
		for _, w := range words {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: the error should mention %q: %v", create, w, err)
			}
		}
	}
}

func TestRouteOfDropConstraint(t *testing.T) {
	const table = `CREATE TABLE t (a int constraint cu unique, b constraint cp primary key, c int constraint cc check (c > 0), d int constraint cn not null, constraint tf foreign key (a) references p, constraint tu unique (b))`
	for name, want := range map[string]Route{"cu": RouteCopy, "tu": RouteCopy, "cc": RouteNative, "cn": RouteNative, "tf": RouteNative, "nosuch": RouteNative} {
		at := mustAlter(t, "alter table t drop constraint "+name)
		ed, err := NewTableEditor(table)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := ed.Route(at.Actions[0]); err != nil || got != want {
			t.Errorf("%s: route %d (%v), want %d", name, got, err, want)
		}
	}
	at := mustAlter(t, "alter table t drop constraint if exists nosuch")
	ed, _ := NewTableEditor(table)
	if got, _ := ed.Route(at.Actions[0]); got != RouteSkip {
		t.Errorf("a missing constraint with if exists is skipped, got %d", got)
	}
	at = mustAlter(t, "alter table t drop constraint cp")
	if _, err := ed.Route(at.Actions[0]); err == nil || !strings.Contains(err.Error(), "primary key") {
		t.Errorf("a primary key is not dropped: %v", err)
	}
}

func mustAlter(t *testing.T, sql string) *AlterTable {
	t.Helper()
	parts, err := SQLite.Split(sql)
	if err != nil || len(parts) != 1 {
		t.Fatalf("%s: %v", sql, err)
	}
	at, err := ParseAlterTable(parts[0])
	if err != nil || at == nil {
		t.Fatalf("%s: %v %v", sql, at, err)
	}
	return at
}

func TestCopyColumns(t *testing.T) {
	ed, err := NewTableEditor("CREATE TABLE t (a int, b text, c int as (a + 1), d int)")
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"alter table t add column e int default (1), alter column d type text using d || 'x'", "alter table t alter b set default 1"} {
		for _, a := range mustAlter(t, sql).Actions {
			if err := ed.Apply(a); err != nil {
				t.Fatal(err)
			}
		}
	}
	var got []string
	for _, c := range ed.CopyColumns() {
		got = append(got, c.Name+"="+c.Using)
	}
	if want := "a= b= d=d || 'x'"; strings.Join(got, " ") != want {
		t.Errorf("got %q, want %q", strings.Join(got, " "), want)
	}
	if !ed.Added("E") || ed.Added("d") || !ed.Touched("D") || !ed.Touched("e") || ed.Touched("a") || !ed.Changed() {
		t.Errorf("what was added or touched is wrong")
	}
}

func TestDropDefaultThatIsNotThereChangesNothing(t *testing.T) {
	ed, _ := NewTableEditor("CREATE TABLE t (a int)")
	if err := ed.Apply(mustAlter(t, "alter table t alter a drop default").Actions[0]); err != nil || ed.Changed() {
		t.Errorf("%v %v", err, ed.Changed())
	}
}

func TestAddingThenDroppingGivesTheTextBack(t *testing.T) {
	for _, create := range []string{
		"CREATE TABLE t (a int, b text)",
		"CREATE TABLE t (a int, b text, check (a > 0))",
		"CREATE TABLE t (a int, b text, constraint k0 unique (b), check (a > 0)) STRICT",
		"CREATE TABLE t (a int not null, b text constraint nn not null, foreign key (a) references p)",
		"CREATE TABLE t (a, -- first\n b /* second */, c int collate nocase not null primary key)",
		"CREATE TABLE \"t t\" (a unsigned big int references p (id) on delete set null, b)",
	} {
		for _, step := range [][]string{
			{"alter table t add constraint kk unique (a, b)", "alter table t drop constraint kk"},
			{"alter table t alter column a set default 3", "alter table t alter column a drop default"},
			{"alter table t alter column b set default (1 + 2)", "alter table t alter column b drop default"},
		} {
			ed, err := NewTableEditor(create)
			if err != nil {
				t.Fatal(err)
			}
			for _, sql := range step {
				for _, a := range mustAlter(t, sql).Actions {
					if err := ed.Apply(a); err != nil {
						t.Fatalf("%s on %s: %v", sql, create, err)
					}
				}
			}
			if ed.SQL() != create {
				t.Errorf("%v\n got  %q\n want %q", step, ed.SQL(), create)
			}
		}
	}
}
