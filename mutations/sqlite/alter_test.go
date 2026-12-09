package sqlite

import (
	"strings"
	"testing"
)

// exec runs statements directly on the connection of the lab, as the setup of a test.
func (l *lab) exec(statements ...string) {
	l.t.Helper()
	for _, s := range statements {
		if _, err := l.db.conn.ExecContext(l.ctx, s); err != nil {
			l.t.Fatalf("%s: %v", s, err)
		}
	}
}

// allClasses holds every storage class in columns of each affinity, with the odd values: NULs,
// invalid UTF-8, integer extremes, infinities and the negative zero.
var allClasses = []string{
	"create table t (i integer, r real, x text, b blob, n numeric, u, k unique)",
	`insert into t values
		(1, 1.5, 'plain', x'00ff', 12, 'u', 1),
		(9223372036854775807, -0.0, '', x'', 1.5, 3, 2),
		(-9223372036854775808, 9e999, 'a' || char(0) || 'b', zeroblob(3), '12abc', 4.25, 3),
		(null, -9e999, cast(x'fffe41' as text), x'41', 'text', x'beef', 4),
		(7, 7, 'it''s, (a trap)', null, 7.0, null, 5),
		('12', '1.5', 12, 'blob', '0x10', '', 6)`,
}

func TestACopyKeepsEveryValueAndItsStorageClass(t *testing.T) {
	l := newLab(t, allClasses...)
	before := rowsOf(t, l.db.conn, "t")
	if len(before) != 6 || !strings.Contains(strings.Join(before, " "), "r7ff0000000000000") {
		t.Fatalf("setup: %v", before)
	}
	l.mustRun("alter table t add constraint k2 unique (i, r)")
	sameLines(t, "the rows", before, rowsOf(t, l.db.conn, "t"))
	l.mustRun("alter table t alter column u set default 'z', drop constraint k2")
	sameLines(t, "the rows", before, rowsOf(t, l.db.conn, "t"))
	if err := l.verify(); err != nil {
		t.Error(err)
	}
}

func TestACopyKeepsTheRowids(t *testing.T) {
	const alter = "alter table t add constraint kk unique (a)"
	for name, setup := range map[string][]string{
		"implicit, with gaps and a far one": {"create table t (a, b)", "insert into t values (1, 'x'), (2, 'y'), (3, 'z')", "delete from t where a = 2",
			"insert into t (rowid, a, b) values (900000000000, 4, 'w')"},
		"integer key":   {"create table t (id integer primary key, a)", "insert into t values (5, 1), (9, 2), (-3, 3)"},
		"text key":      {"create table t (id text primary key, a)", "insert into t (rowid, id, a) values (10, 'x', 1), (20, 'y', 2)"},
		"rowid column":  {"create table t (rowid text, a)", "insert into t (_rowid_, rowid, a) values (77, 'r', 1), (88, 's', 2)"},
		"two hidden":    {"create table t (rowid text, _rowid_ text, a)", "insert into t (oid, rowid, _rowid_, a) values (77, 'r', 's', 1), (88, 't', 'u', 2)"},
		"rowid is key":  {"create table t (rowid integer primary key, _rowid_, oid, a)", "insert into t values (4, 'r', 's', 1), (9, 't', 'u', 2)"},
		"without rowid": {"create table t (id text primary key, a) without rowid", "insert into t values ('x', 1), ('y', 2)"},
		"strict":        {"create table t (id integer primary key, a int) strict", "insert into t values (3, 1), (8, 2)"},
		"autoincrement": {"create table t (id integer primary key autoincrement, a)", "insert into t (a) values (1), (2), (3)", "delete from t where id = 2"},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLab(t, setup...)
			before := rowsOf(t, l.db.conn, "t")
			seq := sequences(t, l.db.conn)
			l.mustRun(alter)
			sameLines(t, "the rows", before, rowsOf(t, l.db.conn, "t"))
			sameLines(t, "sqlite_sequence", seq, sequences(t, l.db.conn))
		})
	}
}

func TestATableWhoseRowidsCannotBeReadIsRefused(t *testing.T) {
	l := newLab(t, "create table t (rowid, _rowid_, oid, a)", "insert into t values (1, 2, 3, 4)")
	before := everything(t, l.db.conn)
	failure(t, l.run("alter table t add constraint k unique (a)"), "rowid", "_rowid_", "oid", "hide")
	sameLines(t, "the database", before, everything(t, l.db.conn))
}

func TestAutoincrementCountersAreKept(t *testing.T) {
	for name, tc := range map[string]struct {
		setup []string
		seq   string
	}{
		"counter ahead of the rows": {[]string{"insert into t (a) values (1), (2), (3)", "delete from t where id > 1"}, "t|3"},
		"emptied table":             {[]string{"insert into t (a) values (1), (2), (3)", "delete from t"}, "t|3"},
		"never used":                {nil, ""},
		"counter set by hand":       {[]string{"insert into t (a) values (1)", "update sqlite_sequence set seq = 1000 where name = 't'"}, "t|1000"},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLab(t, append([]string{"create table t (id integer primary key autoincrement, a)", "create table other (id integer primary key autoincrement)", "insert into other default values"}, tc.setup...)...)
			l.mustRun("alter table t add constraint kk unique (a)")
			if got := l.q("select name, seq from sqlite_sequence where name = 't'"); strings.ReplaceAll(got, "|", "|") != tc.seq {
				t.Errorf("sequence of t: %q, want %q", got, tc.seq)
			}
			if got := l.q("select count(*) from sqlite_sequence where name = 't'"); (tc.seq == "") != (got == "0") {
				t.Errorf("rows of sqlite_sequence for t: %s", got)
			}
			if got := l.q("select seq from sqlite_sequence where name = 'other'"); got != "1" {
				t.Errorf("the counter of another table moved: %s", got)
			}
			l.mustRun("insert into t (a) values (99)")
			if tc.seq != "" {
				if got := l.q("select max(id) from t"); got != map[string]string{"t|3": "4", "t|1000": "1001"}[tc.seq] {
					t.Errorf("the next id after the alter is %s", got)
				}
			}
		})
	}
}

const objectsSetup = `
create table t (id integer primary key, a text, b int, c int);
create table u (id integer primary key, n int);
create table log (what text);
create unique index t_a on t (a) where b > 0;
create index t_expr on t (lower(a), c desc);
create index t_coll on t (a collate nocase);
create unique index u_n on u (n);
create trigger t_ai after insert on t begin insert into log values ('t_ai ' || new.id); end;
create trigger t_au after update of b on t begin insert into log values ('t_au'); end;
create trigger t_bd before delete on t begin insert into log values ('t_bd'); end;
create trigger u_ai after insert on u begin insert into t (a, b) values ('from u' || new.id, 1); end;
create view v as select id, a from t;
create trigger v_ii instead of insert on v begin insert into t (a, b) values (new.a, 2); end;
insert into t (id, a, b, c) values (1, 'one', 1, 10), (2, 'Two', 0, 20), (3, 'three', 1, 30);
insert into u values (1, 5);
delete from log;
`

// objectsTemp are the temp objects of objectsSetup, which only exist on the connection that makes them.
var objectsTemp = []string{
	"create temp trigger tmp_ai after insert on main.t begin insert into log values ('tmp_ai'); end",
	"create temp trigger tmp_ad after delete on t begin insert into log values ('tmp_ad'); end",
	"create temp table mine (x)",
}

func TestObjectsOfTheTableComeBackAndTheCopyFiresNothing(t *testing.T) {
	for _, alter := range []string{
		"alter table t add constraint k unique (c)",
		"alter table t alter column b set default 7",
		"alter table t alter column c type text using c || '!'",
		"alter table t add column d int default (1 + 1)",
		"alter table t add column e text default (lower('E'))",
	} {
		t.Run(alter, func(t *testing.T) {
			l := newLab(t, objectsSetup)
			l.exec(objectsTemp...)
			rows := rowsOf(t, l.db.conn, "t")
			others := catalog(t, l.db.conn, "t")
			sameCols := lines(t, l.db.conn, "select name from pragma_table_xinfo('t')")
			l.mustRun(alter)

			if got := l.q("select count(*) from log"); got != "0" {
				t.Errorf("the copy fired triggers: %s", l.q("select * from log"))
			}
			if !strings.Contains(alter, "using") {
				for i, row := range rowsOf(t, l.db.conn, "t") {
					if !strings.HasPrefix(row, rows[i]) {
						t.Errorf("row %d is %s and was %s", i, row, rows[i])
					}
				}
			}
			sameLines(t, "what is not t", others, catalog(t, l.db.conn, "t"))
			sameLines(t, "columns", sameCols, lines(t, l.db.conn, "select name from pragma_table_xinfo('t')")[:len(sameCols)])
			if got := l.q("select name from sqlite_schema where tbl_name = 't' and type in ('index', 'trigger') and sql is not null order by name"); got != "t_a;t_ai;t_au;t_bd;t_coll;t_expr" {
				t.Errorf("indexes and triggers of t: %s", got)
			}
			if got := l.q("select name from sqlite_temp_schema where type = 'trigger' order by name"); got != "tmp_ad;tmp_ai" {
				t.Errorf("temp triggers: %s", got)
			}
			if got := l.q("select sql from sqlite_schema where name = 't_a'"); !strings.Contains(got, "where b > 0") {
				t.Errorf("the partial index: %s", got)
			}
			if got := l.q("select count(*) from sqlite_temp_schema where name = 'mine'"); got != "1" {
				t.Errorf("a temp table was touched")
			}
			if err := l.verify(); err != nil {
				t.Errorf("%v", err)
			}

			// Every object works: the triggers of t, of u that write into t, and of the view.
			l.mustRun("insert into t (id, a, b, c) values (10, 'ten', 1, 1)")
			l.mustRun("update t set b = 2 where id = 10")
			l.mustRun("delete from t where id = 10")
			l.mustRun("insert into u values (2, 6)")
			l.mustRun("insert into v (a) values ('via the view')")
			want := "tmp_ai;t_ai 10;t_au;t_bd;tmp_ad;tmp_ai;t_ai 5;tmp_ai;t_ai 6"
			if got := l.q("select what from log order by rowid"); got != want {
				t.Errorf("log\n got  %s\n want %s", got, want)
			}
			if got := l.q("select a from t where a like 'via%' or a like 'from%' order by a"); got != "from u1;from u2;via the view" {
				t.Errorf("rows made by the other triggers: %s", got)
			}
		})
	}
}

func TestATempTableOfTheSameNameIsNotTouched(t *testing.T) {
	l := newLab(t, "create table t (a, b)", "insert into t values (1, 2)", "create index ia on t (a)")
	l.exec("create temp table t (a, b)", "insert into temp.t values (5, 6), (5, 7)",
		"create temp trigger tt after insert on temp.t begin select 1; end", "create temp trigger tm after insert on main.t begin select 1; end")

	// Unqualified, the name is the temp table, which SQLite takes first and dmut does not copy.
	failure(t, l.run("alter table t add constraint k unique (a)"), "temp table", "main.")
	// The table of main is reached by its schema, and the temp one is left as it is.
	l.mustRun("alter table main.t add constraint k unique (a)")
	if got := l.q("select a, b from temp.t order by b"); got != "5|6;5|7" {
		t.Errorf("the temp table changed: %s", got)
	}
	if got := l.q("select sql from sqlite_schema where name = 't'"); !strings.Contains(got, "constraint k unique (a)") {
		t.Errorf("the table of main was not altered: %s", got)
	}
	if got := l.q("select name from sqlite_temp_schema where type = 'trigger' order by name"); got != "tm;tt" {
		t.Errorf("temp triggers: %s", got)
	}
	if got := l.q("select name from sqlite_schema where type = 'index' and tbl_name = 't' order by name"); got != "ia;sqlite_autoindex_t_1" {
		t.Errorf("indexes: %s", got)
	}
	failure(t, l.run("alter table temp.t add constraint k2 unique (b)"), "schema", "temp")
	if got := l.q("select sql from sqlite_temp_schema where name = 't'"); strings.Contains(got, "k2") {
		t.Errorf("the temp table was altered")
	}
}

func TestATableOfAnAttachedSchemaIsRefused(t *testing.T) {
	path := dbPath(t)
	exec(t, path, "create table t (a)", "insert into t values (1), (1)")
	l := openLab(t, path, "attach database ':memory:' as aux", "create table aux.t (a)", "insert into aux.t values (1), (1)")
	failure(t, l.run("alter table aux.t add constraint k unique (a)"), `"aux"`, "main schema")
	// The same name in main is still reached, and what is attached is left alone.
	failure(t, l.run("alter table main.t add constraint k unique (a)"), "UNIQUE")
	l.mustRun("alter table main.t add column b text default (lower('B'))")
	if got := l.q("select count(*) from aux.t"); got != "2" {
		t.Errorf("the attached table changed")
	}
}

func TestAThousandsOfRowsTable(t *testing.T) {
	l := newLab(t, "create table t (id integer primary key, a, b text)", "create index tb on t (b)")
	l.exec(`with recursive n(i) as (select 1 union all select i + 1 from n where i < 20000)
		insert into t select i, i * 7 % 1013, 'row ' || i from n`)
	before := rowsOf(t, l.db.conn, "t")
	l.mustRun("alter table t add column c int default (abs(-3)), add constraint k unique (id, a), alter column b set default 'x'")
	after := rowsOf(t, l.db.conn, "t")
	if len(after) != 20000 {
		t.Fatalf("%d rows", len(after))
	}
	for i, row := range after {
		if !strings.HasPrefix(row, before[i]) || !strings.HasSuffix(row, ",i3") {
			t.Fatalf("row %d: %s, was %s", i, row, before[i])
		}
	}
	if got := l.q("select count(*) from sqlite_schema where tbl_name = 't' and type = 'index'"); got != "2" {
		t.Errorf("indexes: %s", got)
	}
}

func TestForeignKeysSurviveTheCopy(t *testing.T) {
	for _, action := range []string{"on delete cascade", "on delete set null", "on delete restrict", ""} {
		t.Run(action, func(t *testing.T) {
			l := newLab(t,
				"create table p (id integer primary key, parent int references p (id) "+action+", code text unique)",
				"create table c (id integer primary key, pid int references p (id) "+action+", other int references c (id) "+action+")",
				"insert into p values (1, null, 'a'), (2, 1, 'b'), (3, 2, 'c')",
				"insert into c values (10, 1, null), (11, 2, 10), (12, 3, 11)",
			)
			before := everything(t, l.db.conn)
			// p is a parent, a child of itself and has a unique key that is dropped and put back.
			l.mustRun("alter table p drop constraint if exists nosuch, add column x int default (5)")
			l.mustRun("alter table c add constraint ku unique (pid, other)")
			after := everything(t, l.db.conn)
			var rows []string
			for _, a := range after {
				if !strings.Contains(a, "pragma") && !strings.HasPrefix(a, "main ") && !strings.HasPrefix(a, "temp ") {
					rows = append(rows, a)
				}
			}
			var rowsBefore []string
			for _, a := range before {
				if !strings.Contains(a, "pragma") && !strings.HasPrefix(a, "main ") && !strings.HasPrefix(a, "temp ") {
					rowsBefore = append(rowsBefore, a)
				}
			}
			for i := range rows {
				if !strings.HasPrefix(rows[i], rowsBefore[i]) {
					t.Errorf("%s was %s", rows[i], rowsBefore[i])
				}
			}
			if got := l.q("select count(*) from p"); got != "3" {
				t.Errorf("rows of p: %s", got)
			}
			if got := l.q("select count(*) from c where pid is not null and other is not null or id = 10"); got != "3" {
				t.Errorf("rows of c: %s", got)
			}
			if err := l.verify(); err != nil {
				t.Error(err)
			}
			// The keys still work as they did.
			if action == "on delete cascade" {
				l.mustRun("pragma foreign_keys = on")
			}
		})
	}
}

func TestACascadeIsNotFiredByTheCopy(t *testing.T) {
	l := newLab(t,
		"create table p (id integer primary key, v)",
		"create table c (id integer primary key, pid int references p (id) on delete cascade)",
		"insert into p values (1, 'x'), (2, 'y')", "insert into c values (10, 1), (11, 2)",
	)
	l.mustRun("alter table p add constraint k unique (v)")
	if got := l.q("select count(*) from c"); got != "2" {
		t.Errorf("the children went with the drop of the parent: %s", got)
	}
	if err := l.verify(); err != nil {
		t.Error(err)
	}
}

func TestForeignKeysThatTheRowsBreakFail(t *testing.T) {
	l := newLab(t, "create table p (id integer primary key)", "create table c (id integer primary key, pid int)", "insert into p values (1)", "insert into c values (1, 1), (2, 9)")
	before := everything(t, l.db.conn)
	// SQLite adds the key and the run's verification is what refuses the row with no parent.
	l.mustRun("alter table c add constraint fk foreign key (pid) references p (id)")
	failure(t, l.verify(), "row 2", `"c"`, `"p"`, "no parent")
	if sameLinesQuiet(before, everything(t, l.db.conn)) {
		t.Errorf("the alter did nothing")
	}
}

func TestAForeignKeyIntoNothingIsCaughtByTheVerification(t *testing.T) {
	l := newLab(t, "create table c (id integer primary key, pid int)", "insert into c values (1, 1)")
	l.mustRun("alter table c add constraint fk foreign key (pid) references nowhere (id)")
	failure(t, l.verify(), "no parent", "nowhere")
}

func sameLinesQuiet(a, b []string) bool { return strings.Join(a, "\n") == strings.Join(b, "\n") }

func TestDroppingAUniqueThatAForeignKeyPointsToIsCaughtByTheVerification(t *testing.T) {
	for name, setup := range map[string][]string{
		"table constraint":  {"create table p (id, constraint ku unique (id))", "create table c (pid references p (id))"},
		"column constraint": {"create table p (id constraint ku unique)", "create table c (pid references p (id))"},
		"empty child":       {"create table p (id, constraint ku unique (id))", "create table c (pid references p (id))"},
		"with rows":         {"create table p (id, constraint ku unique (id))", "create table c (pid references p (id))", "insert into p values (1)", "insert into c values (1)"},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLab(t, setup...)
			l.mustRun("alter table p drop constraint ku")
			failure(t, l.verify(), `"c"`, "foreign key")
		})
	}
}

func TestRowsThatBreakTheNewDefinitionFailAndChangeNothing(t *testing.T) {
	setup := []string{
		"create table t (id integer primary key, a text, b int)",
		"insert into t values (1, 'x', 1), (2, 'x', 2), (3, 'y', 3)",
		"create index tb on t (b)", "create trigger g after insert on t begin select 1; end",
	}
	for name, tc := range map[string]struct {
		alter string
		words []string
	}{
		"duplicates":                       {"alter table t add constraint k unique (a)", []string{"alter table t add constraint k unique (a)", "do not fit", "UNIQUE constraint failed: t.a"}},
		"a new column that breaks a check": {"alter table t add column z int default (0) check (z > 0)", []string{"alter table t add column z int", "CHECK constraint failed"}},
		"duplicates that would be kept":    {"alter table t add constraint k unique (a) on conflict ignore", []string{"do not fit", "UNIQUE constraint failed"}},
		"null in a new column":             {"alter table t add column z int not null default (null)", []string{"NOT NULL constraint failed: t.z"}},
		"the using fails":                  {"alter table t alter column a type text using nosuchfunction(a)", []string{"alter table t alter column a type", "no such function"}},
		"the using names a new column":     {"alter table t add column z int default (1), alter column a type int using z", []string{"alter table t add column z int default (1), alter", "no such column"}},
		"a key on a missing column":        {"alter table t add constraint k unique (nosuch)", []string{"no column", "nosuch"}},
		"not a type":                       {"alter table t alter column a type text not null", []string{"not a type"}},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLab(t, setup...)
			before := everything(t, l.db.conn)
			err := l.run(tc.alter)
			failure(t, err, tc.words...)
			sameLines(t, "the database", before, everything(t, l.db.conn))
		})
	}
}

func TestAStrictTableRefusesWhatDoesNotFitItsNewType(t *testing.T) {
	l := newLab(t, "create table s (id integer primary key, v any, w int) strict", "insert into s values (1, 5, 1), (2, 'text', 2)")
	before := everything(t, l.db.conn)
	failure(t, l.run("alter table s alter column v type integer"), "alter table s alter column v type integer", "do not fit", "cannot store TEXT value in INTEGER column")
	sameLines(t, "the database", before, everything(t, l.db.conn))
	l.mustRun("alter table s alter column v type integer using case typeof(v) when 'text' then length(v) else v end")
	if got := l.q("select v from s order by id"); got != "5;4" {
		t.Errorf("v: %s", got)
	}
	failure(t, l.run("alter table s alter column w type notatype"), "new definition", "unknown datatype")
}

func TestDefaultsAndTypes(t *testing.T) {
	l := newLab(t, "create table t (id integer primary key, a int default 1, b text, c text default 'x' not null, d real as (id * 2.5), e)",
		"insert into t (id, a, b, c, e) values (1, 5, '12', 'k', 'v')")
	step := func(sql, wantSchema string) {
		t.Helper()
		l.mustRun(sql)
		if got := l.q("select sql from sqlite_schema where name = 't'"); got != wantSchema {
			t.Errorf("%s\n got  %s\n want %s", sql, got, wantSchema)
		}
	}
	step("alter table t alter column a set default 2", "CREATE TABLE t (id integer primary key, a int default (2), b text, c text default 'x' not null, d real as (id * 2.5), e)")
	step("alter table t alter column b set default lower('X')", "CREATE TABLE t (id integer primary key, a int default (2), b text default (lower('X')), c text default 'x' not null, d real as (id * 2.5), e)")
	step("alter table t alter column c set default (upper('y'))", "CREATE TABLE t (id integer primary key, a int default (2), b text default (lower('X')), c text default (upper('y')) not null, d real as (id * 2.5), e)")
	step("alter table t alter column a drop default", "CREATE TABLE t (id integer primary key, a int, b text default (lower('X')), c text default (upper('y')) not null, d real as (id * 2.5), e)")
	step("alter table t alter column a drop default", "CREATE TABLE t (id integer primary key, a int, b text default (lower('X')), c text default (upper('y')) not null, d real as (id * 2.5), e)")
	step("alter table t alter column e set default -1", "CREATE TABLE t (id integer primary key, a int, b text default (lower('X')), c text default (upper('y')) not null, d real as (id * 2.5), e default (-1))")
	l.mustRun("insert into t (id) values (2)")
	if got := l.q("select a, b, c, e from t where id = 2"); got != "null|x|Y|-1" {
		t.Errorf("the defaults: %s", got)
	}
	// The existing rows are not given the new defaults.
	if got := l.q("select a, b, c, e from t where id = 1"); got != "5|12|k|v" {
		t.Errorf("existing rows: %s", got)
	}

	// A type change re-applies the affinity of the new type, and USING computes the new value.
	step("alter table t alter column b type integer", "CREATE TABLE t (id integer primary key, a int, b integer default (lower('X')), c text default (upper('y')) not null, d real as (id * 2.5), e default (-1))")
	if got := l.q("select typeof(b), b from t where id = 1"); got != "integer|12" {
		t.Errorf("b after the type change: %s", got)
	}
	l.mustRun("alter table t alter column e set data type text using 'e=' || e || ',a=' || coalesce(a, 'none') || ',id=' || id")
	if got := l.q("select e from t order by id"); got != "e=v,a=5,id=1;e=-1,a=none,id=2" {
		t.Errorf("using: %s", got)
	}
	// Generated columns come out of the copy computed again, and may change type.
	l.mustRun("alter table t alter column d type text")
	if got := l.q("select typeof(d), d from t order by id"); got != "text|2.5;text|5.0" {
		t.Errorf("the generated column: %s", got)
	}
	if err := l.verify(); err != nil {
		t.Error(err)
	}
}

func TestUsingSeesTheOldRowsWhateverTheOtherActionsDo(t *testing.T) {
	l := newLab(t, "create table t (a int, b int, c int)", "insert into t values (1, 2, 3), (4, 5, 6)")
	l.mustRun("alter table t alter column a type text using b || '/' || c, alter column b type text using a || '/' || c, add column d int default (10)")
	if got := l.q("select a, b, c, d from t"); got != "2/3|1/3|3|10;5/6|4/6|6|10" {
		t.Errorf("%s", got)
	}
}

func TestUsingOnAnIntegerColumnWithAffinityAndCollation(t *testing.T) {
	// The expression is computed on the old rows with the column's own affinity and collation.
	l := newLab(t, "create table t (n integer, s text collate nocase, x)", "insert into t values (1, 'Abc', 1), (2, 'abc', 2)")
	l.mustRun("alter table t alter column x type text using case when s = 'ABC' and n = '1' then 'same' else 'other' end")
	if got := l.q("select x from t"); got != "same;other" {
		t.Errorf("%s", got)
	}
}

func TestNativeAndCopiedActionsRunInTheOrderTheyAreWritten(t *testing.T) {
	l := newLab(t, "create table t (a int, b int, c int)", "insert into t values (1, 2, 3)", "create view v as select a, c from t")
	l.mustRun(`alter table t
		rename column a to aa,
		add column d int default (7),
		alter column c set not null,
		add constraint k unique (aa),
		add column e int,
		drop column b,
		alter column c set default 8,
		add check (aa > 0)`)
	if got := l.q("select name from pragma_table_info('t')"); got != "aa;c;d;e" {
		t.Errorf("columns: %s", got)
	}
	if got := l.q("select sql from sqlite_schema where name = 't'"); !strings.Contains(got, "constraint k unique (aa)") || !strings.Contains(got, "check (aa > 0)") || !strings.Contains(got, "default (8)") {
		t.Errorf("table: %s", got)
	}
	if got := l.q("select * from v"); got != "1|3" {
		t.Errorf("the view follows the rename: %s", got)
	}
	if got := l.q("select aa, c, d, e from t"); got != "1|3|7|null" {
		t.Errorf("rows: %s", got)
	}
	if err := l.verify(); err != nil {
		t.Error(err)
	}
}

func TestAFailingActionUndoesTheEarlierOnes(t *testing.T) {
	l := newLab(t, "create table t (a int, b int)", "insert into t values (1, 1), (1, 2)", "create index ib on t (b)")
	before := everything(t, l.db.conn)
	failure(t, l.run("alter table t add column c int default (3), alter column a set default 5, add constraint k unique (a), drop column b"), "UNIQUE")
	sameLines(t, "the database", before, everything(t, l.db.conn))
	failure(t, l.run("alter table t add column c int default (3), drop column nosuch"), "nosuch")
	sameLines(t, "the database", before, everything(t, l.db.conn))
}

func TestIfExistsAndIfNotExists(t *testing.T) {
	l := newLab(t, "create table t (a int constraint k unique, B int)", "insert into t values (1, 1)")
	before := everything(t, l.db.conn)
	l.mustRun("alter table t add column if not exists b int, drop column if exists zz, drop constraint if exists nosuch, alter column a drop default")
	sameLines(t, "the database", before, everything(t, l.db.conn))
	l.mustRun("alter table t add column if not exists c int default (4), drop column if exists B, drop constraint if exists K")
	if got := l.q("select name from pragma_table_info('t')"); got != "a;c" {
		t.Errorf("columns: %s", got)
	}
	if got := l.q("select sql from sqlite_schema where name = 't'"); strings.Contains(got, "unique") {
		t.Errorf("the unique constraint stayed: %s", got)
	}
	// Not an if-exists: a missing column, a missing constraint, and one that exists.
	failure(t, l.run("alter table t drop constraint nosuch"), "no such constraint")
	failure(t, l.run("alter table t add column a text default (1)"), "already has a column")
}

func TestARenameAndADropColumnLeaveViewsAndTriggersWorking(t *testing.T) {
	l := newLab(t, "create table t (a int, b int, c int)", "create table log (x)", "insert into t values (1, 2, 3)",
		"create view v as select a, c from t",
		"create trigger g after insert on t begin insert into log values (new.a); end")
	l.mustRun("alter table t add constraint k unique (a), rename column c to cc, drop column b, add column d int default (4)")
	l.mustRun("insert into t (a, cc) values (9, 9)")
	if got := l.q("select * from log"); got != "9" {
		t.Errorf("trigger: %s", got)
	}
	if got := l.q("select * from v"); got != "1|3;9|9" {
		t.Errorf("view: %s", got)
	}
	if err := l.verify(); err != nil {
		t.Error(err)
	}
}

func TestSettingsOfTheConnectionDoNotChangeTheResult(t *testing.T) {
	setup := []string{
		"create table t (id integer primary key, a text, b int, constraint ck check (a like 'A%' or a is null))",
		"create trigger g after insert on t begin insert into t (a, b) select 'A recursive', 1 where new.b = 0; end",
		"create index ia on t (a)", "insert into t (a, b) values ('Abc', 1), ('A', 2), (null, 3), ('ABC', 4)",
	}
	reference := newLab(t, setup...)
	reference.mustRun("alter table t add constraint k unique (b), alter column a type text using upper(a), add column c text default (lower('Q'))")
	want := everything(t, reference.db.conn)
	for _, pragma := range []string{"recursive_triggers = on", "legacy_alter_table = on", "ignore_check_constraints = on", "case_sensitive_like = on", "trusted_schema = off",
		"recursive_triggers = on; ignore_check_constraints = on; case_sensitive_like = on; trusted_schema = off; legacy_alter_table = on"} {
		t.Run(pragma, func(t *testing.T) {
			l := newLab(t, setup...)
			// A pragma works the same inside a transaction as outside, and these are the settings of the connection.
			for _, p := range strings.Split(pragma, ";") {
				l.exec("pragma " + p)
			}
			settings := map[string]string{}
			for _, name := range []string{"recursive_triggers", "legacy_alter_table", "ignore_check_constraints", "trusted_schema"} {
				settings[name] = l.q("pragma " + name)
			}
			l.mustRun("alter table t add constraint k unique (b), alter column a type text using upper(a), add column c text default (lower('Q'))")
			sameLines(t, "the result", want, everything(t, l.db.conn))
			for name, was := range settings {
				if got := l.q("pragma " + name); got != was {
					t.Errorf("%s was %s and is %s", name, was, got)
				}
			}
			if strings.Contains(pragma, "case_sensitive_like = on") {
				if got := l.q("select 'a' like 'A'"); got != "0" {
					t.Errorf("case_sensitive_like was not put back")
				}
			} else if got := l.q("select 'a' like 'A'"); got != "1" {
				t.Errorf("case_sensitive_like changed")
			}
		})
	}
}

func TestWhatIsRefusedAndWhy(t *testing.T) {
	l := newLab(t, "create table t (id integer primary key, a int constraint ck check (a > 0), b text, constraint pk2 unique (a, b))", "create view v as select a from t", "create table kk (a, constraint pkk primary key (a))")
	virtual := true
	if _, err := l.db.conn.ExecContext(l.ctx, "create virtual table ft using fts5(x)"); err != nil {
		virtual = false
	}
	for name, tc := range map[string]struct {
		alter string
		words []string
	}{
		"primary key":                {"alter table t add constraint k primary key (a)", []string{"primary key", "can't be added"}},
		"dropping a primary key":     {"alter table kk drop constraint pkk", []string{"primary key", "can't be dropped"}},
		"a primary key column":       {"alter table t add column z int primary key", []string{"primary key"}},
		"a generated identity":       {"alter table t alter column a add generated always as identity", []string{"not supported", "SQLite has no such action"}},
		"a collate":                  {"alter table t alter column b type text collate nocase", []string{"COLLATE"}},
		"the rowid alias, to text":   {"alter table t alter column id type text", []string{"INTEGER PRIMARY KEY", "primary key"}},
		"the rowid alias, to itself": {"alter table t alter column id type integer", []string{"INTEGER PRIMARY KEY"}},
		"a view":                     {"alter table v add column z int default (1)", []string{"view"}},
		"no such table":              {"alter table nosuch add column z int default (1)", []string{"no such table", "nosuch"}},
		"a table of sqlite":          {"alter table sqlite_schema add column z int default (1)", []string{"sqlite_schema"}},
		"no such column":             {"alter table t alter column nosuch set default 1", []string{"no column", "nosuch"}},
		"a clash of names":           {"alter table t add constraint ck unique (b)", []string{"already exists"}},
		"cascade":                    {"alter table t drop constraint pk2 cascade", []string{"CASCADE"}},
		"not valid":                  {"alter table t add constraint f foreign key (a) references t (id) not valid", []string{"NOT VALID"}},
		"match":                      {"alter table t add constraint f foreign key (a) references t (id) match full", []string{"MATCH"}},
		"if exists":                  {"alter table if exists t add column z int default (1)", []string{"IF EXISTS"}},
		"order":                      {"alter table t add column z int default (1), alter column z set default 2", []string{"both concern", "separate statements"}},
	} {
		t.Run(name, func(t *testing.T) {
			before := everything(t, l.db.conn)
			failure(t, l.run(tc.alter), tc.words...)
			sameLines(t, "the database", before, everything(t, l.db.conn))
		})
	}
	t.Run("a virtual table", func(t *testing.T) {
		if !virtual {
			t.Skip("no fts5")
		}
		failure(t, l.run("alter table ft add column z int default (1)"), "virtual table")
		l.mustRun("alter table ft rename to ft2")
	})
	t.Run("unique drop of a name two constraints have", func(t *testing.T) {
		l := newLab(t, "create table t (a int constraint k unique, b int constraint k check (b > 0))")
		failure(t, l.run("alter table t drop constraint k"), "2 constraints", "k")
	})
}

func TestTheCopyRefusesToRunWithForeignKeysOn(t *testing.T) {
	path := dbPath(t)
	exec(t, path, "create table p (id integer primary key)", "create table c (pid references p (id) on delete cascade)", "insert into p values (1)", "insert into c values (1)")
	l := openLab(t, path)
	// dmut turns them off before the transaction, and a run that began with them on has no way to.
	l.close()
	db, err := open(l.ctx, l.b.log, path, optionsForTest(), createMissing)
	if err != nil {
		t.Fatal(err)
	}
	defer db.close()
	b := newBackend(db.conn, l.b.log)
	for _, s := range []string{"pragma foreign_keys = on", "begin"} {
		if _, err := db.conn.ExecContext(l.ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	failure(t, b.ExecStatement(l.ctx, locationForTest(), "alter table p add constraint k unique (id)"), "foreign keys are on")
	if got := query(t, db.conn, "select count(*) from c"); got != "1" {
		t.Errorf("the rows of c: %s", got)
	}
}

func TestAddingAUniqueColumn(t *testing.T) {
	l := newLab(t, "create table t (a int)", "insert into t values (1), (2)")
	// A new column holds the same default in every row, so a unique one only fits a table of one row at most.
	failure(t, l.run("alter table t add column z int unique default 5"), "UNIQUE constraint failed: t.z")
	l.mustRun("alter table t add column z int unique")
	if got := l.q("select count(*) from pragma_index_list('t') where origin = 'u'"); got != "1" {
		t.Errorf("unique indexes: %s", got)
	}
	l.mustRun("insert into t values (3, 1)")
	failure(t, l.run("insert into t values (4, 1)"), "UNIQUE")
	// SQLite cannot drop a unique column, so the inferred down of this alter is refused by SQLite, loudly.
	failure(t, l.run("alter table t drop column z"), "UNIQUE")
}
