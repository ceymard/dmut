package model

import (
	"strings"
	"testing"
)

func splitTexts(t *testing.T, d *Dialect, sql string) []string {
	t.Helper()
	parts, err := d.Split(sql)
	if err != nil {
		t.Fatalf("%q: %v", sql, err)
	}
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = p.Text
	}
	return out
}

func TestSQLiteSplit(t *testing.T) {
	const trig = "create trigger t_ai after insert on t begin\n  insert into log values (new.id, 'a;b');\n  update t set n = case when new.id > 1 then 1 else 2 end where id = new.id;\nend"
	for name, tt := range map[string]struct {
		sql  string
		want []string
	}{
		"plain":            {"select 1; select 2;", []string{"select 1", "select 2"}},
		"no final":         {"select 1; select 2", []string{"select 1", "select 2"}},
		"empty statements": {";;select 1;;", []string{"select 1"}},
		"only comments":    {"-- a;\n/* b; */", nil},
		"trigger":          {trig, []string{trig}},
		"trigger then more": {
			trig + ";\ncreate table u (a); select 1",
			[]string{trig, "create table u (a)", "select 1"},
		},
		"temp trigger when with case": {
			"create temp trigger if not exists x before update of a, b on t when case when new.a then 1 end begin select 1; end; select 2",
			[]string{"create temp trigger if not exists x before update of a, b on t when case when new.a then 1 end begin select 1; end", "select 2"},
		},
		"explain trigger": {"explain create trigger x after delete on t begin select 1; end; select 2", []string{"explain create trigger x after delete on t begin select 1; end", "select 2"}},
		"keyword looking names": {
			"create trigger t1 after insert on \"end\" begin update `end` set [case] = 1, \"begin\" = new.end where end2 = old.end; delete from end_t; end; select 1",
			[]string{"create trigger t1 after insert on \"end\" begin update `end` set [case] = 1, \"begin\" = new.end where end2 = old.end; delete from end_t; end", "select 1"},
		},
		"column named end":           {"create table t (end int, begin int); select 1", []string{"create table t (end int, begin int)", "select 1"}},
		"trigger as a name":          {"create table trigger (a); select 1", []string{"create table trigger (a)", "select 1"}},
		"semicolons in text":         {"insert into t values ('a;end;', \"b;\", `c;`, [d;]); select 1", []string{"insert into t values ('a;end;', \"b;\", `c;`, [d;])", "select 1"}},
		"comments in trigger":        {"create trigger x after insert on t begin -- a; end\n select 1; /* ; end ; */ end; select 2", []string{"create trigger x after insert on t begin -- a; end\n select 1; /* ; end ; */ end", "select 2"}},
		"block comments do not nest": {"select 1 /* a /* b */; select 2", []string{"select 1", "select 2"}},
		"unterminated comment":       {"select 1; /* never closed ; select 2", []string{"select 1"}},
		"dollars are not quotes":     {"select $1; select '$$'; select $$x$$ from y", []string{"select $1", "select '$$'", "select $$x$$ from y"}},
		"blob":                       {"select x'00ff'; select X'';", []string{"select x'00ff'", "select X''"}},
		"unicode":                    {"select 'é;' as é; select 2", []string{"select 'é;' as é", "select 2"}},
	} {
		t.Run(name, func(t *testing.T) {
			got := splitTexts(t, SQLite, tt.sql)
			if strings.Join(got, "|") != strings.Join(tt.want, "|") {
				t.Errorf("got %q\nwant %q", got, tt.want)
			}
		})
	}
}

func TestSplitGivesSpans(t *testing.T) {
	sql := "  -- hi\n select 'é' ;  /* x */ select 2 -- end"
	parts, err := SQLite.Split(sql)
	if err != nil || len(parts) != 2 {
		t.Fatalf("%v %v", parts, err)
	}
	for _, p := range parts {
		if sql[p.Start:p.End] != p.Text {
			t.Errorf("span %d..%d is %q, not %q", p.Start, p.End, sql[p.Start:p.End], p.Text)
		}
	}
	if parts[0].Text != "select 'é'" || parts[1].Text != "select 2" || len(parts[0].Tokens) != 2 {
		t.Errorf("got %+v", parts)
	}

	pg, err := Postgres.Split("create function f() returns int as $$ select 1; $$ language sql; select 2;")
	if err != nil || len(pg) != 2 || pg[0].Text != "create function f() returns int as $$ select 1; $$ language sql" || pg[1].Text != "select 2" {
		t.Errorf("Postgres spans: %+v %v", pg, err)
	}
	if _, err := Neutral.Split("select 1"); err == nil {
		t.Error("the neutral dialect cuts nothing")
	}
}

func TestSQLiteParametersAreOneToken(t *testing.T) {
	parts, err := SQLite.Split("insert into t values ($2, $1, '$3', ?4, :a) -- $5")
	if err != nil || len(parts) != 1 {
		t.Fatal(parts, err)
	}
	var params []string
	for _, tok := range parts[0].Tokens {
		if len(tok.Value) > 1 && (tok.Value[0] == '$' || tok.Value[0] == '?' || tok.Value[0] == ':') {
			params = append(params, tok.Value)
		}
	}
	if strings.Join(params, " ") != "$2 $1 ?4 :a" {
		t.Errorf("got %v", params)
	}
}

func TestSQLiteInferredDowns(t *testing.T) {
	for sql, want := range map[string]string{
		"create table t (a int)":                                                                       "DROP table t;",
		"create temp table if not exists main.t (a int) strict":                                        "DROP table main.t;",
		"create table `my t` (a int) without rowid":                                                    "DROP table `my t`;",
		"create view v as select 1":                                                                    "DROP view v;",
		"create temporary view if not exists main.v as select 1":                                       "DROP view main.v;",
		"create unique index if not exists i on t (a)":                                                 "DROP index i;",
		"create index main.i on t (a)":                                                                 "DROP index main.i;",
		"create virtual table ft using fts5(a, b)":                                                     "DROP table ft;",
		"create virtual table if not exists ft using fts5(a)":                                          "DROP table ft;",
		"create trigger tr after insert on t begin select 1; select 2; end":                            "DROP trigger tr;",
		"create temp trigger if not exists main.tr instead of update of a, b on v begin select 1; end": "DROP trigger main.tr;",
		"create trigger tr update on t begin select 1; end":                                            "DROP trigger tr;",
		"alter table t add column c int":                                                               "alter table t drop column c;",
		"alter table t add c int":                                                                      "alter table t drop column c;",
		"alter table t rename column a to b":                                                           "alter table t rename column b to a;",
		"alter table t alter column a set default 1":                                                   "alter table t alter column a drop default;",
		"alter table t add constraint k check (a > 0)":                                                 "alter table t drop constraint k;",
	} {
		st, err := SQLite.Infer(sql)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if st.Kind != KindReversible || strings.Join(strings.Fields(st.Down), " ") != want {
			t.Errorf("%s: got %s %q, want %q", sql, st.Kind, st.Down, want)
		}
	}
	for _, sql := range []string{
		"create function f() returns int as $$ select 1 $$ language sql",
		"create role r",
		"create schema s",
		"grant select on t to r",
		"create type x as (a int)",
		"alter table t drop column c",
		"alter table t rename to u",
		"alter table t rename constraint a to b",
	} {
		if _, err := SQLite.Infer(sql); err == nil {
			t.Errorf("%s: SQLite has no inferred down for this", sql)
		}
	}
	if _, err := SQLite.Infer("comment on table t is 'x'"); err == nil || !strings.Contains(err.Error(), "COMMENT ON") {
		t.Errorf("COMMENT ON does not exist in SQLite, got %v", err)
	}
	if _, err := SQLite.Infer("create table a (x int); create table b (x int)"); err == nil {
		t.Error("a plain string is one statement")
	}
}

func TestSQLiteDocCommentsAreComments(t *testing.T) {
	st, err := SQLite.Infer("--? a doc\ncreate table t (\n  --? a column\n  a int)")
	if err != nil || st.Kind != KindReversible || st.Down != "DROP table t;" {
		t.Fatalf("%+v %v", st, err)
	}
	p, err := loadWith(SQLite, "sql:\n  - |\n    --? documented\n    create table t (a int)\nstructural: true\n")
	if err != nil {
		t.Fatal(err)
	}
	m, _ := p.Namespaces[0].Revisions[1].Mutation("m")
	if len(m.Statements) != 1 {
		t.Errorf("a doc comment makes no doc statement in SQLite, got %d statements", len(m.Statements))
	}
	// And it does not change the digest.
	other, _ := loadWith(SQLite, "sql:\n  - |\n    -- documented\n    create table t (a int)\nstructural: true\n")
	m2, _ := other.Namespaces[0].Revisions[1].Mutation("m")
	if m.Statements[0].TextHash != m2.Statements[0].TextHash {
		t.Error("comments are not part of a digest")
	}
}

func TestSQLiteLoadChecks(t *testing.T) {
	const trig = "create trigger tr after insert on t begin\n  insert into log values (new.id);\n  update t set n = case when new.id then 1 else 2 end;\nend;"
	ok := func(name, yml string) {
		t.Helper()
		if _, err := loadWith(SQLite, yml); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	fails := func(name, yml, want string) {
		t.Helper()
		_, err := loadWith(SQLite, yml)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: want an error with %q, got %v", name, want, err)
		}
	}
	ok("trigger in up and down", "structural: true\nsql:\n  - up: |\n      "+strings.ReplaceAll(trig, "\n", "\n      ")+"\n      select 1;\n    down: |\n      drop trigger tr;\n      "+strings.ReplaceAll(trig, "\n", "\n      ")+"\n")
	ok("trigger in a default mutation", "sql:\n  - "+strings.ReplaceAll(trig, "\n", " ")+"\n")
	fails("lone begin", "structural: true\nsql:\n  - up: begin\n    down: end\n", "controls the transaction")
	fails("end after a trigger is still control", "structural: true\nsql:\n  - up: select 1; end\n    down: select 1\n", "controls the transaction")
	fails("commit", "structural: true\nsql:\n  - seed: commit\n", "controls the transaction")
	fails("savepoint", "structural: true\nsql:\n  - seed: savepoint a\n", "controls the transaction")
	fails("settings", "sql:\n  - seed: select 1\n    settings: [dmut.env.A]\n", "settings are not available")
	fails("comment on", "structural: true\nsql:\n  - up: comment on table t is 'x'\n    down: select 1\n", "COMMENT ON")
	fails("a table in a default mutation", "sql:\n  - create table t (a int)\n", "not allowed in a default mutation")
	fails("an index in a default mutation", "sql:\n  - create index i on t (a)\n", "not allowed in a default mutation")
	fails("an alter in a default mutation", "sql:\n  - alter table t add column a int\n", "not allowed in a default mutation")
	fails("a pragma in a default mutation", "sql:\n  - seed: pragma user_version = 3\n", "not allowed in a default mutation")
	for _, s := range []string{
		"create view v as select 1", "drop view v", "create temp view v as select 1", "drop trigger if exists x",
		"insert into t values (1)", "replace into t values (1)", "update t set a = 1", "delete from t", "select 1",
		"with x as (select 1) select * from x",
	} {
		ok(s, "sql:\n  - seed: "+s+"\n")
	}
	ok("a check", "sql:\n  - check: select count(*) = 0 from t\n")
	fails("a check that writes", "sql:\n  - check: delete from t\n", "check must be a single SELECT")
}

func TestSQLiteDataParameters(t *testing.T) {
	_, err := loadWith(SQLite, "sql:\n  - seed: insert into t values ($2, $1)\n    data: [[a, b], [c, null]]\n")
	if err != nil {
		t.Fatal(err)
	}
	_, err = loadWith(SQLite, "sql:\n  - seed: insert into t values ($2, '$3', $1) -- $9\n    data: [[a, b, c]]\n")
	if err == nil || !strings.Contains(err.Error(), "uses $1 to $2") {
		t.Errorf("a $n in a string or a comment is not a parameter, got %v", err)
	}
}

func TestSQLiteDigestsDiffer(t *testing.T) {
	a, _ := loadWith(SQLite, "structural: true\nsql:\n  - create table t (a int)\n")
	b, _ := loadWith(SQLite, "structural: true\nsql:\n  - create   table t (a int)  -- other\n")
	c, _ := loadWith(SQLite, "structural: true\nsql:\n  - create table t (b int)\n")
	hash := func(p *Project) string {
		m, _ := p.Namespaces[0].Revisions[1].Mutation("m")
		return m.Statements[0].TextHash
	}
	if hash(a) != hash(b) || hash(a) == hash(c) {
		t.Error("whitespace and comments are not part of the digest, the SQL is")
	}
}
