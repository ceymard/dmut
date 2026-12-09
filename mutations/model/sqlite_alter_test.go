package model

import (
	"fmt"
	"strings"
	"testing"
)

func TestParseAlterTable(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{`alter table t add column a int`, `t: add(a) native="add column a int"`},
		{`ALTER TABLE "My T" ADD "a b" int NOT NULL DEFAULT 3`, `"My T": add(a b) native="add column \"a b\" int NOT NULL DEFAULT 3"`},
		{`alter table main.t add column if not exists a int`, `main.t: add(a) ifexists native="add column a int"`},
		{`alter table main . t add column a int not null default (2)`, `main . t: add(a) copy`},
		{`alter table t add column a int default (1)`, `t: add(a) copy`},
		{`alter table t add column a int default current_timestamp`, `t: add(a) copy`},
		{`alter table t add column a int default CURRENT_DATE`, `t: add(a) copy`},
		{`alter table t add column a int generated always as (b) stored`, `t: add(a) copy`},
		{`alter table t add column a int generated always as (b) virtual`, `t: add(a) native="add column a int generated always as (b) virtual"`},
		{`alter table t add column a numeric(10, 2) default 1.5`, `t: add(a) native="add column a numeric(10, 2) default 1.5"`},
		{`alter table t add column a default -.5e-3 not null`, `t: add(a) native="add column a default -.5e-3 not null"`},
		{`alter table t add column a default 'x' references p (id)`, `t: add(a) native="add column a default 'x' references p (id)"`},
		{`alter table t drop column a`, `t: drop(a) native="drop column a"`},
		{`alter table t drop a`, `t: drop(a) native="drop column a"`},
		{`alter table t drop column if exists "a" restrict`, `t: drop(a) ifexists native="drop column \"a\""`},
		{`alter table t drop constraint k`, `t: dropconstraint(k) native="drop constraint k"`},
		{`alter table t drop constraint if exists k`, `t: dropconstraint(k) ifexists native="drop constraint k"`},
		{`alter table t rename to u`, `t: native "rename to u"`},
		{`alter table t rename column a to b`, `t: rename(a>b) native="rename column a to b"`},
		{`alter table t rename a to b`, `t: rename(a>b) native="rename a to b"`},
		{`alter table t add constraint k check (a > 0)`, `t: addconstraint(k check) native="add constraint k check (a > 0)"`},
		{`alter table t add check (a > 0)`, `t: addconstraint( check) native="add check (a > 0)"`},
		{`alter table t add constraint k unique (a)`, `t: addconstraint(k unique) copy`},
		{`alter table t add unique (a)`, `t: addconstraint( unique) copy`},
		{`alter table t add constraint k foreign key (a) references p (id)`, `t: addconstraint(k foreign key) copy`},
		{`alter table t alter column a set default 1 + 2`, `t: setdefault(a "1 + 2") copy`},
		{`alter table t alter a drop default`, `t: dropdefault(a) copy`},
		{`alter table t alter a set not null`, `t: native "alter a set not null"`},
		{`alter table t alter column a drop not null`, `t: native "alter column a drop not null"`},
		{`alter table t alter column a type varchar(10)`, `t: settype(a "varchar(10)") copy`},
		{`alter table t alter column a set data type unsigned big int using a + 1`, `t: settype(a "unsigned big int" using "a + 1") copy`},
		{`alter table t alter a type numeric(10, 2) using (a)`, `t: settype(a "numeric(10, 2)" using "(a)") copy`},
		{`alter table t add column a int default (1), drop column b, alter c set default 'x, y'`, `t: add(a) copy | drop(b) native="drop column b" | setdefault(c "'x, y'") copy`},
		{`alter table t add column a numeric(10, 2) default 1, add b int`, `t: add(a) native="add column a numeric(10, 2) default 1" | add(b) native="add column b int"`},
		{`alter table t alter column a set not null, alter column a set default 1`, `t: native "alter column a set not null" | setdefault(a "1") copy`},
		{`alter table t frobnicate x`, `t: native "frobnicate x"`},
	} {
		at := mustAlter(t, tc.sql)
		var out []string
		for _, a := range at.Actions {
			s := ""
			switch a.Kind {
			case AlterNative:
				out = append(out, fmt.Sprintf("native %q", a.Native))
				continue
			case AlterAddColumn:
				s = "add(" + a.Column + ")"
				if a.IfExists {
					s += " ifexists"
				}
			case AlterDropColumn:
				s = "drop(" + a.Column + ")"
				if a.IfExists {
					s += " ifexists"
				}
			case AlterRenameColumn:
				s = "rename(" + a.Column + ">" + a.NewColumn + ")"
			case AlterAddConstraint:
				s = "addconstraint(" + a.Constraint + " " + a.ConstraintKind.String() + ")"
			case AlterDropConstraint:
				s = "dropconstraint(" + a.Constraint + ")"
				if a.IfExists {
					s += " ifexists"
				}
			case AlterSetDefault:
				s = fmt.Sprintf("setdefault(%s %q)", a.Column, a.Default)
			case AlterDropDefault:
				s = "dropdefault(" + a.Column + ")"
			case AlterSetType:
				s = fmt.Sprintf("settype(%s %q", a.Column, a.Type)
				if a.Using != "" {
					s += fmt.Sprintf(" using %q", a.Using)
				}
				s += ")"
			}
			if a.Native == "" {
				s += " copy"
			} else {
				s += fmt.Sprintf(" native=%q", a.Native)
			}
			out = append(out, s)
		}
		if got := at.TableText + ": " + strings.Join(out, " | "); got != tc.want {
			t.Errorf("%s\n got  %s\n want %s", tc.sql, got, tc.want)
		}
	}
}

func TestParseAlterTableIgnoresOtherStatements(t *testing.T) {
	for _, sql := range []string{"select 1", "create table t (a)", "alter index i rename to j", "drop table t"} {
		parts, _ := SQLite.Split(sql)
		if at, err := ParseAlterTable(parts[0]); at != nil || err != nil {
			t.Errorf("%s: %v %v", sql, at, err)
		}
	}
}

func TestParseAlterTableOffsetsInALaterStatement(t *testing.T) {
	parts, err := SQLite.Split("create table u (b); -- x\n alter table t add column a int default (1); select 1")
	if err != nil || len(parts) != 3 {
		t.Fatal(err)
	}
	at, err := ParseAlterTable(parts[1])
	if err != nil || at.Table != "t" || at.Actions[0].Definition != "a int default (1)" {
		t.Errorf("%+v %v", at, err)
	}
}

func TestInferredDownsOfAlterTable(t *testing.T) {
	for sql, want := range map[string]string{
		"alter table t add column a int default (1)":                                     "alter table t drop column a;",
		"alter table t add column a int, add column b int":                               "alter table t drop column b, drop column a;",
		"alter table t add column a int, add b int, add column c text default 'x'":       "alter table t drop column c, drop column b, drop column a;",
		"alter table main.t add constraint k unique (a), add constraint j check (a > 1)": "alter table main.t drop constraint j, drop constraint k;",
		"alter table t add constraint k foreign key (a) references p":                    "alter table t drop constraint k;",
		"alter table t alter column a set default 1, add column b int":                   "alter table t drop column b, alter column a drop default;",
		"alter table \"t\" add column \"a b\" int":                                       "alter table \"t\" drop column \"a b\";",
		"alter table t rename column a to b, rename column c to d":                       "alter table t rename column d to c, rename column b to a;",
		"alter table t rename column a to b":                                             "alter table t rename column b to a;",
		"alter table t alter column a set default 1":                                     "alter table t alter column a drop default;",
		"alter table t alter a set default 1":                                            "alter table t alter column a drop default;",
	} {
		st, err := SQLite.Infer(sql)
		if want == "" {
			if err == nil {
				t.Errorf("%s: expected no down, got %q", sql, st.Down)
			}
			continue
		}
		if err != nil || strings.Join(strings.Fields(st.Down), " ") != want {
			t.Errorf("%s: got %q %v, want %q", sql, st.Down, err, want)
		}
	}
	// Written as a hand-made list, an action with no reverse leaves the whole list with none.
	for _, sql := range []string{
		"alter table t add column a int, drop column b",
		"alter table t add column a int, alter column b type text",
		"alter table t add column a int, add constraint primary key (a)",
		"alter table t add column if not exists a int",
		"alter table t add unique (a)",
		"alter table t add column a int default (1), drop column a",
		"alter table t alter column a drop default",
		"alter table t alter column a set not null",
		"alter table t add constraint k primary key (a)",
	} {
		if st, err := SQLite.Infer(sql); err == nil {
			t.Errorf("%s: SQLite has no complete down for this, got %q", sql, st.Down)
		}
	}
}

// Postgres and SQLite both reverse every action of a list, last first.
func TestPostgresDownOfSeveralActions(t *testing.T) {
	st, err := Infer("alter table t add column a int, add column b int")
	if err != nil || strings.Join(strings.Fields(st.Down), " ") != "alter table t drop column b, drop column a;" {
		t.Errorf("got %q %v", st.Down, err)
	}
}
