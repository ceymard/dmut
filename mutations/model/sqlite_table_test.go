package model

import (
	"fmt"
	"strings"
	"testing"
)

// describeTable lists what ParseTable found: each column with its type and constraints, and each
// table constraint with its columns, separated by semicolons.
func describeTable(d *TableDef) string {
	var out []string
	for _, it := range d.items {
		if it.column != nil {
			c := it.column
			s := fmt.Sprintf("col %s [%s]", c.Name, c.Type)
			for _, k := range c.Constraints {
				s += " " + k.Kind.String()
				if k.Name != "" {
					s += "(" + k.Name + ")"
				}
			}
			out = append(out, s)
			continue
		}
		s := "tab " + it.cons.Kind.String()
		if it.cons.Name != "" {
			s += "(" + it.cons.Name + ")"
		}
		out = append(out, s+" "+strings.Join(it.cons.Columns, ","))
	}
	return strings.Join(out, "; ")
}

func TestParseTable(t *testing.T) {
	for _, tc := range []struct{ sql, name, want string }{
		{`CREATE TABLE t (a, b)`, "t", `col a []; col b []`},
		{`CREATE TABLE "my ""t""" ("a b" int, ` + "`c`" + ` text, [d e] real, 'f' blob)`, `my "t"`, `col a b [int]; col c [text]; col d e [real]; col f [blob]`},
		{`CREATE TABLE main.t (a)`, "t", `col a []`},
		{`CREATE TABLE "main" . "t" (a)`, "t", `col a []`},
		{`CREATE TABLE IF NOT EXISTS [x.y] (a)`, "x.y", `col a []`},
		{`create temp table t (a)`, "t", `col a []`},
		{`CREATE TABLE t (a varchar(10), b unsigned big int, c numeric(10, 2) not null, d double precision, e "my type" (3))`, "t",
			`col a [varchar (10)]; col b [unsigned big int]; col c [numeric (10, 2)] not null; col d [double precision]; col e [my type (3)]`},
		{`CREATE TABLE t (a integer primary key autoincrement, b text not null default 'x, (y' unique, c default -1.5e+3 check (c > (1 + 2)), d default (abs(-1)) collate nocase)`, "t",
			`col a [integer] primary key; col b [text] not null default unique; col c [] default check; col d [] default collate`},
		{`CREATE TABLE t (a int constraint pk primary key desc on conflict replace, b constraint nn not null on conflict ignore constraint uq unique on conflict abort)`, "t",
			`col a [int] primary key(pk); col b [] not null(nn) unique(uq)`},
		{`CREATE TABLE t (a references p (id) on delete set null on update cascade not deferrable initially deferred not null, b references p match full deferrable, c references p on delete set default on delete no action)`, "t",
			`col a [] foreign key not null; col b [] foreign key; col c [] foreign key`},
		{`CREATE TABLE t (a int, b int generated always as (a + 1) virtual, c as (a * 2) stored, d int as (a) not null)`, "t",
			`col a [int]; col b [int] generated; col c [] generated; col d [int] generated not null`},
		{`CREATE TABLE t (a, b, primary key (a, b), unique (b collate nocase desc), check (a > b), foreign key (a, b) references p (x, y) on delete cascade)`, "t",
			`col a []; col b []; tab primary key a,b; tab unique b; tab check ; tab foreign key a,b`},
		{`CREATE TABLE t (a, b, constraint k unique (a) check (b > 0) constraint j foreign key (b) references p primary key (a))`, "t",
			`col a []; col b []; tab unique(k) a; tab check ; tab foreign key(j) b; tab primary key a`},
		{"CREATE TABLE t (a, -- a, comment (\n b /* another, ( */, constraint k unique (a) -- last\n)", "t", `col a []; col b []; tab unique(k) a`},
		{`CREATE TABLE t (key, action, match, generated, always, "primary", "check" int, "constraint")`, "t",
			`col key []; col action []; col match []; col generated []; col always []; col primary []; col check [int]; col constraint []`},
		{`CREATE TABLE t (a text default 'it''s, (a trap', b text check (b <> ')'), c)`, "t", `col a [text] default; col b [text] check; col c []`},
		{`CREATE TABLE t (a, b) WITHOUT ROWID, STRICT`, "t", `col a []; col b []`},
		{`CREATE TABLE t (é int, 名前 text)`, "t", `col é [int]; col 名前 [text]`},
	} {
		d, err := ParseTable(tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		if d.Name != tc.name || describeTable(d) != tc.want {
			t.Errorf("%s\n got  %q %s\n want %q %s", tc.sql, d.Name, describeTable(d), tc.name, tc.want)
		}
	}
}

func TestParseTableOptionsAndSchema(t *testing.T) {
	for sql, want := range map[string]string{
		`CREATE TABLE t (a)`:                         " t false false",
		`CREATE TABLE temp.t (a) WITHOUT ROWID`:      "temp t true false",
		`CREATE TABLE "X"."T" (a) STRICT`:            "X T false true",
		`CREATE TABLE t (a) STRICT, WITHOUT ROWID`:   " t true true",
		`CREATE TABLE t (a) strict , without  rowid`: " t true true",
	} {
		d, err := ParseTable(sql)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		got := fmt.Sprintf("%s %s %v %v", d.Schema, d.Name, d.WithoutRowid, d.Strict)
		if got != want {
			t.Errorf("%s: got %q want %q", sql, got, want)
		}
	}
}

func TestNameHelpers(t *testing.T) {
	for in, want := range map[string]string{`abc`: "abc", `"a""b"`: `a"b`, "`a``b`": "a`b", `[a b]`: "a b", `'it''s'`: "it's", `"`: `"`, ``: ``} {
		if got := UnquoteName(in); got != want {
			t.Errorf("UnquoteName(%s) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{`a.b`: "a|b", `"a.b".c`: `"a.b"|c`, "`a``.b`.[c.d]": "`a``.b`|[c.d]", `"a"".b"`: `"a"".b"`, `x`: "x", `'a.b'.c`: `'a.b'|c`} {
		if got := strings.Join(splitDotted(in), "|"); got != want {
			t.Errorf("splitDotted(%s) = %q, want %q", in, got, want)
		}
	}
	if !SameName("Ab_C", "aB_c") || SameName("é", "É") || SameName("a", "ab") || SameName("K", "K") {
		t.Errorf("only the ASCII letters fold")
	}
	if FoldName("ABC é") != "abc é" {
		t.Errorf("FoldName")
	}
}

func TestQualifyObject(t *testing.T) {
	for in, want := range map[string]string{
		`CREATE INDEX i ON t (a)`:                                              `CREATE INDEX "main".i ON t (a)`,
		`CREATE UNIQUE INDEX "i x" on t(a) where a > 1`:                        `CREATE UNIQUE INDEX "main"."i x" on t(a) where a > 1`,
		`CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END`:               `CREATE TRIGGER "main".g AFTER INSERT ON t BEGIN SELECT 1; END`,
		`CREATE TRIGGER IF NOT EXISTS g AFTER INSERT ON t BEGIN SELECT 1; END`: `CREATE TRIGGER IF NOT EXISTS "main".g AFTER INSERT ON t BEGIN SELECT 1; END`,
	} {
		got, err := QualifyObject(in, "main")
		if err != nil || got != want {
			t.Errorf("%s\n got  %q %v\n want %q", in, got, err, want)
		}
	}
	for _, in := range []string{`CREATE INDEX a.i ON t (a)`, `CREATE TABLE t (a)`, `CREATE INDEX a . i ON t (a)`} {
		if _, err := QualifyObject(in, "main"); err == nil {
			t.Errorf("%s: expected an error", in)
		}
	}
}

func TestTriggerTable(t *testing.T) {
	for in, want := range map[string]string{
		`CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END`:              "|t",
		`CREATE TRIGGER g AFTER UPDATE OF a, b ON main.t BEGIN SELECT 1; END`: "main|t",
		`CREATE TRIGGER g INSTEAD OF DELETE ON "x"."y z" BEGIN SELECT 1; END`: "x|y z",
		`CREATE TRIGGER g BEFORE DELETE ON "temp" . t BEGIN SELECT 1; END`:    "temp|t",
	} {
		schema, table, start, end, err := TriggerTable(in)
		if err != nil || schema+"|"+table != want || start >= end {
			t.Errorf("%s: %q %q %v", in, schema, table, err)
		}
	}
}
