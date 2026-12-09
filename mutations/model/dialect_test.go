package model

import (
	lexer "github.com/alecthomas/participle/v2/lexer"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
)

func loadWith(d *Dialect, yml string) (*Project, error) {
	return LoadDialect(d, []fs.FS{fstest.MapFS{"m.yml": {Data: []byte(yml)}}})
}

func TestTheExistingFunctionsMeanPostgres(t *testing.T) {
	p, err := LoadFS(fstest.MapFS{"m.yml": {Data: []byte("sql:\n  - create view v as select 1\n")}})
	if err != nil {
		t.Fatal(err)
	}
	if p.Dialect != Postgres {
		t.Errorf("got dialect %v", p.Dialect)
	}
	m, _ := p.Namespaces[0].Revisions[1].Mutation("m")
	if st := m.Statements[0]; st.Kind != KindReversible || st.Down != "DROP view v;" || st.TextHash == "" {
		t.Errorf("unexpected statement %+v", st)
	}
	if got := Postgres.String(); got != "postgres" {
		t.Errorf("got %q", got)
	}
}

func TestNeutralLoadKeepsEverythingAsWritten(t *testing.T) {
	const yml = `
sql:
  - "--? doc\ncreate table t (a int)"
  - begin
  - auto: create view v as select 1
    settings: [dmut.env.A]
  - up: whatever
    down: more
  - check: delete from t
  - seed: select $5
    data: [[1], [2, 3]]
    settings: [dmut.env.B]
`
	p, err := loadWith(Neutral, yml)
	if err != nil {
		t.Fatal(err)
	}
	if p.Dialect != Neutral || p.Dialect.String() != "neutral" {
		t.Errorf("a neutral project says so, got %v", p.Dialect)
	}
	m, _ := p.Namespaces[0].Revisions[1].Mutation("m")
	want := []struct {
		kind     Kind
		up, down string
	}{
		{KindAuto, "--? doc\ncreate table t (a int)", ""},
		{KindAuto, "begin", ""},
		{KindAuto, "create view v as select 1", ""},
		{KindReversible, "whatever", "more"},
		{KindCheck, "delete from t", ""},
		{KindSeed, "select $5", ""},
	}
	if len(m.Statements) != len(want) {
		t.Fatalf("got %d statements, want %d", len(m.Statements), len(want))
	}
	for i, w := range want {
		st := m.Statements[i]
		if st.Kind != w.kind || st.Up != w.up || st.Down != w.down || st.TextHash != "" {
			t.Errorf("statement %d: %+v, want %+v", i+1, st, w)
		}
	}
	if len(m.Statements[2].Settings) != 1 || len(m.Statements[5].Data) != 2 {
		t.Errorf("settings and data are kept: %+v %+v", m.Statements[2], m.Statements[5])
	}
	if m.Statements[5].DataHash == "" {
		t.Error("the data of a seed is still hashed")
	}
	// Nothing about the structure of the file is relaxed.
	for name, bad := range map[string]string{
		"empty":         "sql:\n  - ' '\n",
		"unknown key":   "sql:\n  - {seed: a, other: b}\n",
		"down alone":    "sql:\n  - {seed: a, down: b}\n",
		"up needs down": "sql:\n  - {up: a}\n",
		"bad setting":   "sql:\n  - {seed: a, settings: [x]}\n",
	} {
		if _, err := loadWith(Neutral, bad); err == nil {
			t.Errorf("%s: should be refused", name)
		}
	}
}

func TestADialectOwnsWhatDiffers(t *testing.T) {
	const yml = "structural: true\nsql:\n  - |\n    --? doc\n    create table t (a int)\n"

	// A dialect without doc comments leaves them in the text.
	plain := *Postgres
	plain.name, plain.docComments = "plain", false
	p, err := loadWith(&plain, yml)
	if err != nil {
		t.Fatal(err)
	}
	m, _ := p.Namespaces[0].Revisions[1].Mutation("m")
	if len(m.Statements) != 1 || !strings.Contains(m.Statements[0].Up, "--? doc") {
		t.Errorf("doc comments should be plain comments: %+v", m.Statements)
	}

	// A dialect without settings refuses them.
	noSettings := *Postgres
	noSettings.name, noSettings.settings = "nosettings", false
	_, err = loadWith(&noSettings, "sql:\n  - seed: select 1\n    settings: [dmut.env.A]\n")
	if err == nil || !strings.Contains(err.Error(), "settings are not available in the nosettings dialect") {
		t.Errorf("want settings refused, got %v", err)
	}
	if _, err := loadWith(&noSettings, "sql:\n  - seed: select 1\n"); err != nil {
		t.Errorf("a statement with no settings is fine: %v", err)
	}

	// The checks of the dialect decide what a default mutation holds and what is transaction control.
	strict := *Postgres
	strict.name, strict.defaultAllowed = "strict", func(toks []lexer.Token) bool { return false }
	if _, err := loadWith(&strict, "sql:\n  - seed: select 1\n"); err == nil || !strings.Contains(err.Error(), "not allowed in a default mutation") {
		t.Errorf("want the default list of the dialect, got %v", err)
	}
	lax := *Postgres
	lax.name, lax.isTransactionControl = "lax", func(toks []lexer.Token) bool { return false }
	if _, err := loadWith(&lax, "structural: true\nsql:\n  - seed: begin\n"); err != nil {
		t.Errorf("the dialect says begin is no transaction control: %v", err)
	}
	if _, err := loadWith(Postgres, "structural: true\nsql:\n  - seed: begin\n"); err == nil {
		t.Error("Postgres refuses begin")
	}
}
