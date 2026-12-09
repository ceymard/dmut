package engine

import (
	"bytes"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/ceymard/dmut/v3/mutations/model"
)

func loadAs(t *testing.T, d *model.Dialect, files map[string]string) *model.Project {
	t.Helper()
	fsys := fstest.MapFS{}
	for name, content := range files {
		fsys[name] = &fstest.MapFile{Data: []byte(content)}
	}
	p, err := model.LoadDialect(d, []fs.FS{fsys})
	if err != nil {
		t.Fatalf("%v\n%v", err, files)
	}
	return p
}

// canon is everything a project holds that a run depends on, as text, with mutations in name
// order and no file names.
func canon(p *model.Project) string {
	var b strings.Builder
	list := func(muts []*model.Mutation) {
		sorted := append([]*model.Mutation(nil), muts...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
		for _, m := range sorted {
			fmt.Fprintf(&b, "  mutation %q ns=%q structural=%v reapply=%#v\n", m.Name, m.Namespace, m.Structural, m.ReapplyOn)
			for _, d := range m.Deps {
				fmt.Fprintf(&b, "    dep %q %#v\n", d.Pattern, d.ReapplyOn)
			}
			for i, st := range m.Statements {
				fmt.Fprintf(&b, "    %d %s up=%q down=%q text=%s data=%s settings=%+v\n", i, st.Kind, st.Up, st.Down, st.TextHash, st.DataHash, st.Settings)
				for _, row := range st.Data {
					for _, v := range row {
						if v == nil {
							b.WriteString("      <null>")
						} else {
							fmt.Fprintf(&b, "      %q", *v)
						}
					}
					b.WriteString("\n")
				}
			}
		}
	}
	for _, ns := range p.Namespaces {
		fmt.Fprintf(&b, "namespace %q %d-%d\n", ns.Name, ns.Min, ns.Max)
		for n := ns.Min; n <= ns.Max; n++ {
			rev := ns.Revisions[n]
			fmt.Fprintf(&b, " revision %d mode=%q delete=%q\n", n, rev.Mode, rev.Delete)
			list(rev.Mutations)
			b.WriteString(" override\n")
			list(rev.Override)
		}
	}
	for _, w := range p.Warnings {
		fmt.Fprintf(&b, "warning %q %d %s\n", w.Mutation, w.Position, w.Message)
	}
	return b.String()
}

// roundTrip reads files as written, collects them and checks the result loads to what the
// files load to.
func roundTrip(t *testing.T, files map[string]string) {
	t.Helper()
	want := canon(loadAs(t, model.Postgres, files))
	var out bytes.Buffer
	if err := Collect(loadAs(t, model.Neutral, files), &out); err != nil {
		t.Fatal(err)
	}
	got := canon(loadAs(t, model.Postgres, map[string]string{"out.yml": out.String()}))
	if got != want {
		t.Errorf("collect changed the project.\nwritten:\n%s\nwant:\n%s\ngot:\n%s", out.String(), want, got)
	}
	// Again: what was written is written back the same.
	var again bytes.Buffer
	if err := Collect(loadAs(t, model.Neutral, map[string]string{"out.yml": out.String()}), &again); err != nil {
		t.Fatal(err)
	}
	if again.String() != out.String() {
		t.Errorf("collecting twice should give the same file:\n%s\n----\n%s", out.String(), again.String())
	}
}

const neutralEverything = `revision: 3
namespace: shop
mode: force
delete: [old]
override:
  items:
    structural: true
    sql:
      - create table items (id int, name text, born date)
mutations:
  items:
    structural: true
    sql:
      - |
        --? The items.
        create table items (
          --? Its key.
          id int,
          --? A constraint, named.
          constraint pos check (id > 0)
        )
      - |
        --? the name
        alter table items add column name text
      - /*? A view,
            on two lines. */
        create view v as select * from items
  items.seed:
    deps: [items, {name: 'other.*', reapply_on: [dep_appended, deps_grow]}, {name: '**', reapply_on: []}]
    reapply_on: [dep_reapplied]
    sql:
      - comment on table items is 'hello'
      - up: create function f() returns int language sql as 'select 1'
        down: drop function f()
      - up: |
          --? kept as a plain comment, an explicit up is not read for doc comments
          create view plain as select 1
        down: drop view plain
      - auto: create view v2 as select * from items
        settings: [dmut.env.A, {name: dmut.values.b, tracked: false, saved: true}]
      - seed: insert into items values ($1, $2, $3)
        data:
          - [1, "007", null]
          - [2, "a: b", "-1"]
          - [3, true, '{"k": [1, 2]}']
          - [4, "multi\nline", "  padded  "]
        settings: [dmut.env.A]
      - seed: insert into items values (9, 'x', null) on conflict do nothing
        data: []
      - check: select count(*) > 0 from items
      - |-
        create view v3 as select 1
          -- trailing
      - "  create view v4 as select 'starts with spaces'  "
  other.a: {}
  other.b:
    structural: true
`

const neutralSecond = `revision: 3
namespace: shop
mutations:
  late:
    sql:
      - create view late as select 1
---
revision: 1
namespace: other
mutations:
  x:
    structural: true
    sql:
      - "create table \"seed: not a key\" (a int)"
---
namespace: other
structural: true
sql:
  - create type t as enum ('a', 'b')
`

func TestNeutralRoundTrips(t *testing.T) {
	roundTrip(t, map[string]string{"a.yml": neutralEverything})
	roundTrip(t, map[string]string{"a.yml": neutralEverything, "b.yml": neutralSecond})
	// The same mutation as a file of its own.
	roundTrip(t, map[string]string{
		"api.users.yml": "namespace: x\nstructural: true\nsql:\n  - |\n    --? doc\n    create table api.users (a int)\n",
		"api.yml":       "namespace: x\nstructural: true\nsql:\n  - create schema api\n",
		"free.yml":      "structural: true\nsql:\n  - create schema free\n",
	})
}

func TestNeutralRoundTripsTheExamples(t *testing.T) {
	for _, dir := range []string{"hotel", "revisions", "revisions-tutorial"} {
		t.Run(dir, func(t *testing.T) {
			files := map[string]string{}
			root := filepath.Join("..", "..", "examples", dir)
			err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return err
				}
				content, err := os.ReadFile(path)
				files[strings.TrimPrefix(path, root+"/")] = string(content)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			roundTrip(t, files)
		})
	}
}

func TestNeutralExplodeRoundTrips(t *testing.T) {
	files := map[string]string{"a.yml": neutralEverything, "b.yml": neutralSecond}
	want := loadAs(t, model.Postgres, files)
	exploded := map[string]string{}
	if err := Explode(loadAs(t, model.Neutral, files), func(name, contents string) error { exploded[name] = contents; return nil }); err != nil {
		t.Fatal(err)
	}
	got := loadAs(t, model.Postgres, exploded)
	// What explode keeps is the highest revision of each namespace, as one revision.
	for _, ns := range want.Namespaces {
		var back *model.Namespace
		for _, g := range got.Namespaces {
			if g.Name == ns.Name {
				back = g
			}
		}
		if back == nil {
			t.Fatalf("namespace %q is gone", ns.Name)
		}
		effective := ns.Revisions[ns.Max].Effective()
		if len(effective) != len(back.Revisions[back.Max].Mutations) {
			t.Fatalf("namespace %q: %d mutations, want %d", ns.Name, len(back.Revisions[back.Max].Mutations), len(effective))
		}
		a := &model.Project{Namespaces: []*model.Namespace{{Name: ns.Name, Min: 1, Max: 1, Revisions: map[int]*model.Revision{1: {Namespace: ns.Name, Number: 1, Mutations: effective}}}}}
		bk := &model.Project{Namespaces: []*model.Namespace{{Name: ns.Name, Min: 1, Max: 1, Revisions: map[int]*model.Revision{1: {Namespace: ns.Name, Number: 1, Mutations: back.Revisions[back.Max].Mutations}}}}}
		if canon(a) != canon(bk) {
			t.Errorf("namespace %q changed:\n%s\n----\n%s", ns.Name, canon(a), canon(bk))
		}
	}
}

func TestNeutralKeepsStatementsAsWritten(t *testing.T) {
	files := map[string]string{"m.yml": `
sql:
  - "--? doc\ncreate table t (a int)"
  - begin
  - insert into t values (1) /* no down for me */
  - up: this is not sql ((
    down: nor this
  - seed: select from from
    data: [[1, 2], [3]]
  - check: delete from t
`}
	if _, err := model.LoadDialect(model.Postgres, []fs.FS{fstest.MapFS{"m.yml": {Data: []byte(files["m.yml"])}}}); err == nil {
		t.Fatal("the Postgres dialect should refuse these statements")
	}
	p := loadAs(t, model.Neutral, files)
	m, _ := p.Namespaces[0].Revisions[1].Mutation("m")
	if len(m.Statements) != 6 {
		t.Fatalf("got %d statements: %+v", len(m.Statements), m.Statements)
	}
	if st := m.Statements[0]; st.Kind != model.KindAuto || st.Up != "--? doc\ncreate table t (a int)" || st.Down != "" {
		t.Errorf("a plain string is kept as is: %+v", st)
	}
	if st := m.Statements[3]; st.Kind != model.KindReversible || st.Up != "this is not sql ((" || st.Down != "nor this" {
		t.Errorf("an explicit up and down are kept: %+v", st)
	}
	if st := m.Statements[4]; st.Kind != model.KindSeed || len(st.Data) != 2 {
		t.Errorf("a seed keeps its data whatever its length: %+v", st)
	}
	if p.Dialect != model.Neutral {
		t.Error("a project read as written says so")
	}
	if err := Apply(t.Context(), nopBackend{}, p, Options{}); err == nil || !strings.Contains(err.Error(), "without a dialect") {
		t.Errorf("such a project must not run, got %v", err)
	}
}

// fuzzText is made of what a yaml writer gets wrong first.
var fuzzAlphabet = []string{
	"a", "Z", "é", "ß", "漢", "😀", " ", "  ", "\t", "\n", "\n\n", "\r", "\r\n", "-", "- ", "?", "? ", ":", ": ", "#", " #", "'", "''", "\"", "\\", "\\n", "|", ">", "&", "*", "!", "%", "@", "`",
	"{", "}", "[", "]", ",", "0", "1", "1.5", "0x1f", "1e3", ".5", "+1", "-1", "true", "null", "yes", "No", "~", "---", "...", "<<", "=", "\x00", "\x07", "\x1b", "\x7f", "\u0085", "\u2028", "\ufeff", "$$", "$1",
}

func fuzzString(r *rand.Rand, max int) string {
	var b strings.Builder
	for range r.Intn(max) {
		b.WriteString(fuzzAlphabet[r.Intn(len(fuzzAlphabet))])
	}
	return b.String()
}

// TestNeutralWritesAnyText builds projects by hand out of awkward strings, writes them and
// reads them back: the text of a statement, a data cell or a namespace never changes.
func TestNeutralWritesAnyText(t *testing.T) {
	r := rand.New(rand.NewSource(42))
	for i := range 5000 {
		text := fuzzString(r, 12)
		if strings.TrimSpace(text) == "" {
			continue
		}
		cell := fuzzString(r, 6)
		ns := fuzzString(r, 4)
		kinds := []model.Kind{model.KindAuto, model.KindSeed, model.KindCheck, model.KindReversible}
		st := model.Statement{Kind: kinds[r.Intn(len(kinds))], Up: text}
		switch st.Kind {
		case model.KindReversible:
			st.Down = "d" + fuzzString(r, 6)
		case model.KindSeed:
			if r.Intn(2) == 0 {
				null := (*string)(nil)
				st.Data = [][]*string{{&cell, null}}
			}
		}
		if r.Intn(3) == 0 {
			st.Settings = []model.Setting{{Name: "dmut.env.A", Tracked: true}}
		}
		p := &model.Project{Namespaces: []*model.Namespace{{Name: ns, Min: 1, Max: 1, Revisions: map[int]*model.Revision{
			1: {Namespace: ns, Number: 1, Mutations: []*model.Mutation{{Name: "m", Namespace: ns, Statements: []model.Statement{st}}}},
		}}}}
		var out bytes.Buffer
		if err := Collect(p, &out); err != nil {
			t.Fatal(err)
		}
		back, err := model.LoadDialect(model.Neutral, []fs.FS{fstest.MapFS{"o.yml": {Data: out.Bytes()}}})
		if err != nil {
			t.Fatalf("case %d: %v\n%s", i, err, out.String())
		}
		got := back.Namespaces[0].Revisions[1].Mutations[0].Statements[0]
		if back.Namespaces[0].Name != ns || got.Kind != st.Kind || got.Up != text || got.Down != st.Down || fmt.Sprint(got.Data) != fmt.Sprint(st.Data) && !sameData(got.Data, st.Data) {
			t.Fatalf("case %d: written\n%s\nread namespace %q statement %+v\nwant namespace %q statement %+v", i, out.String(), back.Namespaces[0].Name, got, ns, st)
		}
	}
}

func sameData(a, b [][]*string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if len(a[i]) != len(b[i]) {
			return false
		}
		for j := range a[i] {
			if (a[i][j] == nil) != (b[i][j] == nil) || a[i][j] != nil && *a[i][j] != *b[i][j] {
				return false
			}
		}
	}
	return true
}

// nopBackend is a backend that is never reached: Apply refuses the project before using it.
type nopBackend struct{ Backend }

func (nopBackend) Dialect() *model.Dialect { return model.Postgres }
func (nopBackend) Log() *Log               { return NewLog(nil) }

func TestNeutralRoundTripsNamesThatLookLikeOtherThings(t *testing.T) {
	var b strings.Builder
	b.WriteString("revision: 2\nnamespace: \"123\"\ndelete: ['1', 'y']\nmutations:\n")
	names := []string{"1", "1.2", "y", "n", "true", "no", "null", "0x1f", "1e3", "1_000", "a.1", "-", "e", "Yes", "NULL", "0o7", "inf", "nan"}
	for i, name := range names {
		dep := "[]"
		if i > 0 {
			dep = fmt.Sprintf("[%q]", names[i-1])
		}
		fmt.Fprintf(&b, "  %q:\n    deps: %s\n    structural: true\n    sql:\n      - create schema s%d\n", name, dep, i)
	}
	roundTrip(t, map[string]string{"names.yml": b.String()})
}

// A project made by hand leaves its dialect nil, which the writers take as Postgres: what the
// v3 API wrote before dialects existed.
func TestAProjectMadeByHandIsWrittenAsPostgres(t *testing.T) {
	mut := func(sql ...string) *model.Mutation {
		m := &model.Mutation{Name: "m", Structural: true}
		for _, s := range sql {
			st, err := model.Infer(s)
			if err != nil {
				t.Fatal(err)
			}
			m.Statements = append(m.Statements, st)
		}
		return m
	}
	m := mut("create table t (a int)", "comment on table t is 'x'", "alter type color add value if not exists 'b'")
	p := &model.Project{Namespaces: []*model.Namespace{{Min: 1, Max: 1, Revisions: map[int]*model.Revision{1: {Number: 1, Mutations: []*model.Mutation{m}}}}}}
	var out bytes.Buffer
	if err := Collect(p, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "up:") || strings.Contains(out.String(), "seed:") {
		t.Errorf("inferable statements are plain strings:\n%s", out.String())
	}
	back := loadAs(t, model.Postgres, map[string]string{"o.yml": out.String()})
	got, _ := back.Namespaces[0].Revisions[1].Mutation("m")
	for i, st := range m.Statements {
		want, _ := model.TextHash(st.Kind, st.Up, st.Down)
		if got.Statements[i].Kind != st.Kind || got.Statements[i].TextHash != want {
			t.Errorf("statement %d changed: %+v, want %+v", i, got.Statements[i], st)
		}
	}
}
