package sqlite

import (
	"context"
	"testing"
)

// revisions are two revisions of one namespace: r2 adds a column in a child mutation, inserts a
// row, and squashes both into one consolidated definition.
func revisions() map[string]string {
	return map[string]string{
		"r1.yml": "revision: 1\nnamespace: x\nmutations:\n  t:\n    structural: true\n    sql:\n      - create table t (name text)\n",
		"r2.yml": `revision: 2
namespace: x
mutations:
  t:
    structural: true
    sql:
      - create table t (name text)
  t.age:
    structural: true
    sql:
      - alter table t add column age int
      - seed: insert into t (name) values ('from r2')
override:
  t:
    structural: true
    sql:
      - create table t (name text, age int)
delete: [t.age]
`,
	}
}

func TestAnEmptyDatabaseGetsOnlyTheLatestRevision(t *testing.T) {
	path := dbPath(t)
	mustApply(t, path, revisions())
	want(t, path, "select distinct revision from __dmut_mutations where namespace = 'x'", "2")
	want(t, path, "select count(*) from __dmut_mutations where namespace = 'x'", "1")
	want(t, path, "select count(*) from t", "1")
}

func TestRevisionsKeepTheData(t *testing.T) {
	path := dbPath(t)
	all := revisions()
	mustApply(t, path, map[string]string{"r1.yml": all["r1.yml"]})
	want(t, path, "select distinct revision from __dmut_mutations where namespace = 'x'", "1")
	exec(t, path, "insert into t values ('written at revision 1')")

	mustApply(t, path, all)
	want(t, path, "select distinct revision from __dmut_mutations where namespace = 'x'", "2")
	want(t, path, "select count(*) from t where name = 'written at revision 1'", "1")
	want(t, path, "select count(*) from t where name = 'from r2'", "1")
	want(t, path, "select count(*) from pragma_table_info('t') where name = 'age'", "1")
	// What the override says is what is recorded, and the mutation it replaced is gone.
	want(t, path, "select up from __dmut_statements where namespace = 'x'", "create table t (name text, age int)")

	l := &logs{}
	if err := Apply(context.Background(), path, []string{dir(t, all)}, opts(l)); err != nil {
		t.Fatalf("%+v", err)
	}
	if !l.has("no changes to apply") {
		t.Errorf("an up to date database is left alone: %v", l.messages(0))
	}
}

func TestReplayingEveryRevision(t *testing.T) {
	path := dbPath(t)
	o := Options{Commit: true, All: true}
	if err := Apply(context.Background(), path, []string{dir(t, revisions())}, o); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select distinct revision from __dmut_mutations where namespace = 'x'", "2")
	want(t, path, "select count(*) from t where name = 'from r2'", "1")
}

func TestADatabaseAheadOfItsFilesIsAnError(t *testing.T) {
	path := dbPath(t)
	all := revisions()
	mustApply(t, path, all)
	err := apply(t, path, map[string]string{"r1.yml": all["r1.yml"]})
	failure(t, err, "revision 2", "up to revision 1")
}

func TestDeleteForgetsAMutationWithoutTouchingTheTable(t *testing.T) {
	path := dbPath(t)
	r1 := "revision: 1\nnamespace: x\nmutations:\n  t:\n    structural: true\n    sql:\n      - create table t (a)\n  u:\n    structural: true\n    sql:\n      - create table u (a)\n"
	r2 := "revision: 2\nnamespace: x\ndelete: [u]\nmutations:\n  t:\n    structural: true\n    sql:\n      - create table t (a)\n  u:\n    structural: true\n    sql:\n      - create table u (a)\n"
	mustApply(t, path, map[string]string{"r1.yml": r1})
	mustApply(t, path, map[string]string{"r1.yml": r1, "r2.yml": r2})
	want(t, path, "select name from __dmut_mutations where namespace = 'x'", "t")
	want(t, path, "select count(*) from sqlite_master where name = 'u'", "1")
	want(t, path, "select count(*) from __dmut_statements where mutation = 'u'", "0")
}

func TestOverrideAdoptsWhatIsThereAndFailsOnWhatIsNot(t *testing.T) {
	path := dbPath(t)
	exec(t, path, "create table t (id integer primary key, name text)", "insert into t values (1, 'mine')")
	o := Options{Commit: true, Override: true}
	if err := Apply(context.Background(), path, []string{dir(t, map[string]string{"a.yml": table})}, o); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select * from t", "1|mine")
	want(t, path, "select count(*) from __dmut_statements where mutation = 'a'", "1")

	// The test phase finds that the object the record stands for is not there.
	missing := dbPath(t)
	failure(t, Apply(context.Background(), missing, []string{dir(t, map[string]string{"a.yml": table})}, o), "test phase", "no such table")
}

func TestRecordsKeepNoListApartFromAnEmptyList(t *testing.T) {
	path := dbPath(t)
	files := dir(t, map[string]string{
		"a.yml": "structural: true\nsql:\n  - create table a (x)\n",
		"b.yml": "deps:\n  - name: a\n    reapply_on: []\n  - a\nreapply_on: []\nsql:\n  - create view b as select * from a\n",
		"c.yml": "deps: [a]\nreapply_on: [dep_appended, deps_grow]\nsql:\n  - create view c as select * from a\n",
	})
	if err := Apply(context.Background(), path, []string{files}, opts(nil)); err != nil {
		t.Fatalf("%+v", err)
	}
	want(t, path, "select name, ifnull(reapply_on, 'none') from __dmut_mutations where namespace = '' order by name", "a|none;b|[];c|[\"dep_appended\",\"deps_grow\"]")
	want(t, path, "select mutation, position, entry, ifnull(reapply_on, 'none'), matched from __dmut_deps where namespace = '' order by mutation, position", "b|1|a|[]|[\"a\"];b|2|a|none|[\"a\"];c|1|a|none|[\"a\"]")
	// And what is read back is what was written: nothing changes on the next run.
	l := &logs{}
	if err := Apply(context.Background(), path, []string{files}, opts(l)); err != nil {
		t.Fatal(err)
	}
	if l.has("applying mutations") {
		t.Errorf("nothing to apply: %v", l.messages(0))
	}
}
