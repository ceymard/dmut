package model

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"testing"
)

// The digests of statements are stored in users' databases: a change in how a statement is
// lexed, hashed or inferred makes every recorded mutation look edited. The values below were
// recorded before dialects were introduced and must never change.

var digestCases = []struct {
	sql  string
	kind Kind
	down string
	// text is the TextHash of the inferred statement ; seed is the TextHash of sql as a seed.
	text, seed string
}{
	{"create table t (a int primary key, b text not null default 'x')", "reversible", "DROP table t;", "moyfE/dnjf8WgbKu+MTa3aSxXwBsptNbOy102vLOrt4=", "AnJeybwojCGHTvNGLMGaErx0Bgv/FK095zAkzpEQsEg="},
	{"CREATE TABLE IF NOT EXISTS s.t (\n  a int,\n  -- a comment\n  b text /* inline */\n)", "reversible", "DROP TABLE s.t;", "P+Ofp0NPm04J7df1EneKOwaIIsWDDsyBeidmMA/WDkk=", "5ctcJrs37XfyO6p1En5AShUegh9edIm+RomFGzZk+n4="},
	{"create unique index concurrently if not exists i on s.t (a, lower(b))", "reversible", "DROP index s.i;", "mIHP3t08cDnLpnUt9lDy3q3JtSlPIC4Bn3W8bJsfzl4=", "Ij+hq0AYXwfYgpz1KAOg9vZFMJ3LWW5vURlC8jHbecg="},
	{"create or replace function f(a int, out b text, variadic c int[]) returns int language plpgsql as $body$\nbegin\n  return 1; -- hi\nend\n$body$", "reversible", "DROP function f(a int, c int[]);", "WZRYI6JW4rcijxF08DwndSk6LQICI7uO/hLNWr8Wzkc=", "y3SPQ/ft+ziTeAgq+OaeHZprOiMVqd8+csoVRZOutUg="},
	{"create function f() returns int begin atomic select case when true then 1 else 2 end; end", "reversible", "DROP function f();", "OZCgXRY48yMtdRqlfjjes1LxmLi8y6D1MBm2Tes9fxY=", "B6bIpnQy1WS+3V3AL7v+8lX9wUvdcoLixIXVvBcUOps="},
	{"create view v as select 'it''s' as q, \"Col\" from t where x <> 1 and y != 2 and z::int >= 3", "reversible", "DROP view v;", "ZNcSzNkQmtai1An3yW0GMaO0xOMowHIEaDxEquSZSnA=", "1sx/i2DsUoU5Vo/jsV/d3TQYAFvIDX0XFzBmqVaxbA8="},
	{"create materialized view if not exists mv as select 1", "reversible", "DROP materialized view mv;", "XlOPG9kQpIMIgNEymXMKydwBMuZEIbK4CBeTZEDlJwM=", "1NoeAWZxAScMxhnPpdPgsm5Hpicl/jjN1ROJzlHO6yM="},
	{"create type color as enum ('r', 'g')", "reversible", "DROP type color;", "bYuH51jX2K4lD2CDVv2dlICBrv/143s2+wvfRxnt3QY=", "wKOBrQH3llnF/NZEKls81VIIGlk0t/EvUTUmJQE7DEQ="},
	{"create type addr as (street text, num int)", "reversible", "DROP type addr;", "G6CvT9F4NHGCpmRxbsIeek8w/DeqEuQp2qotn1hw/v0=", "+Q3f6DMvq0L5SkFHKL3rE7nyerMhJZ2rTOee2xXB9Jo="},
	{"create schema if not exists étoile", "reversible", "DROP schema étoile;", "hNBwyqBHgVxtR8NJBpJLIwCPlmnyTqHyWmVQWpuTzAo=", "43yEEyQQ3XFZSD6MAFnwvLoyqRBlxNn10cOrv0z+Cnw="},
	{"create table \"Ünï\".\"tàble\" (\"çol\" int)", "reversible", "DROP table \"Ünï\".\"tàble\";", "BtIOMkawcmHqN5Fq4+aRD0VSZTPP8uZm24Ln8jhPYvU=", "z49uqAeuN4bNkt/e095dj2XLWG0wV+OApvrW0NpTZwU="},
	{"alter table t add column c int default 3", "reversible", "alter table t drop column c;", "pStTO5QqR/NOcRQCcY6+dCFUIF5sB9ltU5JvW9sieQY=", "NfahQVnzKkCnSZsAhQNdpmrwU96LDJZyl18ZYry9fWk="},
	{"alter table t add d int", "reversible", "alter table t drop column d;", "uysqOjpgBqdlVv24ZIWTSc9LDMgSeXnwTzLjjSgF+1E=", "ckvNaIn8KRDolPSddl8XqrIFWJkx0VQ5VXiB8BPMHQc="},
	{"alter table t add constraint ck check (a > 0)", "reversible", "alter table t drop constraint ck;", "pTE5xNFSNpuMBpMNn9u8niKb/pQx0Aqz5Jq7HIcFEa4=", "C4Z5WcudQlR3N1xyI90Y6CEB2gYlO705DbjmfK6fTu8="},
	{"alter table t alter column a set default 1", "reversible", "alter table t alter column a drop default;", "qhaVgAbQFouuJ2qmM6/WblNIz0tIUjNxZ9TnhYqfhuw=", "CyvFv0+DCBLrMhd4DUWDRSxGu+DYmEhG63XcVZ9d3a4="},
	{"alter table t enable row level security", "reversible", "alter table t disable row level security;", "P6W/W5KOU1KAYzo5TVuJFSeVNjy9YP114bADBsrrWS4=", "A6OGLIvc3gNGQ41/+NTQ/Id2TKp3tn70Jgx3fOIJ7bo="},
	{"alter table t rename column a to b", "reversible", "alter table t rename column b to a;", "vMowZM8yY0Dx8AHQ3sByR3zeNM5O8MJ2BQuLTAFCr3o=", "QdPAhw1TsSbw75PcbfGq1CGGTIKI2ugdlH4GzXRmmts="},
	{"alter table t rename constraint c1 to c2", "reversible", "alter table t rename constraint c2 to c1;", "wy9ZcmbNzCUp0mGLB0y/V5iUoPIolveUGfZarYelBos=", "pwRewB4u4ukqjGGOrDeyl2rU2X4RB1KB5wUMJlAiLNI="},
	{"alter table t attach partition p for values from (1) to (2)", "reversible", "alter table t detach partition p;", "0Nv920FYFjlbT0cASvOQA9eoEAQU94sK441WNkPHwo4=", "e+snUG0Eg3F0zSUr3ci9gU0PRtijkZyBWt60h6qIHGc="},
	{"alter type color add value if not exists 'b'", "seed", "", "311YWDOPjLVLBSxWL4OgUgMQJi/ejIV8UdYHNoApnLM=", "311YWDOPjLVLBSxWL4OgUgMQJi/ejIV8UdYHNoApnLM="},
	{"alter default privileges in schema s grant select on tables to r", "reversible", "alter default privileges in schema s revoke select on tables from r", "h9R06bGaQ4rPUpQmMlbxzwn4ST1SQK4n09ShqC8FZeQ=", "KYragGPOhfWY3BHF+mbwquneRtYCVnCiL+hl6fQuoF8="},
	{"grant select, insert on table t to a, b", "reversible", "revoke select, insert on table t  from a, b;", "w9IYwCr5d1eJSpmZJP5MzqIZx7OyQmN4lyHmgJJo2QM=", "Vlw3sUSySftZEf0gq0NnrHJlP/WDvESdIvnFkAyPocg="},
	{"grant all on all tables in schema s to r", "reversible", "revoke all on all tables in schema s  from r;", "MsoFpeHq6cuvl/R0IeGeawyzR3eXAs5AmGw5tKC3a7w=", "0GPrjE0R7CTlj18OXazviTzKI/+oN07lqC4BmZrX2uk="},
	{"grant execute on function f(int, text) to r", "reversible", "revoke execute on function f(int, text) from r;", "z0beoJZCUYLxlKgsmz23JJ/dRkFuaAv0sqUOMAtDFxA=", "C5bhi0c/s5wTBCtmljngugAX7t03W4Z2rux/oescHRw="},
	{"comment on table t is 'hello'", "doc", "", "LK36OIwKkJLhFtEvpX4slZ/mlKe6IVFhCJ0kS0ROVpc=", "bN3HCpLuTr9jHTOh3Lj5Wr1RV+LltTfD/ANMlIDDHmA="},
	{"create trigger tr before insert or update of a, b on t for each row execute function f()", "reversible", "DROP trigger tr on t;", "looNHcp4yI+4qIjek3ogghuHbtTahk8bNgSZ+rGqK2A=", "eRbC7TmlQk0lziNq4w2dQ1afyxlKBG4QYhiUcuER7xE="},
	{"create policy p on t using (a > 0)", "reversible", "DROP policy p on t;", "eDlpuAUO3y/oH097zMrJmmLlwP6kLwqU7HyLfKML9+4=", "RI3VM8ChCNNRTFsqPjb45/n4KsnL4TqE3smoNvpQ8ls="},
	{"create role r", "reversible", "DROP role r;", "hr4pfzUd+9sCBBGts0jFFz8TKGgrWHFSYS/OanK9dWc=", "mQbs0xPLsSgxIuVIySUe1JkdgFUM/bnl4ZKSDMG1D28="},
	{"create extension if not exists pgcrypto", "reversible", "DROP extension pgcrypto;", "GwEm2hflz1S0x4dxpfsc2b67dgwlvLh0OUPKHEl8rRE=", "XNOoUfArUKrFynfB3AN/3y45x+n7xATNnOt1y+PJBWM="},
	{"create sequence s.seq", "reversible", "DROP sequence s.seq;", "J4hU8w5UmS3uFHtt3gbdHHIhYs/kV4IGkZ2dmb3zt8w=", "sfXIixvLFrjO1CcrYnEi/rPVajQwBL9+Eoi6cmuM4pg="},
	{"create operator === (leftarg = int, rightarg = int, function = f)", "reversible", "DROP operator ===(int, int);", "zUs6mDl3scihc4Ik4cs/Xw0eCnsWUapZ/Q+iJNcMdNA=", "nPQAG1S7QItL4lNl5s+AlkHaRDzkrHPIRRk49jEf1sw="},
	{"create domain d as int check (value > 0)", "reversible", "DROP domain d;", "NbmyABVNDI7Faf0ws+RJREc9rJQdI5Gtp4upVESp5rw=", "2ttUzS5W2jAH5mtWJuHfOPS7QZa54l8Vf4gCtnA7Xwk="},
	{"create temp table tt (a int)", "reversible", "DROP table tt;", "qEmwvqZeTPB52RqGHu3RQgfUotNnTP2yNmA993r8PDU=", "5lOlncHh9shw8x2g4854CBlJoIweRhmXEXKCTCgD5SM="},
	{"create index on t (a)", "", "", "", "FifFz9KrDc81tXV8Oedb5eKv+UdZfShetQqyedlQmDY="},
	{"--? doc of t\ncreate table t (\n  --? doc of a\n  a int,\n  --? doc of c\n  constraint c check (a > 0)\n)", "reversible", "DROP table t;", "VkHxp96Y0wRd2dzU4JgRktZsB0kyRLHCSGMsgdZSXQ8=", "xHes2V3En0hKpFpoSPSq8ShTOnoCwrhUaGQFETp9aRI="},
	{"/*?\n   multi\n     line\n*/\ncreate view v as select 1", "reversible", "DROP view v;", "ZAmo7b0jjFZnaFYjgP//DzKR8bU7CO82Pwp2yonbbj0=", "PjRu4CIuC0mZXRRD7yKdsWXOzjrPwpMdVYsCijBEe8w="},
	{"insert into t values (1, $$a;b$$), (2, $x$c$x$)", "", "", "", "mem5Au+xSb0WNyr53aoYK5saXwSmjfkMCIk3cex0JUw="},
	{"select 1 -- trailing", "", "", "", "QMVP6vT/Tafo53L0g9Y0iv65kGJZcXNtTxER5lb0Jwo="},
	{"do $$ begin perform 1; end $$", "", "", "", "fFYGdpY61GrMdrLJv/fFE+WaeKVoIt8te6X1U/UHfHw="},
	{"update t set a = 1 where b ~ '^x' and c @> '{1}' and d || e = 'x'", "", "", "", "hMicSFAXmgYpZyDH/5TfK/hzfAOy0lfbGrz+7nAxuVY="},
	{"create function g(a numeric(10, 2) default 1.5) returns void language sql as 'select 1'", "", "", "", "Xlw6NYD1WvP2qS7haBnAMuFVxSNa9+g/FwUAh+ZIxYw="},
	{"drop table if exists t cascade", "", "", "", "JI0mr/s5T6DQWyoENv2IaPZrA+iJo3qDo7dbz5yHtJw="},
}

func TestDigestsOfStatementsNeverChange(t *testing.T) {
	for _, c := range digestCases {
		seed, err := TextHash(KindSeed, c.sql, "")
		if err != nil || seed != c.seed {
			t.Errorf("%q: seed hash %q (%v), want %q", c.sql, seed, err, c.seed)
		}
		st, err := Infer(c.sql)
		if c.kind == "" {
			if err == nil {
				t.Errorf("%q: should have no inferred down, got %+v", c.sql, st)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", c.sql, err)
			continue
		}
		if st.Kind != c.kind || st.Down != c.down {
			t.Errorf("%q: got %s %q, want %s %q", c.sql, st.Kind, st.Down, c.kind, c.down)
		}
		if got, _ := TextHash(st.Kind, st.Up, st.Down); got != c.text {
			t.Errorf("%q: text hash %q, want %q", c.sql, got, c.text)
		}
	}
}

// exampleDigests are the statements of examples/<dir>, as a count and a hash of what identifies each.
var exampleDigests = []struct {
	dir        string
	statements int
	sum        string
}{
	{"hotel", 63, "cpRFPxFXP3xDBHI7WlaoksSnPlBZs8XzriFJOqjAaLc="},
	{"revisions", 14, "JJlwdCfHY9NS73t79agDy8kCdeKMdToCoTvC8xIbT5E="},
	{"revisions-tutorial", 29, "NYmA087dateDEH65FpZ4FTwvDiUahWZjke6trcUAA1Y="},
}

func TestDigestsOfTheExamplesNeverChange(t *testing.T) {
	for _, ex := range exampleDigests {
		p, err := LoadPaths("../../examples/" + ex.dir)
		if err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		n := 0
		for _, ns := range p.Namespaces {
			for num := ns.Min; num <= ns.Max; num++ {
				rev := ns.Revisions[num]
				for _, ms := range [][]*Mutation{rev.Mutations, rev.Override} {
					for _, m := range ms {
						for i, st := range m.Statements {
							fmt.Fprintf(h, "%s|%d|%s|%d|%s|%q|%q|%s|%s\n", ns.Name, num, m.Name, i, st.Kind, st.Up, st.Down, st.TextHash, st.DataHash)
							n++
						}
					}
				}
			}
		}
		if got := base64.StdEncoding.EncodeToString(h.Sum(nil)); n != ex.statements || got != ex.sum {
			t.Errorf("examples/%s: %d statements, hash %s ; want %d, %s", ex.dir, n, got, ex.statements, ex.sum)
		}
	}
}
