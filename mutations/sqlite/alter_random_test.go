package sqlite

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"
)

var (
	randomNames   = []string{"alpha", "Beta", `"gam ma"`, "[delta]", "`eps`", `"select"`, `"order"`, "zeta", `"Ünï"`, `"a""b"`, "kappa", "Omega"}
	looseTypes    = []string{"", "int", "integer", "unsigned big int", "varchar(10)", "decimal(10, 2)", "text", "blob", "real", "numeric", "double precision", "character varying(20)"}
	strictTypes   = []string{"int", "integer", "real", "text", "blob", "any"}
	sameAffinity  = map[string]string{"int": "bigint", "integer": "smallint", "text": "varchar(20)", "varchar(10)": "clob", "real": "double", "blob": "", "": "blob", "numeric": "decimal(5, 1)", "decimal(10, 2)": "numeric"}
	strictRetypes = map[string]string{"int": "integer", "integer": "int", "real": "real", "text": "text", "blob": "blob", "any": "any"}
	randomDefault = []string{"0", "'x'", "(1 + 2)", "(abs(-3))", "-1", "1.5", "NULL", "(lower('Q'))", "X'ff'", "current_timestamp"}
)

// randomTable is a generated table: its text, and what the generator needs to alter it.
type randomTable struct {
	sql     string
	strict  bool
	rowid   bool
	columns []randomColumn
	setup   []string
}

type randomColumn struct {
	name      string
	typ       string
	plain     bool // an ordinary column: not generated, not the rowid alias, with no default
	alias     bool
	generated bool
	hasType   bool
}

// spelling writes a name in another way that means the same.
func spelling(r *rand.Rand, name string) string {
	if !strings.ContainsAny(name, `"[`+"`") && r.Intn(2) == 0 {
		return strings.ToUpper(name)
	}
	return name
}

func glue(r *rand.Rand) string {
	return []string{", ", ",\n  ", ", -- note, here\n  ", " /* a, ) b */ , ", " ,"}[r.Intn(5)]
}

func newRandomTable(r *rand.Rand) randomTable {
	rt := randomTable{strict: r.Intn(5) == 0, rowid: true}
	if r.Intn(8) == 0 {
		rt.rowid = false
	}
	count := 2 + r.Intn(5)
	order := r.Perm(len(randomNames))
	var parts []string
	var uniques []string
	for i := 0; i < count; i++ {
		c := randomColumn{name: randomNames[order[i]]}
		var b strings.Builder
		b.WriteString(c.name)
		pool := looseTypes
		if rt.strict {
			pool = strictTypes
		}
		switch {
		case i == 0 && (r.Intn(3) == 0 || !rt.rowid):
			c.typ = "integer"
			c.alias, c.hasType = rt.rowid, true
			b.WriteString(" integer")
			if rt.rowid && !rt.strict && r.Intn(3) == 0 {
				b.WriteString(" primary key autoincrement")
			} else {
				b.WriteString(" primary key")
			}
		case i > 1 && r.Intn(6) == 0:
			c.generated = true
			prev := rt.columns[r.Intn(i)]
			if prev.generated {
				prev = rt.columns[0]
			}
			c.typ = pool[r.Intn(len(pool))]
			if rt.strict && c.typ == "" {
				c.typ = "any"
			}
			if c.typ != "" {
				b.WriteString(" " + c.typ)
				c.hasType = true
			}
			kind := []string{"stored", "virtual", ""}[r.Intn(3)]
			fmt.Fprintf(&b, " generated always as (coalesce(%s, 0) + %d) %s", prev.name, r.Intn(5), kind)
		default:
			c.typ = pool[r.Intn(len(pool))]
			if c.typ != "" {
				b.WriteString(" " + c.typ)
				c.hasType = true
			}
			c.plain = true
			var extras []string
			if r.Intn(4) == 0 {
				extras = append(extras, "not null default "+randomDefault[r.Intn(4)])
				c.plain = false
			} else if r.Intn(4) == 0 {
				extras = append(extras, "default "+randomDefault[r.Intn(len(randomDefault))])
				c.plain = false
			}
			if r.Intn(5) == 0 {
				extras = append(extras, "collate nocase")
			}
			if r.Intn(5) == 0 {
				extras = append(extras, fmt.Sprintf("constraint cc%d check (typeof(%s) is not null)", i, c.name))
			}
			if r.Intn(8) == 0 {
				extras = append(extras, "unique")
			}
			if r.Intn(8) == 0 {
				extras = append(extras, "references p (id) on delete set null")
			}
			r.Shuffle(len(extras), func(a, b int) {
				// a default must stay before NOT NULL only for readability, SQLite takes any order
				extras[a], extras[b] = extras[b], extras[a]
			})
			for _, e := range extras {
				b.WriteString(" " + e)
			}
		}
		rt.columns = append(rt.columns, c)
		parts = append(parts, b.String())
	}
	var tail []string
	if r.Intn(3) == 0 {
		var ok []string
		for _, c := range rt.columns {
			if !c.generated {
				ok = append(ok, c.name)
			}
		}
		uniques = append(uniques, fmt.Sprintf("constraint u1 unique (%s)", ok[r.Intn(len(ok))]))
		tail = append(tail, uniques...)
	}
	if r.Intn(4) == 0 {
		tail = append(tail, "check (1 = 1)")
	}
	if r.Intn(5) == 0 {
		for _, c := range rt.columns {
			if c.plain {
				tail = append(tail, fmt.Sprintf("foreign key (%s) references p (id) on delete cascade", c.name))
				break
			}
		}
	}
	text := "create table t (" + parts[0]
	for _, p := range parts[1:] {
		text += glue(r) + p
	}
	for i, p := range tail {
		sep := glue(r)
		if i > 0 && r.Intn(3) == 0 {
			sep = " " // the constraints of a table may follow each other with no comma
		}
		text += sep + p
	}
	text += ")"
	var opts []string
	if rt.strict {
		opts = append(opts, "strict")
	}
	if !rt.rowid {
		opts = append(opts, "without rowid")
	}
	if len(opts) > 0 {
		text += " " + strings.Join(opts, ", ")
	}
	rt.sql = text
	rt.setup = []string{"create table p (id integer primary key)", "insert into p values (1), (2)", text}
	for _, c := range rt.columns {
		if !c.generated && r.Intn(3) == 0 {
			rt.setup = append(rt.setup, fmt.Sprintf("create index ix_%d on t (%s)", len(rt.setup), c.name))
			break
		}
	}
	if r.Intn(3) == 0 {
		for _, c := range rt.columns {
			if !c.generated {
				rt.setup = append(rt.setup, fmt.Sprintf("create index ix_p on t (coalesce(%s, 0)) where %s is not null", c.name, c.name))
				break
			}
		}
	}
	if r.Intn(3) == 0 {
		rt.setup = append(rt.setup, "create trigger tg after insert on t begin select 1; end")
	}
	return rt
}

func randomValue(r *rand.Rand, c randomColumn) any {
	switch r.Intn(12) {
	case 0:
		return nil
	case 1:
		return int64(r.Intn(5))
	case 2:
		return int64(math.MaxInt64 - int64(r.Intn(3)))
	case 3:
		return math.Inf(1 - 2*r.Intn(2))
	case 4:
		return r.NormFloat64()
	case 5:
		return "tx\x00t" + strconv.Itoa(r.Intn(4))
	case 6:
		return string([]byte{0xff, 0xfe, byte('a' + r.Intn(3))})
	case 7:
		return []byte{0, byte(r.Intn(3)), 0xff}
	case 8:
		return "ABC"
	case 9:
		return "12"
	}
	return int64(r.Intn(1000))
}

func (rt randomTable) fill(r *rand.Rand, l *lab) int {
	var names, marks []string
	var cols []randomColumn
	for _, c := range rt.columns {
		if !c.generated {
			names = append(names, c.name)
			marks = append(marks, "?")
			cols = append(cols, c)
		}
	}
	stored := 0
	for i, n := 0, r.Intn(40); i < n; i++ {
		args := make([]any, len(cols))
		for j, c := range cols {
			args[j] = randomValue(r, c)
			if c.alias {
				args[j] = int64(i + 1)
			}
			if rt.strict && args[j] != nil {
				args[j] = strictFit(c.typ, args[j], i)
			}
		}
		res, err := l.db.conn.ExecContext(l.ctx, "insert or ignore into t ("+strings.Join(names, ", ")+") values ("+strings.Join(marks, ", ")+")", args...)
		if err == nil {
			if n, _ := res.RowsAffected(); n > 0 {
				stored++
			}
		}
	}
	return stored
}

// strictFit gives a value that a strict column of the type accepts.
func strictFit(typ string, v any, i int) any {
	switch typ {
	case "int", "integer":
		if x, ok := v.(int64); ok {
			return x
		}
		return int64(i)
	case "real":
		if x, ok := v.(float64); ok {
			return x
		}
		return float64(i) + 0.5
	case "text":
		if x, ok := v.(string); ok {
			return x
		}
		return "s" + strconv.Itoa(i)
	case "blob":
		if x, ok := v.([]byte); ok {
			return x
		}
		return []byte{byte(i)}
	}
	return v
}

type randomAlter struct {
	up, down string
}

// randomAlters writes between one and three actions on different columns, and what undoes them.
func (rt randomTable) randomAlters(r *rand.Rand) (string, []string) {
	used := map[string]bool{}
	var ups, downs []string
	n := 1 + r.Intn(3)
	for len(ups) < n {
		c := rt.columns[r.Intn(len(rt.columns))]
		name := spelling(r, c.name)
		kind := r.Intn(7)
		switch {
		case kind == 0 || kind == 1:
			col := "n" + strconv.Itoa(len(ups)) + strconv.Itoa(r.Intn(100))
			typ := strictTypes[r.Intn(len(strictTypes))]
			def := []string{"(1 + 1)", "(abs(-4))", "7", "'k'", "(lower('Z'))"}[r.Intn(5)]
			if rt.strict && typ != "any" {
				def = map[string]string{"int": "7", "integer": "7", "real": "(1.5)", "text": "'k'", "blob": "(x'00')"}[typ]
			}
			ups = append(ups, fmt.Sprintf("add column if not exists %s %s default %s", col, typ, def))
			downs = append(downs, "drop column "+col)
		case used[c.name] || c.generated:
			continue
		case kind == 2 && c.plain:
			used[c.name] = true
			ups = append(ups, fmt.Sprintf("alter column %s set default %s", name, []string{"5", "'q'", "(2 * 3)", "-1.5"}[r.Intn(4)]))
			downs = append(downs, fmt.Sprintf("alter column %s drop default", name))
		case kind == 3 && !c.generated:
			used[c.name] = true
			k := "kk" + strconv.Itoa(len(ups))
			ups = append(ups, fmt.Sprintf("add constraint %s unique (%s)", k, name))
			downs = append(downs, "drop constraint "+k)
		case kind == 4:
			used[c.name] = true
			k := "ck" + strconv.Itoa(len(ups))
			ups = append(ups, fmt.Sprintf("add constraint %s check (typeof(%s) is not null)", k, name))
			downs = append(downs, "drop constraint "+k)
		case kind == 5 && c.plain && !c.alias:
			used[c.name] = true
			k := "fk" + strconv.Itoa(len(ups))
			ups = append(ups, fmt.Sprintf("add constraint %s foreign key (%s) references p (id) on delete cascade", k, name))
			downs = append(downs, "drop constraint "+k)
		case kind == 6 && c.hasType && !c.alias && !c.generated:
			target, ok := sameAffinity[c.typ]
			if rt.strict {
				target, ok = strictRetypes[c.typ]
			}
			if !ok || target == "" || target == c.typ {
				continue
			}
			used[c.name] = true
			using := ""
			if r.Intn(2) == 0 {
				using = " using " + name
			}
			ups = append(ups, fmt.Sprintf("alter column %s set data type %s%s", name, target, using))
			downs = append(downs, fmt.Sprintf("alter column %s type %s", name, c.typ))
		}
	}
	for i, j := 0, len(downs)-1; i < j; i, j = i+1, j-1 {
		downs[i], downs[j] = downs[j], downs[i]
	}
	return "alter table t " + strings.Join(ups, ", "), downs
}

func (rt randomTable) projection(t *testing.T, l *lab) []string {
	var cols []string
	for _, c := range rt.columns {
		cols = append(cols, c.name)
	}
	text := "select " + strings.Join(cols, ", ") + " from main.t"
	if rt.rowid {
		text = "select rowid, " + strings.Join(cols, ", ") + " from main.t order by rowid"
	}
	return lines(t, l.db.conn, text)
}

func TestRandomEmulatedAlters(t *testing.T) {
	cases := 200
	if v := os.Getenv("DMUT_RANDOM_CASES"); v != "" {
		cases, _ = strconv.Atoi(v)
	}
	r := rand.New(rand.NewSource(20260101))
	var failed, applied, rowsSeen int
	for i := 0; i < cases; i++ {
		rt := newRandomTable(r)
		l := newLab(t, rt.setup...)
		rows := rt.fill(r, l)
		rowsSeen += rows
		alter, downs := rt.randomAlters(r)
		describe := fmt.Sprintf("case %d\n%s\n%s\n(%d rows)\nup: %s\ndown: %v", i, strings.Join(rt.setup, ";\n"), "", rows, alter, downs)

		before := everything(t, l.db.conn)
		columns := rt.projection(t, l)
		own := "select type, name, sql from main.sqlite_schema where tbl_name = 't' and type != 'table' and sql is not null order by name"
		ownBefore := lines(t, l.db.conn, own)
		pragmaBefore := pragmas(t, l.db.conn, "t")
		other := catalog(t, l.db.conn, "t")
		if err := l.run(alter); err != nil {
			msg := err.Error()
			if !strings.Contains(msg, "constraint failed") && !strings.Contains(msg, "do not fit") && !strings.Contains(msg, "datatype mismatch") {
				t.Fatalf("%s\nunexpected error: %+v", describe, err)
			}
			failed++
			sameLines(t, describe+"\nafter a failure the database", before, everything(t, l.db.conn))
			l.close()
			continue
		}
		applied++
		sameLines(t, describe+"\nthe rows", columns, rt.projection(t, l))
		sameLines(t, describe+"\nthe indexes and triggers of t", ownBefore, lines(t, l.db.conn, own))
		sameLines(t, describe+"\nthe other objects", other, catalog(t, l.db.conn, "t"))
		if got := l.q("pragma main.integrity_check"); got != "ok" {
			t.Fatalf("%s\nintegrity: %s", describe, got)
		}
		for _, d := range downs {
			if err := l.run("alter table t " + d); err != nil {
				t.Fatalf("%s\ndown %s: %+v", describe, d, err)
			}
		}
		sameLines(t, describe+"\nthe table after up and down", pragmaBefore, pragmas(t, l.db.conn, "t"))
		sameLines(t, describe+"\nthe indexes and triggers of t after up and down", ownBefore, lines(t, l.db.conn, own))
		sameLines(t, describe+"\nthe rows after up and down", columns, rt.projection(t, l))
		sameLines(t, describe+"\nthe other objects after up and down", other, catalog(t, l.db.conn, "t"))
		if t.Failed() {
			t.FailNow()
		}
		l.close()
	}
	t.Logf("random cases: %d, applied: %d, refused by the rows: %d, rows seen: %d", cases, applied, failed, rowsSeen)
}
