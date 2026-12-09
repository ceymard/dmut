package model

import (
	"fmt"
	"sort"
	"strings"

	lexer "github.com/alecthomas/participle/v2/lexer"
	"github.com/samber/oops"
)

var (
	tokString   = SqlLexer.Symbols()["String"]
	tokOperator = SqlLexer.Symbols()["Operator"]
)

// ConstraintKind is what a column or table constraint of SQLite says.
type ConstraintKind int

// The kinds of constraint. A column's REFERENCES is a ConstraintForeignKey.
const (
	ConstraintPrimaryKey ConstraintKind = iota + 1
	ConstraintUnique
	ConstraintCheck
	ConstraintForeignKey
	ConstraintNotNull
	ConstraintNull
	ConstraintDefault
	ConstraintCollate
	ConstraintGenerated
)

func (k ConstraintKind) String() string {
	return [...]string{"", "primary key", "unique", "check", "foreign key", "not null", "null", "default", "collate", "generated"}[k]
}

// Constraint is one constraint of a column or of the table, with the bytes it covers.
type Constraint struct {
	Kind ConstraintKind
	// Name is the name given with CONSTRAINT, unquoted, or empty.
	Name string
	// Start and End are the byte offsets of the constraint, its CONSTRAINT name prefix included.
	// BodyStart is where the prefix ends.
	Start, BodyStart, End int
	// Columns are the columns a table constraint names; Stored is set for a stored generated column.
	Columns []string
	Stored  bool
}

// ColumnDef is one column definition of a CREATE TABLE.
type ColumnDef struct {
	// Name is the unquoted name; NameStart and NameEnd locate it as written.
	Name               string
	NameStart, NameEnd int
	// TypeStart and TypeEnd locate the declared type, and are both NameEnd when there is none.
	TypeStart, TypeEnd int
	// Type is the declared type with quotes dropped, in lower case, words separated by one space.
	Type        string
	Constraints []*Constraint
}

func (c *ColumnDef) generated() *Constraint { return c.constraint(ConstraintGenerated) }

func (c *ColumnDef) constraint(kind ConstraintKind) *Constraint {
	for _, k := range c.Constraints {
		if k.Kind == kind {
			return k
		}
	}
	return nil
}

// tableItem is a column or a table constraint, and the comma that follows it, if one does.
type tableItem struct {
	column               *ColumnDef
	cons                 *Constraint
	start, end           int
	commaStart, commaEnd int
}

// TableDef is the CREATE TABLE statement of a table as SQLite keeps it, read far enough to
// edit it: where each column, type and constraint starts and ends.
type TableDef struct {
	// Text is the statement as it was read.
	Text string
	// Schema and Name are the unquoted name, Schema being empty when none is written.
	Schema, Name string
	// NameStart and NameEnd locate the whole name as written.
	NameStart, NameEnd int
	// WithoutRowid and Strict are the table options.
	WithoutRowid, Strict bool
	items                []*tableItem
	closeParen           int
}

// Columns lists the column definitions in order.
func (d *TableDef) Columns() []*ColumnDef {
	var out []*ColumnDef
	for _, it := range d.items {
		if it.column != nil {
			out = append(out, it.column)
		}
	}
	return out
}

// Column finds a column by name, comparing as SQLite does.
func (d *TableDef) Column(name string) *ColumnDef {
	for _, c := range d.Columns() {
		if SameName(c.Name, name) {
			return c
		}
	}
	return nil
}

// PrimaryKey lists the columns of the primary key, whether it is written on a column or as a
// table constraint.
func (d *TableDef) PrimaryKey() []string {
	for _, it := range d.items {
		if it.column != nil {
			if it.column.constraint(ConstraintPrimaryKey) != nil {
				return []string{it.column.Name}
			}
		} else if it.cons.Kind == ConstraintPrimaryKey {
			return it.cons.Columns
		}
	}
	return nil
}

// SameName compares two unquoted names the way SQLite does: only the ASCII letters fold.
func SameName(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		if asciiLower(a[i]) != asciiLower(b[i]) {
			return false
		}
	}
	return true
}

func asciiLower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

// FoldName lowers the ASCII letters of a name, giving a key that two names that SQLite sees as
// the same share.
func FoldName(s string) string {
	b := []byte(s)
	for i := range b {
		b[i] = asciiLower(b[i])
	}
	return string(b)
}

// UnquoteName reads an identifier as written, quoted in any of the four ways SQLite takes, or
// not, as the name it stands for.
func UnquoteName(s string) string {
	if len(s) < 2 {
		return s
	}
	switch s[0] {
	case '"', '`', '\'':
		q := string(s[0])
		if s[len(s)-1] == s[0] {
			return strings.ReplaceAll(s[1:len(s)-1], q+q, q)
		}
	case '[':
		if s[len(s)-1] == ']' {
			return s[1 : len(s)-1]
		}
	}
	return s
}

// splitDotted cuts an identifier token on the dots that are outside quotes.
func splitDotted(s string) []string {
	var parts []string
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			parts = append(parts, s[start:i])
			start = i + 1
			continue
		}
		if c != '"' && c != '`' && c != '\'' && c != '[' {
			continue
		}
		closer := c
		if c == '[' {
			closer = ']'
		}
		for i++; i < len(s); i++ {
			if s[i] != closer {
				continue
			}
			// A doubled quote stays inside the name.
			if closer != ']' && i+1 < len(s) && s[i+1] == closer {
				i++
				continue
			}
			break
		}
	}
	return append(parts, s[start:])
}

func tokEnd(t lexer.Token) int { return t.Pos.Offset + len(t.Value) }

// tableParser reads the tokens of one statement.
type tableParser struct {
	text string
	toks []lexer.Token
}

func (p *tableParser) isName(i int) bool {
	return i < len(p.toks) && (p.toks[i].Type == tokId || p.toks[i].Type == tokString)
}

// word says whether token i is the unquoted word w. A quoted identifier starts with its quote
// and so never is a keyword.
func (p *tableParser) word(i int, w string) bool {
	return i < len(p.toks) && p.toks[i].Type == tokId && SameName(p.toks[i].Value, w)
}

func (p *tableParser) sym(i int, s string) bool {
	return i < len(p.toks) && (p.toks[i].Type == tokRest || p.toks[i].Type == tokOperator) && p.toks[i].Value == s
}

func (p *tableParser) errf(i int, format string, args ...any) error {
	near := "the end"
	if i < len(p.toks) {
		near = fmt.Sprintf("%q", p.toks[i].Value)
	}
	return oops.In("model").Code("unreadable_table").With("sql", p.text).
		Errorf("%s, near %s", fmt.Sprintf(format, args...), near)
}

// balanced returns the index after the parenthesis that closes the one at i.
func (p *tableParser) balanced(i int) (int, error) {
	if !p.sym(i, "(") {
		return 0, p.errf(i, "expected (")
	}
	depth := 0
	for j := i; j < len(p.toks); j++ {
		switch {
		case p.sym(j, "("):
			depth++
		case p.sym(j, ")"):
			depth--
			if depth == 0 {
				return j + 1, nil
			}
		}
	}
	return 0, p.errf(i, "unbalanced parenthesis")
}

// qualifiedName reads [schema.]name at i: a dotted identifier is one token, and a dot with
// spaces around it is a token of its own.
func (p *tableParser) qualifiedName(i int) (schema, name string, start, end, next int, err error) {
	if !p.isName(i) {
		return "", "", 0, 0, 0, p.errf(i, "expected a name")
	}
	start = p.toks[i].Pos.Offset
	parts := splitDotted(p.toks[i].Value)
	end = tokEnd(p.toks[i])
	i++
	for p.sym(i, ".") && p.isName(i+1) {
		parts = append(parts, splitDotted(p.toks[i+1].Value)...)
		end = tokEnd(p.toks[i+1])
		i += 2
	}
	if len(parts) > 2 {
		return "", "", 0, 0, 0, p.errf(i, "too many dots in a name")
	}
	name = UnquoteName(parts[len(parts)-1])
	if len(parts) == 2 {
		schema = UnquoteName(parts[0])
	}
	return schema, name, start, end, i, nil
}

// ParseTable reads the CREATE TABLE statement of a table as sqlite_schema keeps it. A text it
// can't read with certainty is an error, and so is a virtual table or a table made with AS.
func ParseTable(sql string) (*TableDef, error) {
	toks, err := sqliteTokens(sql)
	if err != nil {
		return nil, oops.In("model").Code("unreadable_table").With("sql", sql).Wrapf(err, "can't read the table")
	}
	p := &tableParser{text: sql, toks: toks}
	d := &TableDef{Text: sql}
	i := 0
	if !p.word(i, "create") {
		return nil, p.errf(i, "expected CREATE TABLE")
	}
	i++
	if p.word(i, "temp") || p.word(i, "temporary") {
		i++
	}
	if p.word(i, "virtual") {
		return nil, oops.In("model").Code("virtual_table").Errorf("a virtual table can't be altered by copying it")
	}
	if !p.word(i, "table") {
		return nil, p.errf(i, "expected CREATE TABLE")
	}
	i++
	if p.word(i, "if") && p.word(i+1, "not") && p.word(i+2, "exists") {
		i += 3
	}
	if d.Schema, d.Name, d.NameStart, d.NameEnd, i, err = p.qualifiedName(i); err != nil {
		return nil, err
	}
	if p.word(i, "as") {
		return nil, p.errf(i, "a table made with AS SELECT has no column definitions to edit")
	}
	open := i
	end, err := p.balanced(open)
	if err != nil {
		return nil, err
	}
	d.closeParen = toks[end-1].Pos.Offset
	if err := p.items(d, open+1, end-1); err != nil {
		return nil, err
	}
	return d, p.options(d, end)
}

// options reads what follows the closing parenthesis: WITHOUT ROWID and STRICT.
func (p *tableParser) options(d *TableDef, i int) error {
	for i < len(p.toks) {
		switch {
		case p.word(i, "without") && p.word(i+1, "rowid"):
			d.WithoutRowid = true
			i += 2
		case p.word(i, "strict"):
			d.Strict = true
			i++
		case p.sym(i, ","):
			i++
		default:
			return p.errf(i, "unknown table option")
		}
	}
	return nil
}

// tableConstraintStart says whether a word starts a table constraint. None of them can be the
// name of a column unless it is quoted.
func (p *tableParser) tableConstraintStart(i int) bool {
	for _, w := range []string{"constraint", "primary", "unique", "check", "foreign"} {
		if p.word(i, w) {
			return true
		}
	}
	return false
}

// items reads the columns and constraints between the parentheses, tokens from to, cut on the
// commas outside parentheses. A table constraint may follow another with no comma.
func (p *tableParser) items(d *TableDef, from, to int) error {
	start := from
	depth := 0
	for i := from; i <= to; i++ {
		switch {
		case i < to && p.sym(i, "("):
			depth++
		case i < to && p.sym(i, ")"):
			depth--
		case i == to || (depth == 0 && p.sym(i, ",")):
			if start == i {
				return p.errf(i, "an empty column definition")
			}
			if err := p.segment(d, start, i); err != nil {
				return err
			}
			if i < to {
				last := d.items[len(d.items)-1]
				last.commaStart, last.commaEnd = p.toks[i].Pos.Offset, tokEnd(p.toks[i])
			}
			start = i + 1
		}
	}
	return nil
}

func (p *tableParser) segment(d *TableDef, from, to int) error {
	if !p.tableConstraintStart(from) {
		col, err := p.column(from, to)
		if err != nil {
			return err
		}
		d.items = append(d.items, &tableItem{column: col, start: p.toks[from].Pos.Offset, end: tokEnd(p.toks[to-1]), commaStart: -1})
		return nil
	}
	for i := from; i < to; {
		con, next, err := p.tableConstraint(i, to)
		if err != nil {
			return err
		}
		d.items = append(d.items, &tableItem{cons: con, start: con.Start, end: con.End, commaStart: -1})
		i = next
	}
	return nil
}

// columnKeywords start a column constraint, so they end the declared type.
var columnKeywords = []string{"constraint", "primary", "not", "null", "unique", "check", "default", "collate", "references", "generated", "as"}

func (p *tableParser) columnKeyword(i int) bool {
	for _, w := range columnKeywords {
		if p.word(i, w) {
			return true
		}
	}
	return false
}

// column reads one column definition in tokens from to.
func (p *tableParser) column(from, to int) (*ColumnDef, error) {
	if !p.isName(from) || len(splitDotted(p.toks[from].Value)) > 1 {
		return nil, p.errf(from, "expected a column name")
	}
	nameTok := p.toks[from]
	c := &ColumnDef{Name: UnquoteName(nameTok.Value), NameStart: nameTok.Pos.Offset, NameEnd: tokEnd(nameTok)}
	c.TypeStart, c.TypeEnd = c.NameEnd, c.NameEnd
	i := from + 1
	var words []string
	for i < to && p.isName(i) && !p.columnKeyword(i) {
		if len(words) == 0 {
			c.TypeStart = p.toks[i].Pos.Offset
		}
		words = append(words, strings.ToLower(UnquoteName(p.toks[i].Value)))
		c.TypeEnd = tokEnd(p.toks[i])
		i++
	}
	if len(words) > 0 && i < to && p.sym(i, "(") {
		next, err := p.balanced(i)
		if err != nil {
			return nil, err
		}
		words = append(words, p.text[p.toks[i].Pos.Offset:tokEnd(p.toks[next-1])])
		c.TypeEnd = tokEnd(p.toks[next-1])
		i = next
	}
	c.Type = strings.Join(words, " ")
	for i < to {
		k, next, err := p.columnConstraint(i, to)
		if err != nil {
			return nil, err
		}
		c.Constraints = append(c.Constraints, k)
		i = next
	}
	return c, nil
}

// onConflict skips ON CONFLICT algorithm.
func (p *tableParser) onConflict(i int) int {
	if p.word(i, "on") && p.word(i+1, "conflict") && i+2 < len(p.toks) {
		return i + 3
	}
	return i
}

// columnConstraint reads one constraint of a column, at i, in tokens up to to.
func (p *tableParser) columnConstraint(i, to int) (*Constraint, int, error) {
	k := &Constraint{Start: p.toks[i].Pos.Offset}
	if p.word(i, "constraint") {
		if i+1 >= to || !p.isName(i+1) {
			return nil, 0, p.errf(i+1, "expected a constraint name")
		}
		k.Name = UnquoteName(p.toks[i+1].Value)
		i += 2
	}
	if i >= to {
		return nil, 0, p.errf(i, "a constraint name with no constraint")
	}
	k.BodyStart = p.toks[i].Pos.Offset
	var err error
	switch {
	case p.word(i, "primary") && p.word(i+1, "key"):
		k.Kind = ConstraintPrimaryKey
		i += 2
		if p.word(i, "asc") || p.word(i, "desc") {
			i++
		}
		i = p.onConflict(i)
		if p.word(i, "autoincrement") {
			i++
		}
	case p.word(i, "not") && p.word(i+1, "null"):
		k.Kind = ConstraintNotNull
		i = p.onConflict(i + 2)
	case p.word(i, "null"):
		k.Kind = ConstraintNull
		i = p.onConflict(i + 1)
	case p.word(i, "unique"):
		k.Kind = ConstraintUnique
		i = p.onConflict(i + 1)
	case p.word(i, "check"):
		k.Kind = ConstraintCheck
		i, err = p.balanced(i + 1)
	case p.word(i, "default"):
		k.Kind = ConstraintDefault
		i, err = p.defaultValue(i+1, to)
	case p.word(i, "collate") && p.isName(i+1):
		k.Kind = ConstraintCollate
		i += 2
	case p.word(i, "references"):
		k.Kind = ConstraintForeignKey
		i, err = p.references(i + 1)
	case p.word(i, "generated") && p.word(i+1, "always") && p.word(i+2, "as"):
		k.Kind = ConstraintGenerated
		i, err = p.generated(k, i+3)
	case p.word(i, "as"):
		k.Kind = ConstraintGenerated
		i, err = p.generated(k, i+1)
	default:
		return nil, 0, p.errf(i, "unknown column constraint")
	}
	if err != nil {
		return nil, 0, err
	}
	if i > to {
		return nil, 0, p.errf(i, "a constraint runs past its column")
	}
	k.End = tokEnd(p.toks[i-1])
	return k, i, nil
}

func (p *tableParser) generated(k *Constraint, i int) (int, error) {
	next, err := p.balanced(i)
	if err != nil {
		return 0, err
	}
	switch {
	case p.word(next, "stored"):
		k.Stored = true
		next++
	case p.word(next, "virtual"):
		next++
	}
	return next, nil
}

// defaultValue reads what follows DEFAULT: an expression in parentheses, a signed number, or
// one literal or word. A number is lexed in pieces, which are glued together as written.
func (p *tableParser) defaultValue(i, to int) (int, error) {
	switch {
	case p.sym(i, "("):
		return p.balanced(i)
	case p.sym(i, "+") || p.sym(i, "-"):
		i++
	}
	if i >= to {
		return 0, p.errf(i, "a default with no value")
	}
	first := p.toks[i]
	i++
	if first.Type == tokRest && (first.Value == "." || first.Value[0] >= '0' && first.Value[0] <= '9') {
		for i < to && p.toks[i].Pos.Offset == tokEnd(p.toks[i-1]) && p.glues(i) {
			i++
		}
	}
	return i, nil
}

// glues says whether token i can continue a number written without a gap.
func (p *tableParser) glues(i int) bool {
	t := p.toks[i]
	switch t.Type {
	case tokRest:
		return t.Value == "." || t.Value[0] >= '0' && t.Value[0] <= '9'
	case tokId:
		return true
	case tokOperator:
		prev := p.toks[i-1].Value
		return (t.Value == "+" || t.Value == "-") && (prev[len(prev)-1] == 'e' || prev[len(prev)-1] == 'E')
	}
	return false
}

// references reads the foreign key clause after REFERENCES: the parent table, its columns,
// the actions, MATCH and DEFERRABLE.
func (p *tableParser) references(i int) (int, error) {
	if !p.isName(i) {
		return 0, p.errf(i, "expected the parent table")
	}
	i++
	if p.sym(i, "(") {
		var err error
		if i, err = p.balanced(i); err != nil {
			return 0, err
		}
	}
	for {
		switch {
		case p.word(i, "on") && (p.word(i+1, "delete") || p.word(i+1, "update")):
			switch {
			case p.word(i+2, "set") || p.word(i+2, "no"):
				i += 4
			default:
				i += 3
			}
		case p.word(i, "match") && p.isName(i+1):
			i += 2
		case p.word(i, "not") && p.word(i+1, "deferrable"):
			i = p.initially(i + 2)
		case p.word(i, "deferrable"):
			i = p.initially(i + 1)
		default:
			return min(i, len(p.toks)), nil
		}
	}
}

func (p *tableParser) initially(i int) int {
	if p.word(i, "initially") && (p.word(i+1, "deferred") || p.word(i+1, "immediate")) {
		return i + 2
	}
	return i
}

// tableConstraint reads one constraint of the table, at i, in tokens up to to.
func (p *tableParser) tableConstraint(i, to int) (*Constraint, int, error) {
	k := &Constraint{Start: p.toks[i].Pos.Offset}
	if p.word(i, "constraint") {
		if !p.isName(i + 1) {
			return nil, 0, p.errf(i+1, "expected a constraint name")
		}
		k.Name = UnquoteName(p.toks[i+1].Value)
		i += 2
	}
	k.BodyStart = p.toks[min(i, len(p.toks)-1)].Pos.Offset
	var err error
	switch {
	case p.word(i, "primary") && p.word(i+1, "key"):
		k.Kind = ConstraintPrimaryKey
		i, err = p.columnList(k, i+2)
		i = p.onConflict(i)
	case p.word(i, "unique"):
		k.Kind = ConstraintUnique
		i, err = p.columnList(k, i+1)
		i = p.onConflict(i)
	case p.word(i, "check"):
		k.Kind = ConstraintCheck
		i, err = p.balanced(i + 1)
		i = p.onConflict(i)
	case p.word(i, "foreign") && p.word(i+1, "key"):
		k.Kind = ConstraintForeignKey
		if i, err = p.columnList(k, i+2); err == nil {
			if !p.word(i, "references") {
				return nil, 0, p.errf(i, "expected REFERENCES")
			}
			i, err = p.references(i + 1)
		}
	default:
		return nil, 0, p.errf(i, "unknown table constraint")
	}
	if err != nil {
		return nil, 0, err
	}
	if i > to {
		return nil, 0, p.errf(i, "a constraint runs past its item")
	}
	k.End = tokEnd(p.toks[i-1])
	return k, i, nil
}

// columnList reads the parenthesized columns of a key at i, and puts their names in k.
func (p *tableParser) columnList(k *Constraint, i int) (int, error) {
	end, err := p.balanced(i)
	if err != nil {
		return 0, err
	}
	expect := true
	for j := i + 1; j < end-1; j++ {
		switch {
		case p.sym(j, ","):
			expect = true
		case expect && p.isName(j):
			k.Columns = append(k.Columns, UnquoteName(p.toks[j].Value))
			expect = false
		default:
			expect = false
		}
	}
	return end, nil
}

// constraintRef is a constraint found by name, and the column it belongs to.
type constraintRef struct {
	cons   *Constraint
	column *ColumnDef
	item   int
}

// find lists the constraints called name.
func (d *TableDef) find(name string) []constraintRef {
	var out []constraintRef
	for idx, it := range d.items {
		if it.column != nil {
			for _, k := range it.column.Constraints {
				if k.Name != "" && SameName(k.Name, name) {
					out = append(out, constraintRef{k, it.column, idx})
				}
			}
		} else if it.cons.Name != "" && SameName(it.cons.Name, name) {
			out = append(out, constraintRef{it.cons, nil, idx})
		}
	}
	return out
}

// textEdit replaces the bytes start to end of a text.
type textEdit struct {
	start, end int
	text       string
}

// edit applies edits, which must not overlap, and reads the result again: an edit that leaves a
// text that can't be read is a mistake of ours, and an error.
func (d *TableDef) edit(edits ...textEdit) (*TableDef, error) {
	sort.SliceStable(edits, func(i, j int) bool { return edits[i].start > edits[j].start })
	text := d.Text
	for i, e := range edits {
		if i > 0 && e.end > edits[i-1].start {
			return nil, oops.In("model").Errorf("overlapping edits of the table definition")
		}
		text = text[:e.start] + e.text + text[e.end:]
	}
	return ParseTable(text)
}

// spaceBefore is where the white space that precedes the byte at offset starts.
func (d *TableDef) spaceBefore(offset int) int {
	for offset > 0 && strings.IndexByte(" \t\r\n", d.Text[offset-1]) >= 0 {
		offset--
	}
	return offset
}

// spaceAfter is where the white space that follows the byte before offset ends.
func (d *TableDef) spaceAfter(offset int) int {
	for offset < len(d.Text) && strings.IndexByte(" \t\r\n", d.Text[offset]) >= 0 {
		offset++
	}
	return offset
}

// removeConstraint is the edit that deletes a constraint of a column, and the white space in
// front of it, so that adding it and removing it again leaves the text as it was.
func (d *TableDef) removeConstraint(k *Constraint) textEdit {
	return textEdit{d.spaceBefore(k.Start), k.End, ""}
}

// removeItem is the edits that delete item idx with the comma that joins it to a neighbour, and
// the white space around, keeping any comment.
func (d *TableDef) removeItem(idx int) []textEdit {
	it := d.items[idx]
	switch {
	case it.commaStart >= 0 && idx+1 < len(d.items):
		if d.spaceAfter(it.end) == it.commaStart {
			return []textEdit{{it.start, d.spaceAfter(it.commaEnd), ""}}
		}
		return []textEdit{{it.start, it.end, ""}, {it.commaStart, d.spaceAfter(it.commaEnd), ""}}
	case idx+1 < len(d.items):
		// Constraints that follow each other with no comma.
		return []textEdit{{it.start, d.spaceAfter(it.end), ""}}
	case idx > 0 && d.items[idx-1].commaStart >= 0:
		prev := d.items[idx-1]
		return []textEdit{{prev.commaStart, it.end, ""}}
	}
	return []textEdit{{d.spaceBefore(it.start), it.end, ""}}
}

// lastColumnEnd is where a new column goes: after the last column and before the constraints.
func (d *TableDef) lastColumnEnd() int {
	end := -1
	for _, it := range d.items {
		if it.column != nil {
			end = it.end
		}
	}
	return end
}

// QualifyObject writes schema in front of the name of the index or trigger that text creates,
// so that it is made in that schema and finds its table there, as sqlite_schema keeps the
// statement without a schema.
func QualifyObject(text, schema string) (string, error) {
	toks, err := sqliteTokens(text)
	if err != nil {
		return "", oops.In("model").With("sql", text).Wrapf(err, "can't read the statement")
	}
	p := &tableParser{text: text, toks: toks}
	i := 0
	if !p.word(i, "create") {
		return "", p.errf(i, "expected CREATE")
	}
	i++
	for _, w := range []string{"temp", "temporary", "unique"} {
		if p.word(i, w) {
			i++
		}
	}
	if !p.word(i, "index") && !p.word(i, "trigger") {
		return "", p.errf(i, "expected CREATE INDEX or CREATE TRIGGER")
	}
	i++
	if p.word(i, "if") && p.word(i+1, "not") && p.word(i+2, "exists") {
		i += 3
	}
	if !p.isName(i) || p.sym(i+1, ".") || len(splitDotted(toks[i].Value)) > 1 {
		return "", p.errf(i, "expected an unqualified name")
	}
	at := toks[i].Pos.Offset
	return text[:at] + quoteName(schema) + "." + text[at:], nil
}

// TriggerTable reads the schema and the name of the table a CREATE TRIGGER is on, and where
// they are written. The schema is empty when the table is not qualified.
func TriggerTable(text string) (schema, table string, start, end int, err error) {
	toks, err := sqliteTokens(text)
	if err != nil {
		return "", "", 0, 0, oops.In("model").With("sql", text).Wrapf(err, "can't read the trigger")
	}
	p := &tableParser{text: text, toks: toks}
	for i := range toks {
		if p.word(i, "on") {
			schema, table, start, end, _, err = p.qualifiedName(i + 1)
			return
		}
	}
	return "", "", 0, 0, p.errf(len(toks), "a trigger with no ON")
}

// quoteName writes an identifier in double quotes.
func quoteName(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }

// TempTriggerSQL is the statement that makes a trigger of the temp schema again, from its text
// in sqlite_temp_schema: a TEMP trigger, and on the table of the main schema when the text does
// not name a schema.
func TempTriggerSQL(text string) (string, error) {
	schema, _, start, _, err := TriggerTable(text)
	if err != nil {
		return "", err
	}
	toks, err := sqliteTokens(text)
	if err != nil {
		return "", oops.In("model").With("sql", text).Wrapf(err, "can't read the trigger")
	}
	p := &tableParser{text: text, toks: toks}
	if !p.word(0, "create") || !p.word(1, "trigger") {
		return "", p.errf(1, "expected CREATE TRIGGER")
	}
	at := toks[1].Pos.Offset
	if schema == "" {
		text = text[:start] + "main." + text[start:]
	}
	return text[:at] + "temp " + text[at:], nil
}

// NeedsTable says whether what is to be done with the action depends on the table it is on.
func (a *AlterAction) NeedsTable() bool {
	return a.IfExists || a.Native == "" || a.Kind == AlterDropConstraint
}
