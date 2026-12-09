package model

import (
	"fmt"
	"strings"

	lexer "github.com/alecthomas/participle/v2/lexer"
	"github.com/samber/oops"
)

// AlterKind is the kind of one action of an ALTER TABLE.
type AlterKind int

// The kinds of action. AlterNative covers every action that SQLite performs as written and
// that dmut needs to know nothing about.
const (
	AlterNative AlterKind = iota
	AlterAddColumn
	AlterDropColumn
	AlterRenameColumn
	AlterAddConstraint
	AlterDropConstraint
	AlterSetDefault
	AlterDropDefault
	AlterSetType
)

// AlterAction is one action of an ALTER TABLE, read from the text.
type AlterAction struct {
	Kind AlterKind
	// Text is the action as written.
	Text string
	// Native is the action as SQLite takes it, when SQLite performs it. It is empty for an action
	// that dmut does by copying the table.
	Native string
	// Column is the unquoted name of the column the action is about, ColumnText how it is
	// written. For a rename, NewColumn and NewColumnText are the new name.
	Column, ColumnText       string
	NewColumn, NewColumnText string
	// Constraint is the unquoted name of the constraint of an ADD or DROP CONSTRAINT, and
	// ConstraintText how it is written. They are empty for a constraint with no name.
	Constraint, ConstraintText string
	// ConstraintKind is the kind of constraint that an ADD CONSTRAINT adds.
	ConstraintKind ConstraintKind
	// IfExists is set for ADD COLUMN IF NOT EXISTS and for DROP COLUMN or CONSTRAINT IF EXISTS.
	IfExists bool
	// Definition is the column or the constraint that is added, as written.
	Definition string
	// Type, Using and Default are the new type, the USING expression and the new default of an
	// ALTER COLUMN, as written.
	Type, Using, Default string

	column *ColumnDef
	// property is what an ALTER COLUMN sets, which tells actions that can share a column.
	property string
}

// AlterTable is an ALTER TABLE statement cut into its actions.
type AlterTable struct {
	// Text is the statement, TableText the table name as written, Schema and Table the unquoted
	// parts of it.
	Text, TableText, Schema, Table string
	Actions                        []*AlterAction
}

// unsupportedFirst are the first words of the actions of Postgres that SQLite has no equivalent for.
var unsupportedFirst = map[string]bool{
	"owner": true, "set": true, "reset": true, "enable": true, "disable": true, "force": true, "no": true,
	"cluster": true, "replica": true, "inherit": true, "of": true, "attach": true, "detach": true, "validate": true,
}

func unsupported(format string, args ...any) error {
	return oops.In("model").Code("unsupported_alter").Errorf("%s", fmt.Sprintf(format, args...))
}

// ParseAlterTable reads a statement of a text as an ALTER TABLE. It returns nil, with no error,
// for a statement that is not one. Actions that dmut and SQLite both lack, and actions that mean
// something that can't be kept, are errors that say so; an action that dmut does not know is left
// to SQLite.
func ParseAlterTable(part Part) (*AlterTable, error) {
	toks := make([]lexer.Token, len(part.Tokens))
	for i, t := range part.Tokens {
		t.Pos.Offset -= part.Start
		toks[i] = t
	}
	return parseAlter(part.Text, toks)
}

// parseAlter reads toks, the tokens of one statement, whose offsets are those of text.
func parseAlter(text string, toks []lexer.Token) (*AlterTable, error) {
	p := &tableParser{text: text, toks: toks}
	if !p.word(0, "alter") || !p.word(1, "table") {
		return nil, nil
	}
	if p.word(2, "if") && p.word(3, "exists") {
		return nil, unsupported("ALTER TABLE IF EXISTS is not supported: SQLite has no such form")
	}
	if p.word(2, "only") {
		return nil, unsupported("ALTER TABLE ONLY is not supported: SQLite has no table inheritance")
	}
	t := &AlterTable{Text: text}
	var start, end, i int
	var err error
	if t.Schema, t.Table, start, end, i, err = p.qualifiedName(2); err != nil {
		return nil, err
	}
	t.TableText = text[start:end]
	// The actions are cut on the commas outside parentheses.
	from, depth := i, 0
	for j := i; j <= len(toks); j++ {
		switch {
		case j < len(toks) && p.sym(j, "("):
			depth++
		case j < len(toks) && p.sym(j, ")"):
			depth--
		case j == len(toks) || depth == 0 && p.sym(j, ","):
			if from == j {
				return nil, oops.In("model").Errorf("ALTER TABLE has an empty action")
			}
			a, err := p.action(from, j)
			if err != nil {
				return nil, err
			}
			t.Actions = append(t.Actions, a)
			from = j + 1
		}
	}
	return t, t.checkOrder()
}

// slice is the text of tokens from to.
func (p *tableParser) slice(from, to int) string {
	return p.text[p.toks[from].Pos.Offset:tokEnd(p.toks[to-1])]
}

// nameAt reads the name at i: its unquoted and written forms.
func (p *tableParser) nameAt(i int, to int) (name, written string, err error) {
	if i >= to || !p.isName(i) || len(splitDotted(p.toks[i].Value)) > 1 {
		return "", "", p.errf(i, "expected a name")
	}
	return UnquoteName(p.toks[i].Value), p.toks[i].Value, nil
}

// action reads one action, in tokens from to.
func (p *tableParser) action(from, to int) (*AlterAction, error) {
	a := &AlterAction{Text: p.slice(from, to)}
	a.Native = a.Text
	first := strings.ToLower(p.toks[from].Value)
	switch {
	case first == "rename":
		return p.rename(a, from, to)
	case first == "add":
		return p.add(a, from+1, to)
	case first == "drop":
		return p.drop(a, from+1, to)
	case first == "alter":
		return p.alterColumn(a, from+1, to)
	case unsupportedFirst[first] && p.toks[from].Type == tokId:
		return nil, unsupported("ALTER TABLE %s is not supported: SQLite has no such action and dmut does not emulate it", a.Text)
	}
	return a, nil
}

func (p *tableParser) rename(a *AlterAction, from, to int) (*AlterAction, error) {
	i := from + 1
	switch {
	case p.word(i, "to"):
		return a, nil
	case p.word(i, "constraint"):
		return nil, unsupported("ALTER TABLE %s is not supported: SQLite can't rename a constraint", a.Text)
	case p.word(i, "column"):
		i++
	}
	var err error
	a.Kind = AlterRenameColumn
	if a.Column, a.ColumnText, err = p.nameAt(i, to); err != nil {
		return nil, err
	}
	if !p.word(i+1, "to") {
		return nil, p.errf(i+1, "expected TO")
	}
	if a.NewColumn, a.NewColumnText, err = p.nameAt(i+2, to); err != nil || i+3 != to {
		return nil, p.errf(i+2, "expected the new name of the column")
	}
	return a, nil
}

func (p *tableParser) add(a *AlterAction, i, to int) (*AlterAction, error) {
	if i >= to {
		return nil, p.errf(i, "ADD with nothing to add")
	}
	switch {
	case p.word(i, "constraint"):
		var err error
		if a.Constraint, a.ConstraintText, err = p.nameAt(i+1, to); err != nil {
			return nil, err
		}
		return p.addConstraint(a, i, i+2, to)
	case p.word(i, "check") || p.word(i, "unique") || p.word(i, "foreign") || p.word(i, "primary") || p.word(i, "exclude"):
		return p.addConstraint(a, i, i, to)
	}
	a.Kind = AlterAddColumn
	if p.word(i, "column") {
		i++
	}
	if p.word(i, "if") && p.word(i+1, "not") && p.word(i+2, "exists") {
		a.IfExists = true
		i += 3
	}
	col, err := p.column(i, to)
	if err != nil {
		return nil, err
	}
	a.column, a.Column, a.ColumnText = col, col.Name, p.text[col.NameStart:col.NameEnd]
	a.Definition = p.slice(i, to)
	if col.constraint(ConstraintPrimaryKey) != nil {
		return nil, unsupported("ALTER TABLE ... ADD COLUMN %s: a primary key can't be added to a table", a.ColumnText)
	}
	if col.needsCopy(p) {
		a.Native = ""
	} else {
		a.Native = "add column " + a.Definition
	}
	return a, nil
}

// needsCopy says whether SQLite can't add this column itself: a unique one, a stored generated
// one, or a default that is computed, which SQLite takes only when the table is empty.
func (c *ColumnDef) needsCopy(p *tableParser) bool {
	if c.constraint(ConstraintUnique) != nil {
		return true
	}
	if g := c.generated(); g != nil && g.Stored {
		return true
	}
	d := c.constraint(ConstraintDefault)
	if d == nil {
		return false
	}
	body := strings.TrimSpace(p.text[d.BodyStart+len("default") : d.End])
	lower := strings.ToLower(body)
	return strings.HasPrefix(body, "(") || strings.HasPrefix(lower, "current_")
}

// addConstraint reads ADD [CONSTRAINT name] kind ...: kind is at word, and the constraint as
// written starts at start.
func (p *tableParser) addConstraint(a *AlterAction, start, word, to int) (*AlterAction, error) {
	a.Kind = AlterAddConstraint
	a.Definition = p.slice(start, to)
	switch {
	case p.word(word, "check"):
		a.ConstraintKind = ConstraintCheck
		return a, nil
	case p.word(word, "unique"):
		a.ConstraintKind = ConstraintUnique
	case p.word(word, "foreign") && p.word(word+1, "key"):
		a.ConstraintKind = ConstraintForeignKey
		depth := 0
		for i := word; i < to; i++ {
			switch {
			case p.sym(i, "("):
				depth++
			case p.sym(i, ")"):
				depth--
			case depth == 0 && p.word(i, "match"):
				return nil, unsupported("ALTER TABLE %s: SQLite parses MATCH and does not enforce it", a.Text)
			case depth == 0 && p.word(i, "not") && p.word(i+1, "valid"):
				return nil, unsupported("ALTER TABLE %s: NOT VALID does not exist in SQLite, a foreign key is always checked", a.Text)
			}
		}
	case p.word(word, "primary"):
		return nil, unsupported("ALTER TABLE %s: a primary key can't be added to a table", a.Text)
	default:
		return nil, unsupported("ALTER TABLE %s: this constraint can't be added in SQLite", a.Text)
	}
	a.Native = ""
	return a, nil
}

func (p *tableParser) drop(a *AlterAction, i, to int) (*AlterAction, error) {
	constraint := p.word(i, "constraint")
	if p.word(i, "column") || constraint {
		i++
	}
	if p.word(i, "if") && p.word(i+1, "exists") {
		a.IfExists = true
		i += 2
	}
	name, written, err := p.nameAt(i, to)
	if err != nil {
		return nil, err
	}
	if i+1 < to {
		if p.word(i+1, "cascade") {
			return nil, unsupported("ALTER TABLE %s: CASCADE is not supported, drop what depends on it first", a.Text)
		}
		if !p.word(i+1, "restrict") || i+2 != to {
			return nil, p.errf(i+1, "unexpected words after the name")
		}
	}
	if constraint {
		a.Kind, a.Constraint, a.ConstraintText = AlterDropConstraint, name, written
		a.Native = "drop constraint " + written
		return a, nil
	}
	a.Kind, a.Column, a.ColumnText = AlterDropColumn, name, written
	a.Native = "drop column " + written
	return a, nil
}

func (p *tableParser) alterColumn(a *AlterAction, i, to int) (*AlterAction, error) {
	if p.word(i, "constraint") {
		return nil, unsupported("ALTER TABLE %s is not supported: SQLite has no deferrable constraints to alter", a.Text)
	}
	if p.word(i, "column") {
		i++
	}
	var err error
	if a.Column, a.ColumnText, err = p.nameAt(i, to); err != nil {
		return nil, err
	}
	i++
	switch {
	case p.word(i, "set") && p.word(i+1, "default"):
		a.Kind, a.property, a.Native = AlterSetDefault, "default", ""
		if i+2 >= to {
			return nil, p.errf(i+2, "SET DEFAULT with no expression")
		}
		a.Default = p.slice(i+2, to)
	case p.word(i, "drop") && p.word(i+1, "default") && i+2 == to:
		a.Kind, a.property, a.Native = AlterDropDefault, "default", ""
	case p.word(i, "set") && p.word(i+1, "not") && p.word(i+2, "null") && i+3 == to,
		p.word(i, "drop") && p.word(i+1, "not") && p.word(i+2, "null") && i+3 == to:
		a.property = "notnull"
	case p.word(i, "type"), p.word(i, "set") && p.word(i+1, "data") && p.word(i+2, "type"):
		a.Kind, a.property, a.Native = AlterSetType, "type", ""
		return p.alterType(a, i, to)
	default:
		return nil, unsupported("ALTER TABLE %s is not supported: SQLite has no such action and dmut does not emulate it", a.Text)
	}
	return a, nil
}

// alterType reads [SET DATA] TYPE type [USING expression]; i is at the word SET or TYPE.
func (p *tableParser) alterType(a *AlterAction, i, to int) (*AlterAction, error) {
	i++
	if p.word(i-1, "set") {
		i += 2
	}
	typeEnd, usingAt, depth := to, -1, 0
	for j := i; j < to && usingAt < 0; j++ {
		switch {
		case p.sym(j, "("):
			depth++
		case p.sym(j, ")"):
			depth--
		case depth == 0 && p.word(j, "collate"):
			return nil, unsupported("ALTER TABLE %s: COLLATE is not supported there, SQLite keeps the collation the column has", a.Text)
		case depth == 0 && p.word(j, "using"):
			typeEnd, usingAt = j, j
		}
	}
	if i >= typeEnd {
		return nil, p.errf(i, "TYPE with no type")
	}
	a.Type = p.slice(i, typeEnd)
	if usingAt >= 0 {
		if usingAt+1 >= to {
			return nil, p.errf(usingAt+1, "USING with no expression")
		}
		a.Using = p.slice(usingAt+1, to)
	}
	return a, nil
}

// checkOrder refuses lists whose actions Postgres would not run in written order. Two actions
// may share a column or constraint only if each sets a different property of it.
func (t *AlterTable) checkOrder() error {
	if len(t.Actions) < 2 {
		return nil
	}
	type use struct {
		action   int
		property string
	}
	seen := map[string]use{}
	for n, a := range t.Actions {
		var keys []string
		switch a.Kind {
		case AlterAddColumn, AlterDropColumn, AlterSetDefault, AlterDropDefault, AlterSetType:
			keys = []string{"column " + FoldName(a.Column)}
		case AlterRenameColumn:
			keys = []string{"column " + FoldName(a.Column), "column " + FoldName(a.NewColumn)}
		case AlterAddConstraint, AlterDropConstraint:
			if a.Constraint != "" {
				keys = []string{"constraint " + FoldName(a.Constraint)}
			}
		case AlterNative:
			if a.property == "notnull" {
				keys = []string{"column " + FoldName(a.Column)}
			}
		}
		for _, k := range keys {
			if before, ok := seen[k]; ok && (a.property == "" || before.property == "" || a.property == before.property) {
				return unsupported("actions %d and %d of the statement both concern %s: Postgres does not run them in the order they are written, so write them as separate statements", before.action+1, n+1, k)
			}
			seen[k] = use{n, a.property}
		}
	}
	return nil
}

// Down is the statement that undoes the actions, the way Postgres works it out for one action:
// the reverse of each, in reverse order. It is false when an action has none.
func (t *AlterTable) Down() (string, bool) {
	downs := make([]string, 0, len(t.Actions))
	for _, a := range t.Actions {
		var down string
		switch {
		case a.Kind == AlterAddColumn && !a.IfExists:
			down = "drop column " + a.ColumnText
		case a.Kind == AlterAddConstraint && a.Constraint != "":
			down = "drop constraint " + a.ConstraintText
		case a.Kind == AlterSetDefault:
			down = "alter column " + a.ColumnText + " drop default"
		case a.Kind == AlterRenameColumn:
			down = "rename column " + a.NewColumnText + " to " + a.ColumnText
		default:
			return "", false
		}
		downs = append([]string{down}, downs...)
	}
	return "alter table " + t.TableText + " " + strings.Join(downs, ", ") + ";", true
}

// alterDownParser is the rule of the grammar that works out the down of an ALTER TABLE of SQLite.
type alterDownParser struct{}

func (alterDownParser) Parse(st state) state {
	end := st.pos
	for end < len(st.tokens) && st.tokens[end].Type != tokSemicolon {
		end++
	}
	t, err := parseAlter(st.file, st.tokens[st.pos:end])
	if err != nil || t == nil {
		return st.noMatch()
	}
	down, ok := t.Down()
	if !ok {
		return st.noMatch()
	}
	st.pos = end
	st.addResult("", lexer.Token{Value: down, Pos: lexer.Position{Offset: -1}})
	return st
}
