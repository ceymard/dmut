package model

import (
	"strings"

	"github.com/samber/oops"
)

// Route is how an action of an ALTER TABLE is carried out.
type Route int

// The routes: SQLite does the action, dmut does it by editing the table and copying it, or
// there is nothing to do.
const (
	RouteNative Route = iota
	RouteCopy
	RouteSkip
)

// CopyColumn is a column of the edited table whose values come from the old rows.
type CopyColumn struct {
	// Name is the unquoted name of the column in the old table and the new one.
	Name string
	// Using is the expression that computes the new value from the old row, or empty to take
	// the old value as it is.
	Using string
}

// TableEditor edits the CREATE TABLE statement of a table with the actions that dmut does by
// copying the table. It works on text only, and keeps what the copy needs to know.
type TableEditor struct {
	old, def *TableDef
	added    map[string]bool
	using    map[string]string
	typed    map[string]bool
	touched  map[string]bool
	changed  bool
	// AddedForeignKeys, AddedUniques and DroppedUniques count the keys the actions changed.
	AddedForeignKeys, AddedUniques, DroppedUniques int
}

// NewTableEditor starts the edit of the table whose CREATE TABLE statement is sql.
func NewTableEditor(sql string) (*TableEditor, error) {
	def, err := ParseTable(sql)
	if err != nil {
		return nil, err
	}
	return &TableEditor{old: def, def: def, added: map[string]bool{}, using: map[string]string{},
		typed: map[string]bool{}, touched: map[string]bool{}}, nil
}

// Def is the table as it is after the actions applied so far.
func (e *TableEditor) Def() *TableDef { return e.def }

// Old is the table as it was read.
func (e *TableEditor) Old() *TableDef { return e.old }

// SQL is the CREATE TABLE statement after the actions applied so far.
func (e *TableEditor) SQL() string { return e.def.Text }

// Changed says whether the actions changed the table. A DROP DEFAULT of a column that has none,
// for instance, does not.
func (e *TableEditor) Changed() bool { return e.changed }

// Touched says whether an action changed the column, or added it.
func (e *TableEditor) Touched(column string) bool { return e.touched[FoldName(column)] }

// Added says whether an action added the column.
func (e *TableEditor) Added(column string) bool { return e.added[FoldName(column)] }

// CopyColumns lists the columns that are copied from the old rows, in the order of the new
// table: the ones the actions did not add and that are not generated.
func (e *TableEditor) CopyColumns() []CopyColumn {
	var out []CopyColumn
	for _, c := range e.def.Columns() {
		key := FoldName(c.Name)
		if e.added[key] || c.generated() != nil {
			continue
		}
		out = append(out, CopyColumn{Name: c.Name, Using: e.using[key]})
	}
	return out
}

// Route says how to carry out an action on the table as it stands. A DROP CONSTRAINT is
// done by the editor if the constraint is a unique one, and left to SQLite otherwise. It is an
// error to ask for the primary key, or for a name that two constraints share with one of them unique.
func (e *TableEditor) Route(a *AlterAction) (Route, error) {
	switch a.Kind {
	case AlterAddColumn:
		switch {
		case a.IfExists && e.def.Column(a.Column) != nil:
			return RouteSkip, nil
		case a.Native != "":
			return RouteNative, nil
		}
		return RouteCopy, nil
	case AlterDropColumn:
		if a.IfExists && e.def.Column(a.Column) == nil {
			return RouteSkip, nil
		}
	case AlterAddConstraint:
		if a.Native == "" {
			return RouteCopy, nil
		}
	case AlterDropConstraint:
		return e.routeDropConstraint(a)
	case AlterSetDefault, AlterDropDefault, AlterSetType:
		return RouteCopy, nil
	}
	return RouteNative, nil
}

func (e *TableEditor) routeDropConstraint(a *AlterAction) (Route, error) {
	refs := e.def.find(a.Constraint)
	unique := false
	for _, r := range refs {
		unique = unique || r.cons.Kind == ConstraintUnique
	}
	switch {
	case len(refs) == 0 && a.IfExists:
		return RouteSkip, nil
	case len(refs) == 0:
		return RouteNative, nil
	case unique && len(refs) > 1:
		return 0, unsupported("ALTER TABLE %s: %d constraints are called %s and one of them is unique, dmut can't tell which to drop", a.Text, len(refs), a.ConstraintText)
	case unique:
		return RouteCopy, nil
	case len(refs) == 1 && refs[0].cons.Kind == ConstraintPrimaryKey:
		return 0, unsupported("ALTER TABLE %s: a primary key can't be dropped", a.Text)
	}
	return RouteNative, nil
}

// Apply edits the table for an action whose route is RouteCopy.
func (e *TableEditor) Apply(a *AlterAction) error {
	var err error
	switch a.Kind {
	case AlterAddColumn:
		err = e.addColumn(a)
	case AlterAddConstraint:
		err = e.addConstraint(a)
	case AlterDropConstraint:
		err = e.dropUnique(a)
	case AlterSetDefault:
		err = e.setDefault(a)
	case AlterDropDefault:
		err = e.dropDefault(a)
	case AlterSetType:
		err = e.setType(a)
	default:
		err = oops.In("model").Errorf("%s is not done by editing the table", a.Text)
	}
	if err != nil {
		return oops.In("model").With("action", a.Text).Wrapf(err, "ALTER TABLE %s", a.Text)
	}
	return nil
}

// commit takes def as the new state of the table.
func (e *TableEditor) commit(def *TableDef) {
	e.def = def
	e.changed = true
}

func (e *TableEditor) column(name string) (*ColumnDef, error) {
	c := e.def.Column(name)
	if c == nil {
		return nil, oops.In("model").Errorf("the table has no column %q", name)
	}
	return c, nil
}

func (e *TableEditor) addColumn(a *AlterAction) error {
	if e.def.Column(a.Column) != nil {
		return oops.In("model").Errorf("the table already has a column %q", a.Column)
	}
	def, err := e.def.edit(textEdit{e.def.lastColumnEnd(), e.def.lastColumnEnd(), ", " + a.Definition})
	if err != nil {
		return err
	}
	cols := def.Columns()
	if len(cols) != len(e.def.Columns())+1 || len(def.items) != len(e.def.items)+1 || !SameName(cols[len(cols)-1].Name, a.Column) {
		return oops.In("model").Errorf("the column definition %q is not one column", a.Definition)
	}
	col := cols[len(cols)-1]
	e.AddedUniques += len(col.constraints(ConstraintUnique))
	e.AddedForeignKeys += len(col.constraints(ConstraintForeignKey))
	e.added[FoldName(a.Column)] = true
	e.touched[FoldName(a.Column)] = true
	e.commit(def)
	return nil
}

func (e *TableEditor) addConstraint(a *AlterAction) error {
	if a.Constraint != "" && len(e.def.find(a.Constraint)) > 0 {
		return oops.In("model").Errorf("a constraint called %s already exists", a.ConstraintText)
	}
	end := e.def.items[len(e.def.items)-1].end
	def, err := e.def.edit(textEdit{end, end, ", " + a.Definition})
	if err != nil {
		return err
	}
	last := def.items[len(def.items)-1]
	if len(def.items) != len(e.def.items)+1 || last.cons == nil || last.cons.Kind != a.ConstraintKind || last.cons.Name != a.Constraint {
		return oops.In("model").Errorf("%q is not one %s constraint", a.Definition, a.ConstraintKind)
	}
	for _, name := range last.cons.Columns {
		if def.Column(name) == nil {
			return oops.In("model").Errorf("the table has no column %q", name)
		}
	}
	if a.ConstraintKind == ConstraintUnique {
		e.AddedUniques++
	} else {
		e.AddedForeignKeys++
	}
	e.commit(def)
	return nil
}

func (e *TableEditor) dropUnique(a *AlterAction) error {
	refs := e.def.find(a.Constraint)
	if len(refs) != 1 || refs[0].cons.Kind != ConstraintUnique {
		return oops.In("model").Errorf("%s is not one unique constraint", a.ConstraintText)
	}
	r := refs[0]
	edits := []textEdit{e.def.removeConstraint(r.cons)}
	if r.column == nil {
		edits = e.def.removeItem(r.item)
	}
	def, err := e.def.edit(edits...)
	if err != nil {
		return err
	}
	if len(def.find(a.Constraint)) != 0 {
		return oops.In("model").Errorf("could not remove %s from the table", a.ConstraintText)
	}
	e.DroppedUniques++
	e.commit(def)
	return nil
}

// defaultExpression writes expr as SQLite wants a default: between parentheses, unless it
// already is.
func defaultExpression(expr string) (string, error) {
	toks, err := sqliteTokens(expr)
	if err != nil {
		return "", err
	}
	p := &tableParser{text: expr, toks: toks}
	if end, err := p.balanced(0); err == nil && end == len(toks) {
		return expr, nil
	}
	return "(" + expr + ")", nil
}

// settable is the column to change the default or the type of, which must not be generated.
func (e *TableEditor) settable(a *AlterAction) (*ColumnDef, error) {
	c, err := e.column(a.Column)
	if err != nil {
		return nil, err
	}
	if c.generated() != nil {
		return nil, oops.In("model").Errorf("column %q is a generated column: its default and its using clause mean nothing", c.Name)
	}
	return c, nil
}

func (e *TableEditor) setDefault(a *AlterAction) error {
	c, err := e.settable(a)
	if err != nil {
		return err
	}
	expr, err := defaultExpression(a.Default)
	if err != nil {
		return oops.In("model").Wrapf(err, "can't read the default")
	}
	var edit textEdit
	switch defaults := c.constraints(ConstraintDefault); len(defaults) {
	case 0:
		edit = textEdit{c.TypeEnd, c.TypeEnd, " default " + expr}
	case 1:
		edit = textEdit{defaults[0].BodyStart, defaults[0].End, "default " + expr}
	default:
		return oops.In("model").Errorf("column %q has %d defaults, dmut can't tell which to replace", c.Name, len(defaults))
	}
	def, err := e.def.edit(edit)
	if err != nil {
		return err
	}
	if n := len(def.Column(c.Name).constraints(ConstraintDefault)); n != 1 || len(def.Column(c.Name).Constraints) < len(c.Constraints) {
		return oops.In("model").Errorf("the default %q does not make one default", a.Default)
	}
	e.touched[FoldName(c.Name)] = true
	e.commit(def)
	return nil
}

func (c *ColumnDef) constraints(kind ConstraintKind) []*Constraint {
	var out []*Constraint
	for _, k := range c.Constraints {
		if k.Kind == kind {
			out = append(out, k)
		}
	}
	return out
}

func (e *TableEditor) dropDefault(a *AlterAction) error {
	c, err := e.settable(a)
	if err != nil {
		return err
	}
	var edits []textEdit
	for _, d := range c.constraints(ConstraintDefault) {
		edits = append(edits, e.def.removeConstraint(d))
	}
	if len(edits) == 0 {
		return nil
	}
	def, err := e.def.edit(edits...)
	if err != nil {
		return err
	}
	e.touched[FoldName(c.Name)] = true
	e.commit(def)
	return nil
}

// isInteger says whether a declared type is the word INTEGER alone.
func isInteger(typ string) bool {
	toks, err := sqliteTokens(typ)
	return err == nil && len(toks) == 1 && strings.EqualFold(UnquoteName(toks[0].Value), "integer")
}

func (e *TableEditor) setType(a *AlterAction) error {
	c, err := e.column(a.Column)
	if err != nil {
		return err
	}
	key := FoldName(c.Name)
	if e.typed[key] {
		return oops.In("model").Errorf("the type of column %q is changed twice", c.Name)
	}
	if a.Using != "" && c.generated() != nil {
		return oops.In("model").Errorf("column %q is a generated column: it has no stored values for USING to convert", c.Name)
	}
	if a.Using != "" && e.added[key] {
		return oops.In("model").Errorf("column %q was added by this statement and has no old values for USING to convert", c.Name)
	}
	pk := e.def.PrimaryKey()
	if !e.def.WithoutRowid && len(pk) == 1 && SameName(pk[0], c.Name) && (c.Type == "integer" || isInteger(a.Type)) {
		return unsupported("column %q is an INTEGER PRIMARY KEY or becomes one: that is the rowid of the rows, and changing it is a change of primary key, which dmut does not do", c.Name)
	}
	edit := textEdit{c.TypeStart, c.TypeEnd, a.Type}
	if c.TypeStart == c.TypeEnd {
		edit = textEdit{c.NameEnd, c.NameEnd, " " + a.Type}
	}
	def, err := e.def.edit(edit)
	if err != nil {
		return err
	}
	after := def.Column(c.Name)
	if after == nil || len(after.Constraints) != len(c.Constraints) || len(def.items) != len(e.def.items) || after.Type == "" {
		return oops.In("model").Errorf("%q is not a type", a.Type)
	}
	e.typed[key] = true
	e.touched[key] = true
	if a.Using != "" {
		e.using[key] = a.Using
	}
	e.commit(def)
	return nil
}
