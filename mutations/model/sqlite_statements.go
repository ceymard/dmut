package model

import (
	lexer "github.com/alecthomas/participle/v2/lexer"
)

// sqlite_trigger is CREATE [TEMP] TRIGGER [IF NOT EXISTS] name event ON t; its DROP takes the name.
// https://www.sqlite.org/lang_createtrigger.html
var sqlite_trigger = seq(
	opt(either("temp", "temporary")),
	c("trigger"),
	if_not_exists,
	c(id),
	opt(either("before", "after", seq("instead", "of"))),
	either("insert", "delete", seq("update", opt("of", id, zero_or_more(",", id)))),
	"on", id,
)

// sqlite_virtual_table is CREATE VIRTUAL TABLE, dropped as a table.
// https://www.sqlite.org/lang_createvtab.html
var sqlite_virtual_table = seq("virtual", c("table"), if_not_exists, c(id))

var sqliteDowner = seq(either(
	create_of(
		sqlite_trigger,
		sqlite_virtual_table,
		create_index,
		create_table,
		create_view(if_not_exists),
	),
	// An ALTER TABLE may hold several actions, which a combinator can't undo in reverse order.
	&combinator{parser: alterDownParser{}},
), until_opt(";"))

// sqliteDataStatements are the first words of the statements that only read or write rows.
var sqliteDataStatements = map[string]bool{
	"insert": true, "replace": true, "update": true, "delete": true, "select": true, "with": true,
}

func sqliteIsTransactionControl(toks []lexer.Token) bool {
	w := words(toks, 1)
	if len(w) == 0 {
		return false
	}
	switch w[0] {
	case "begin", "commit", "end", "rollback", "savepoint", "release":
		return true
	}
	return false
}

// sqliteUnsupported says why a statement can't run on SQLite at all, or is empty.
func sqliteUnsupported(toks []lexer.Token) string {
	if w := words(toks, 2); len(w) == 2 && w[0] == "comment" && w[1] == "on" {
		return "COMMENT ON does not exist in SQLite"
	}
	return ""
}

// sqliteDefaultAllowed accepts views, triggers and the statements that read or write rows.
// Tables, indexes and every ALTER TABLE are structural.
func sqliteDefaultAllowed(toks []lexer.Token) bool {
	w := words(toks, 4)
	if len(w) == 0 || sqliteDataStatements[w[0]] {
		return true
	}
	if w[0] != "create" && w[0] != "drop" {
		return false
	}
	i := 1
	if w[0] == "create" && i < len(w) && (w[i] == "temp" || w[i] == "temporary") {
		i++
	}
	return i < len(w) && (w[i] == "view" || w[i] == "trigger")
}
