package model

import (
	"crypto/sha256"
	"encoding/base64"
	"strings"

	lexer "github.com/alecthomas/participle/v2/lexer"
	"github.com/samber/oops"
)

// Dialect is the SQL a project is written for. It owns everything that differs between
// databases: how text is cut into statements and lexed, how the down of a plain string is
// inferred, what transaction control is, what a default mutation may hold, and whether doc
// comments and settings exist.
//
// Neutral is not a database's dialect but the mode used to read files only to write them back,
// as collect and explode do: statements are kept exactly as written (doc comments included),
// no down is inferred, and SQL is never checked. A project loaded that way is meant for the
// writers of collect and explode, not for a run.
type Dialect struct {
	name string
	// neutral is set for Neutral alone, which has none of the hooks below.
	neutral bool
	// lexer lexes statements to digest them; its DocComment token, if any, is left out of the digest.
	lexer *lexer.StatefulDefinition
	// tokens lexes sql, doc comments included, into tokens that have the types of SqlLexer
	// whatever lexer produced them, which is what the grammar is written for.
	tokens func(sql string) ([]lexer.Token, error)
	// statements cuts sql into statements of meaningful tokens.
	statements func(sql string) ([][]lexer.Token, error)
	// grammar works out the reverse of a statement.
	grammar *combinator
	// seedOnly, when not nil, tells a reverse-less statement that is safe to rerun (ALTER TYPE ADD VALUE IF NOT EXISTS).
	seedOnly func(sql string) (seed bool, err error)
	// isTransactionControl, defaultAllowed and unsupported classify one statement of meaningful
	// tokens. unsupported, when not nil, returns why a statement can't exist in the dialect.
	isTransactionControl func(toks []lexer.Token) bool
	defaultAllowed       func(toks []lexer.Token) bool
	unsupported          func(toks []lexer.Token) string
	// docComments says whether --? and /*? are doc comments, and not plain comments.
	docComments bool
	// settings says whether a statement may list settings.
	settings bool
}

// Postgres is the dialect of every function of this package that takes no dialect.
var Postgres = postgres()

func postgres() *Dialect {
	return &Dialect{
		name:                 "postgres",
		lexer:                SqlLexer,
		tokens:               splitDocs,
		statements:           sqlStatements,
		grammar:              AutoDowner,
		seedOnly:             alterTypeAddValueSeed,
		isTransactionControl: isTransactionControl,
		defaultAllowed:       defaultAllowed,
		docComments:          true,
		settings:             true,
	}
}

// SQLite is the dialect of SQLite databases: no doc comments, no settings, triggers whose
// body has several statements, and the alter tables that SQLite has itself.
var SQLite = &Dialect{
	name:                 "sqlite",
	lexer:                sqliteLexer,
	tokens:               sqliteTokens,
	statements:           sqliteStatements,
	grammar:              sqliteDowner,
	isTransactionControl: sqliteIsTransactionControl,
	defaultAllowed:       sqliteDefaultAllowed,
	unsupported:          sqliteUnsupported,
}

// Neutral reads files as written. See Dialect.
var Neutral = &Dialect{name: "neutral", neutral: true}

// String returns the name of the dialect.
func (d *Dialect) String() string { return d.name }

// Infer builds the statement dmut makes of a plain string of this dialect: a single SQL
// statement whose down it works out. Doc comments are plain comments here.
func (d *Dialect) Infer(sql string) (Statement, error) {
	st, _, err := d.inferStatement(sql, false)
	return st, err
}

// Part is one SQL statement cut out of a text.
type Part struct {
	// Start and End are the byte offsets of the statement in the text: from its first word to
	// the end of its last one. Its semicolon, comments around it and whitespace are outside.
	Start, End int
	// Text is the statement, text[Start:End].
	Text string
	// Tokens are the words, strings and symbols of the statement, comments left out.
	Tokens []lexer.Token
}

// Split cuts sql into its statements, in order. A text with no statement, such as a comment,
// gives none. A trigger body in SQLite, or a dollar-quoted string in Postgres, does not split
// the statement it belongs to. It fails on text the lexer can't read.
func (d *Dialect) Split(sql string) ([]Part, error) {
	if d.neutral {
		return nil, oops.In("model").Errorf("the neutral dialect does not cut statements")
	}
	stmts, err := d.statements(sql)
	if err != nil {
		return nil, oops.In("model").Wrapf(err, "can't read statement")
	}
	parts := make([]Part, len(stmts))
	for i, toks := range stmts {
		last := toks[len(toks)-1]
		start, end := toks[0].Pos.Offset, last.Pos.Offset+len(last.Value)
		parts[i] = Part{Start: start, End: end, Text: sql[start:end], Tokens: toks}
	}
	return parts, nil
}

// checkSQL refuses transaction control in every mutation, and in a default mutation
// anything that is not on the dialect's default list.
func (d *Dialect) checkSQL(sql string, structural bool) error {
	stmts, err := d.statements(sql)
	if err != nil {
		return oops.In("model").Wrapf(err, "can't read statement")
	}
	for _, toks := range stmts {
		if d.unsupported != nil {
			if why := d.unsupported(toks); why != "" {
				return oops.In("model").Errorf("%q: %s", describe(toks), why)
			}
		}
		if d.isTransactionControl(toks) {
			return oops.In("model").Errorf("%q controls the transaction, which dmut owns", describe(toks))
		}
		if !structural && !d.defaultAllowed(toks) {
			return oops.In("model").Errorf("%q is not allowed in a default mutation ; set structural: true", describe(toks))
		}
	}
	return nil
}

// textHash identifies a statement by its kind and its normalized up and down text. A neutral
// statement has none.
func (d *Dialect) textHash(kind Kind, up, down string) (string, error) {
	if d.neutral {
		return "", nil
	}
	dg := NewDigestBuffer()
	dg.WriteString(string(kind))
	dg.WriteByte(0)
	if err := dg.addWith(d.lexer, up); err != nil {
		return "", err
	}
	dg.WriteByte(0)
	if err := dg.addWith(d.lexer, down); err != nil {
		return "", err
	}
	sum := sha256.Sum256(dg.Bytes())
	return base64.StdEncoding.EncodeToString(sum[:]), nil
}

// autoOf is the statement a plain string stands for. In the neutral mode that is the text
// itself, of kind KindAuto.
func (d *Dialect) autoOf(w where, sql string) (Statement, []Statement, error) {
	if d.neutral {
		if strings.TrimSpace(sql) == "" {
			return Statement{}, nil, w.errf("statement is empty")
		}
		return Statement{Kind: KindAuto, Up: sql}, nil, nil
	}
	st, comments, err := d.inferStatement(sql, d.docComments)
	if err != nil {
		return st, nil, w.errf("%v", err)
	}
	var docs []Statement
	for _, c := range comments {
		docs = append(docs, Statement{Kind: KindDoc, Up: c})
	}
	return st, docs, nil
}
