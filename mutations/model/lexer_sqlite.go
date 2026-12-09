package model

import (
	"strings"

	lexer "github.com/alecthomas/participle/v2/lexer"
)

// SQLite differs for the lexer: backtick identifiers, x'00' blobs, ?1 and $1 parameters, no dollar
// quotes, block comments that do not nest. Its tokens take the SqlLexer type of the same meaning.
var (
	// sqliteIdPattern is IdPattern with backticks and no leading $, which is a parameter here.
	sqliteIdElement = "\"(?:\"\"|[^\"])*\"|`(?:``|[^`])*`|\\[[^\\]]+\\]|[a-zA-Z_\\x{80}-\\x{10FFFF}][\\w$\\x{80}-\\x{10FFFF}]*"
	sqliteIdPattern = `(?:` + sqliteIdElement + `)(?:\.(?:` + sqliteIdElement + `))*`

	sqliteLexer = lexer.MustStateful(lexer.Rules{
		"Root": {
			// An unterminated block comment runs to the end of the text, as in SQLite.
			{Name: "whiteSpace", Pattern: `\s+|--[^\n]*\n?|/\*(?s:.*?)(?:\*/|\z)`},
			{Name: "Semicolon", Pattern: `;`},
			{Name: "Blob", Pattern: `[xX]'[0-9a-fA-F]*'`},
			{Name: "Param", Pattern: `\?\d*|[:@$][\w$\x{80}-\x{10FFFF}]+`},
			{Name: "Id", Pattern: sqliteIdPattern},
			{Name: "Operator", Pattern: `[+\-*/<>=~!@#%^&|]{1,63}`},
			{Name: "String", Pattern: StringPattern},
			{Name: "Rest", Pattern: RestPattern},
		},
	})

	// sqliteTypes maps a type of sqliteLexer to the type of SqlLexer the grammar knows.
	sqliteTypes = func() map[lexer.TokenType]lexer.TokenType {
		from, to := sqliteLexer.Symbols(), SqlLexer.Symbols()
		m := map[lexer.TokenType]lexer.TokenType{from["EOF"]: to["EOF"]}
		for name, target := range map[string]string{
			"Semicolon": "Semicolon", "Id": "Id", "Param": "Id", "Blob": "String",
			"Operator": "Operator", "String": "String", "Rest": "Rest",
		} {
			m[from[name]] = to[target]
		}
		return m
	}()
)

var tokId = SqlLexer.Symbols()["Id"]

// sqliteTokens lexes sql into tokens that carry the types of SqlLexer. Whitespace and comments
// are dropped.
func sqliteTokens(sql string) ([]lexer.Token, error) {
	lx, err := sqliteLexer.LexString("", sql)
	if err != nil {
		return nil, err
	}
	var out []lexer.Token
	for {
		tok, err := lx.Next()
		if err != nil {
			return nil, err
		}
		if tok.EOF() {
			return out, nil
		}
		tok.Type = sqliteTypes[tok.Type]
		out = append(out, tok)
	}
}

// States of the machine of sqlite3_complete(): a trigger body ends at an END right after a
// semicolon, which tells it from CASE ... END and from a column named "end".
const (
	stStart = iota
	stNormal
	stExplain
	stCreate
	stTrigger
	stSemi
	stEnd
)

// Classes of token the machine tells apart.
const (
	clSemi = iota
	clOther
	clExplain
	clCreate
	clTemp
	clTrigger
	clEnd
)

// sqliteNext is the next state, by current state then class of token.
var sqliteNext = [7][7]int{
	stStart:   {stStart, stNormal, stExplain, stCreate, stNormal, stNormal, stNormal},
	stNormal:  {stStart, stNormal, stNormal, stNormal, stNormal, stNormal, stNormal},
	stExplain: {stStart, stNormal, stNormal, stCreate, stNormal, stNormal, stNormal},
	stCreate:  {stStart, stNormal, stNormal, stNormal, stCreate, stTrigger, stNormal},
	stTrigger: {stSemi, stTrigger, stTrigger, stTrigger, stTrigger, stTrigger, stTrigger},
	stSemi:    {stSemi, stTrigger, stTrigger, stTrigger, stTrigger, stTrigger, stEnd},
	stEnd:     {stStart, stTrigger, stTrigger, stTrigger, stTrigger, stTrigger, stTrigger},
}

func sqliteClass(tok lexer.Token) int {
	if tok.Type == tokSemicolon {
		return clSemi
	}
	if tok.Type != tokId {
		return clOther
	}
	// A quoted identifier starts with its quote and never equals a keyword.
	switch strings.ToLower(tok.Value) {
	case "explain":
		return clExplain
	case "create":
		return clCreate
	case "temp", "temporary":
		return clTemp
	case "trigger":
		return clTrigger
	case "end":
		return clEnd
	}
	return clOther
}

// sqliteStatements cuts sql into statements of meaningful tokens, without their semicolons.
func sqliteStatements(sql string) ([][]lexer.Token, error) {
	toks, err := sqliteTokens(sql)
	if err != nil {
		return nil, err
	}
	var out [][]lexer.Token
	var cur []lexer.Token
	state := stStart
	for _, tok := range toks {
		state = sqliteNext[state][sqliteClass(tok)]
		if state == stStart {
			// Only a semicolon leads back to the start.
			if len(cur) > 0 {
				out = append(out, cur)
			}
			cur = nil
			continue
		}
		cur = append(cur, tok)
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out, nil
}
