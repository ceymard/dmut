package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"strings"

	lexer "github.com/alecthomas/participle/v2/lexer"
	"github.com/samber/oops"
)

// NewDigestBuffer returns a new DigestBuffer
func NewDigestBuffer() *DigestBuffer {
	var buf = bytes.NewBuffer(make([]byte, 0, 1024))
	return &DigestBuffer{*buf}
}

// DigestBuffer is just a wrapper for bytes.Buffer
type DigestBuffer struct {
	bytes.Buffer
}

// AddStatement Adds an SQL statement to the buffer for later hash computing
// and does so by "simplifying" it, ignoring white space where convenient, but
// not inside strings or string like constructs like $$ ... $$
func (dg *DigestBuffer) AddStatement(stmt string) error {
	return dg.addWith(SqlLexer, stmt)
}

// addWith is AddStatement for the lexer of a dialect, whose doc comments, if it has any, are
// left out.
func (dg *DigestBuffer) addWith(def *lexer.StatefulDefinition, stmt string) error {
	// not checking err since "normally" only code previously lexed
	// is analyzed here
	var lx, _ = def.Lex("", strings.NewReader(stmt))
	doc, hasDoc := def.Symbols()["DocComment"]
	for tk, err := lx.Next(); !tk.EOF(); tk, err = lx.Next() {
		if err != nil {
			return oops.In("mutations").With("statement", stmt).Wrap(err)
		}
		if hasDoc && tk.Type == doc {
			continue
		}
		_, _ = dg.WriteString(tk.String())
		_ = dg.WriteByte(' ')
	}
	return nil
}

// Digest computes the SHA256 sum of what was written so far
func (dg *DigestBuffer) Digest() string {
	var res = sha256.Sum256(dg.Bytes())
	return base64.StdEncoding.EncodeToString(res[:])
}
