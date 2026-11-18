package client

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// ParseCondition parses a DynamoDB-style condition string into the tree
// the server takes (DESIGN D9: parsing happens at the edge, so the log
// never depends on the parser). Grammar:
//
//	expr    = and { OR and }
//	and     = unary { AND unary }
//	unary   = NOT unary | primary
//	primary = "(" expr ")"
//	        | attribute_exists "(" name ")" | attribute_not_exists "(" name ")"
//	        | name op literal
//	op      = "=" | "<>" | "!=" | "<" | "<=" | ">" | ">="
//	literal = integer | "string" | 'string' | true | false
//
// Keywords are case-insensitive. Names are letters, digits, _ # . and -,
// not starting with a digit or '-'.
func ParseCondition(s string) (*Cond, error) {
	p := &parser{src: s}
	p.next()
	c, err := p.expr()
	if err != nil {
		return nil, err
	}
	if p.tok.kind != tEOF {
		return nil, p.errorf("unexpected %s after the condition", p.tok)
	}
	return c, nil
}

type tokKind int

const (
	tEOF tokKind = iota
	tName
	tNum
	tStr
	tOp
	tLParen
	tRParen
	tBad
)

type token struct {
	kind tokKind
	text string
	pos  int
}

func (t token) String() string {
	switch t.kind {
	case tEOF:
		return "end of input"
	case tStr:
		return strconv.Quote(t.text)
	}
	return strconv.Quote(t.text)
}

type parser struct {
	src   string
	pos   int
	tok   token
	depth int
}

func (p *parser) errorf(format string, args ...any) error {
	return fmt.Errorf("condition: at column %d: %s", p.tok.pos+1, fmt.Sprintf(format, args...))
}

func isNameStart(r byte) bool { return r == '_' || r == '#' || unicode.IsLetter(rune(r)) }
func isNameChar(r byte) bool {
	return isNameStart(r) || r == '.' || r == '-' || (r >= '0' && r <= '9')
}

// next reads the next token into p.tok.
func (p *parser) next() {
	for p.pos < len(p.src) && (p.src[p.pos] == ' ' || p.src[p.pos] == '\t' || p.src[p.pos] == '\n') {
		p.pos++
	}
	start := p.pos
	if p.pos >= len(p.src) {
		p.tok = token{kind: tEOF, pos: start}
		return
	}
	c := p.src[p.pos]
	switch {
	case c == '(':
		p.pos++
		p.tok = token{tLParen, "(", start}
	case c == ')':
		p.pos++
		p.tok = token{tRParen, ")", start}
	case c == '"' || c == '\'':
		p.pos++
		var b strings.Builder
		for p.pos < len(p.src) && p.src[p.pos] != c {
			if p.src[p.pos] == '\\' && p.pos+1 < len(p.src) {
				p.pos++
			}
			b.WriteByte(p.src[p.pos])
			p.pos++
		}
		if p.pos >= len(p.src) {
			p.tok = token{tBad, "unterminated string", start}
			return
		}
		p.pos++
		p.tok = token{tStr, b.String(), start}
	case c == '-' || (c >= '0' && c <= '9'):
		p.pos++
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
		p.tok = token{tNum, p.src[start:p.pos], start}
	case strings.ContainsRune("=<>!", rune(c)):
		p.pos++
		if p.pos < len(p.src) && (p.src[p.pos] == '=' || (c == '<' && p.src[p.pos] == '>')) {
			p.pos++
		}
		p.tok = token{tOp, p.src[start:p.pos], start}
	case isNameStart(c):
		for p.pos < len(p.src) && isNameChar(p.src[p.pos]) {
			p.pos++
		}
		p.tok = token{tName, p.src[start:p.pos], start}
	default:
		p.pos++
		p.tok = token{tBad, string(c), start}
	}
}

func (p *parser) keyword(kw string) bool {
	return p.tok.kind == tName && strings.EqualFold(p.tok.text, kw)
}

const maxDepth = 64

func (p *parser) expr() (*Cond, error) {
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > maxDepth {
		return nil, p.errorf("condition nested too deeply")
	}
	first, err := p.and()
	if err != nil {
		return nil, err
	}
	args := []Cond{*first}
	for p.keyword("OR") {
		p.next()
		c, err := p.and()
		if err != nil {
			return nil, err
		}
		args = append(args, *c)
	}
	if len(args) == 1 {
		return first, nil
	}
	return &Cond{Or: args}, nil
}

func (p *parser) and() (*Cond, error) {
	first, err := p.unary()
	if err != nil {
		return nil, err
	}
	args := []Cond{*first}
	for p.keyword("AND") {
		p.next()
		c, err := p.unary()
		if err != nil {
			return nil, err
		}
		args = append(args, *c)
	}
	if len(args) == 1 {
		return first, nil
	}
	return &Cond{And: args}, nil
}

func (p *parser) unary() (*Cond, error) {
	if p.keyword("NOT") {
		p.next()
		p.depth++
		defer func() { p.depth-- }()
		if p.depth > maxDepth {
			return nil, p.errorf("condition nested too deeply")
		}
		c, err := p.unary()
		if err != nil {
			return nil, err
		}
		return &Cond{Not: c}, nil
	}
	return p.primary()
}

var ops = map[string]string{"=": "=", "<>": "<>", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

func (p *parser) primary() (*Cond, error) {
	switch {
	case p.tok.kind == tLParen:
		p.next()
		c, err := p.expr()
		if err != nil {
			return nil, err
		}
		if p.tok.kind != tRParen {
			return nil, p.errorf("expected ) but found %s", p.tok)
		}
		p.next()
		return c, nil
	case p.keyword("attribute_exists") || p.keyword("attribute_not_exists"):
		fn := strings.ToLower(p.tok.text)
		p.next()
		if p.tok.kind != tLParen {
			return nil, p.errorf("expected ( after %s", fn)
		}
		p.next()
		if p.tok.kind != tName {
			return nil, p.errorf("expected an attribute name in %s(), found %s", fn, p.tok)
		}
		name := p.tok.text
		p.next()
		if p.tok.kind != tRParen {
			return nil, p.errorf("expected ) after %s(%s", fn, name)
		}
		p.next()
		if fn == "attribute_exists" {
			return &Cond{Exists: name}, nil
		}
		return &Cond{NotExists: name}, nil
	case p.tok.kind == tName:
		if p.keyword("AND") || p.keyword("OR") || p.keyword("NOT") {
			return nil, p.errorf("expected a condition, found %s", p.tok)
		}
		name := p.tok.text
		p.next()
		op, ok := ops[p.tok.text]
		if p.tok.kind != tOp || !ok {
			return nil, p.errorf("expected a comparison after %s, found %s", name, p.tok)
		}
		p.next()
		v, err := p.literal()
		if err != nil {
			return nil, err
		}
		return &Cond{Cmp: &CmpCond{Attr: name, Op: op, Value: v}}, nil
	case p.tok.kind == tBad:
		return nil, p.errorf("unexpected %s", p.tok.text)
	}
	return nil, p.errorf("expected a condition, found %s", p.tok)
}

func (p *parser) literal() (AttrValue, error) {
	t := p.tok
	switch {
	case t.kind == tNum:
		n, err := strconv.ParseInt(t.text, 10, 64)
		if err != nil {
			return AttrValue{}, p.errorf("%q is not a 64-bit integer", t.text)
		}
		p.next()
		return N(n), nil
	case t.kind == tStr:
		p.next()
		return S(t.text), nil
	case p.keyword("true"), p.keyword("false"):
		p.next()
		return Bool(strings.EqualFold(t.text, "true")), nil
	case t.kind == tBad:
		return AttrValue{}, p.errorf("%s", t.text)
	}
	return AttrValue{}, p.errorf("expected a number, string or boolean, found %s", t)
}
