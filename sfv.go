package resilient

import (
	"encoding/base64"
	"strconv"
	"strings"
	"unicode/utf8"
)

// sfKind is the type of a Structured Field bare item, or sfInnerList.
type sfKind uint8

// sfItem is a Structured Field Item or Inner List (RFC 9651, section 3) with its Parameters.
type sfItem struct {
	kind sfKind

	// str is a String's, Token's or Display String's value, a Byte Sequence's decoded bytes, or the text of an
	// Integer, Decimal or Date.
	str string

	// num is an Integer's or Date's value.
	num int64

	// flag is a Boolean's value.
	flag bool

	inner  []sfItem
	params []sfParam
}

type sfParam struct {
	key   string
	value sfItem
}

// param returns the value of the parameter named key.
func (it sfItem) param(key string) (sfItem, bool) {
	for _, p := range it.params {
		if p.key == key {
			return p.value, true
		}
	}

	return sfItem{}, false
}

// sfParser parses a field value by the algorithms of RFC 9651, section 4.2. It rejects what they reject, so a caller
// can ignore a malformed field as a whole.
type sfParser struct {
	s string
	i int
}

// parseSFList parses a List field value: the field lines' values joined with ", ".
func parseSFList(v string) ([]sfItem, bool) {
	p := &sfParser{s: v}
	p.skipSP()

	var members []sfItem

	for !p.done() {
		m, ok := p.itemOrInnerList()
		if !ok {
			return nil, false
		}

		members = append(members, m)

		p.skipOWS()

		if p.done() {
			break
		}

		if p.next() != ',' {
			return nil, false
		}

		p.skipOWS()

		if p.done() {
			return nil, false
		}
	}

	return members, true
}

// parseSFDictionary parses a Dictionary field value. A key seen twice keeps its last value.
func parseSFDictionary(v string) (map[string]sfItem, bool) {
	p := &sfParser{s: v}
	p.skipSP()

	dict := map[string]sfItem{}

	for !p.done() {
		key, ok := p.key()
		if !ok {
			return nil, false
		}

		var m sfItem

		if p.peek() == '=' {
			p.i++
			if m, ok = p.itemOrInnerList(); !ok {
				return nil, false
			}
		} else {
			m = sfItem{kind: sfBoolean, flag: true}
			if m.params, ok = p.parameters(); !ok {
				return nil, false
			}
		}

		dict[key] = m

		p.skipOWS()

		if p.done() {
			break
		}

		if p.next() != ',' {
			return nil, false
		}

		p.skipOWS()

		if p.done() {
			return nil, false
		}
	}

	return dict, true
}

func (p *sfParser) done() bool { return p.i >= len(p.s) }

func (p *sfParser) peek() byte {
	if p.done() {
		return 0
	}

	return p.s[p.i]
}

func (p *sfParser) next() byte {
	c := p.peek()
	p.i++

	return c
}

func (p *sfParser) skipSP() {
	for p.peek() == ' ' {
		p.i++
	}
}

func (p *sfParser) skipOWS() {
	for c := p.peek(); c == ' ' || c == '\t'; c = p.peek() {
		p.i++
	}
}

func (p *sfParser) itemOrInnerList() (sfItem, bool) {
	if p.peek() == '(' {
		return p.innerList()
	}

	return p.item()
}

func (p *sfParser) innerList() (sfItem, bool) {
	p.i++ // (
	list := sfItem{kind: sfInnerList}

	for !p.done() {
		p.skipSP()

		if p.peek() == ')' {
			p.i++

			var ok bool

			list.params, ok = p.parameters()

			return list, ok
		}

		it, ok := p.item()
		if !ok {
			return sfItem{}, false
		}

		list.inner = append(list.inner, it)

		if c := p.peek(); c != ' ' && c != ')' {
			return sfItem{}, false
		}
	}

	return sfItem{}, false
}

func (p *sfParser) item() (sfItem, bool) {
	it, ok := p.bareItem()
	if !ok {
		return sfItem{}, false
	}

	it.params, ok = p.parameters()

	return it, ok
}

func (p *sfParser) parameters() ([]sfParam, bool) {
	var (
		params []sfParam
		index  map[string]int
	)

	for p.peek() == ';' {
		p.i++
		p.skipSP()

		key, ok := p.key()
		if !ok {
			return nil, false
		}

		value := sfItem{kind: sfBoolean, flag: true}

		if p.peek() == '=' {
			p.i++
			if value, ok = p.bareItem(); !ok {
				return nil, false
			}
		}

		// A key seen before keeps its position and takes the new value. The index keeps this linear in the number of
		// parameters, as a field can carry very many.
		if i, seen := index[key]; seen {
			params[i].value = value
			continue
		}

		if index == nil {
			index = make(map[string]int)
		}

		index[key] = len(params)
		params = append(params, sfParam{key: key, value: value})
	}

	return params, true
}

func (p *sfParser) key() (string, bool) {
	start := p.i
	if c := p.peek(); !isLCAlpha(c) && c != '*' {
		return "", false
	}

	for c := p.peek(); isLCAlpha(c) || isDigit(c) || c == '_' || c == '-' || c == '.' || c == '*'; c = p.peek() {
		p.i++
	}

	return p.s[start:p.i], true
}

func (p *sfParser) bareItem() (sfItem, bool) {
	switch c := p.peek(); {
	case c == '-' || isDigit(c):
		return p.number()
	case c == '"':
		return p.string()
	case c == '*' || isAlpha(c):
		return p.token()
	case c == ':':
		return p.byteSequence()
	case c == '?':
		return p.boolean()
	case c == '@':
		p.i++

		it, ok := p.number()
		if !ok || it.kind != sfInteger {
			return sfItem{}, false
		}

		it.kind = sfDate

		return it, true
	case c == '%':
		return p.displayString()
	default:
		return sfItem{}, false
	}
}

//nolint:gocyclo
func (p *sfParser) number() (sfItem, bool) {
	start := p.i
	if p.peek() == '-' {
		p.i++
	}

	if !isDigit(p.peek()) {
		return sfItem{}, false
	}

	whole, frac, dot := 0, 0, false

	for more := true; more && !p.done(); {
		switch c := p.peek(); {
		case isDigit(c) && !dot:
			whole++
		case isDigit(c):
			frac++
		case c == '.' && !dot && whole <= sfMaxDecimalWhole:
			dot = true
		default:
			more = false
			continue
		}

		p.i++

		if !dot && whole > sfMaxIntegerDigits {
			return sfItem{}, false
		}
	}

	text := p.s[start:p.i]
	if !dot {
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return sfItem{}, false
		}

		return sfItem{kind: sfInteger, str: text, num: n}, true
	}

	if frac == 0 || frac > sfMaxDecimalFrac {
		return sfItem{}, false
	}

	return sfItem{kind: sfDecimal, str: text}, true
}

func (p *sfParser) string() (sfItem, bool) {
	p.i++ // "

	var b strings.Builder

	for !p.done() {
		c := p.next()
		switch {
		case c == '\\':
			if e := p.next(); e == '"' || e == '\\' {
				b.WriteByte(e)
				continue
			}

			return sfItem{}, false
		case c == '"':
			return sfItem{kind: sfString, str: b.String()}, true
		case c < 0x20 || c > 0x7e:
			return sfItem{}, false
		default:
			b.WriteByte(c)
		}
	}

	return sfItem{}, false
}

func (p *sfParser) token() (sfItem, bool) {
	start := p.i

	p.i++
	for c := p.peek(); isTChar(c) || c == ':' || c == '/'; c = p.peek() {
		p.i++
	}

	return sfItem{kind: sfToken, str: p.s[start:p.i]}, true
}

func (p *sfParser) byteSequence() (sfItem, bool) {
	p.i++ // :

	end := strings.IndexByte(p.s[p.i:], ':')
	if end < 0 {
		return sfItem{}, false
	}

	enc := p.s[p.i : p.i+end]

	p.i += end + 1
	for i := 0; i < len(enc); i++ {
		if c := enc[i]; !isAlpha(c) && !isDigit(c) && c != '+' && c != '/' && c != '=' {
			return sfItem{}, false
		}
	}
	// Padding is optional (RFC 9651, section 4.2.7: parsers SHOULD NOT fail when it is absent).
	dec, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(enc, "="))
	if err != nil {
		return sfItem{}, false
	}

	return sfItem{kind: sfByteSequence, str: string(dec)}, true
}

func (p *sfParser) boolean() (sfItem, bool) {
	p.i++ // ?
	switch p.next() {
	case '1':
		return sfItem{kind: sfBoolean, flag: true}, true
	case '0':
		return sfItem{kind: sfBoolean}, true
	}

	return sfItem{}, false
}

func (p *sfParser) displayString() (sfItem, bool) {
	p.i++ // %
	if p.next() != '"' {
		return sfItem{}, false
	}

	var b []byte

	for !p.done() {
		c := p.next()
		switch {
		case c == '%':
			if p.i+2 > len(p.s) {
				return sfItem{}, false
			}

			hex := p.s[p.i : p.i+2]
			if !isLCHex(hex[0]) || !isLCHex(hex[1]) {
				return sfItem{}, false
			}

			n, _ := strconv.ParseUint(hex, 16, 8)
			b = append(b, byte(n))
			p.i += 2
		case c == '"':
			if !utf8.Valid(b) {
				return sfItem{}, false
			}

			return sfItem{kind: sfDisplayString, str: string(b)}, true
		case c < 0x20 || c > 0x7e:
			return sfItem{}, false
		default:
			b = append(b, c)
		}
	}

	return sfItem{}, false
}

func isDigit(c byte) bool   { return c >= '0' && c <= '9' }
func isLCAlpha(c byte) bool { return c >= 'a' && c <= 'z' }
func isAlpha(c byte) bool   { return isLCAlpha(c) || (c >= 'A' && c <= 'Z') }
func isLCHex(c byte) bool   { return isDigit(c) || (c >= 'a' && c <= 'f') }

// isTChar reports whether c is a tchar (RFC 9110, section 5.6.2).
func isTChar(c byte) bool {
	return isAlpha(c) || isDigit(c) || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
}
