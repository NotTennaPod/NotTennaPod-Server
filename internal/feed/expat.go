package feed

import (
	"context"
	"encoding/xml"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Expat's well-formedness rules that encoding/xml does not apply: the XML
// declaration's syntax (Expat 2.6, doParseXmlDecl), processing instruction
// targets, characters inside comments, processing instructions and the DOCTYPE,
// and character references to surrogates. Android's SAX parser (Expat through
// org.apache.harmony.xml.ExpatParser, fed the characters XmlStreamReader
// produced as UTF-16, so the declaration's encoding is never used) refuses a
// document that breaks any of them.

// xmlDeclaration checks a document's XML declaration as Expat does and returns
// the document with the declaration blanked out (the same number of bytes, all
// spaces), so that encoding/xml, whose own rules for it differ (it refuses any
// version but 1.0), never reads it, and whether it declares standalone="yes"
// (which decides what Expat does with an undeclared entity). A document that
// does not start with one is returned unchanged; one that starts with a
// malformed one is a parser error.
func xmlDeclaration(doc string) (string, bool, error) {
	// Expat's XML_TOK_XML_DECL: "<?xml" followed by white space or "?>".
	if !strings.HasPrefix(doc, "<?xml") || len(doc) < 6 {
		return doc, false, nil
	}
	end := 0
	switch doc[5] {
	case ' ', '\t', '\r', '\n':
		i := strings.Index(doc[5:], "?>")
		if i < 0 {
			return "", false, &ParseError{Label: "parser_exception"} // unclosed
		}
		end = 5 + i + 2
	case '?':
		if len(doc) < 7 || doc[6] != '>' {
			return "", false, &ParseError{Label: "parser_exception"}
		}
		end = 7
	default:
		return doc, false, nil // another processing instruction, or no name end: the token loop decides
	}
	standalone, ok := expatXMLDecl(doc[:end])
	if !ok {
		return "", false, &ParseError{Label: "parser_exception"}
	}
	return strings.Repeat(" ", end) + doc[end:], standalone, nil
}

// expatXMLDecl is doParseXmlDecl for a document's XML declaration ("<?xml …?>"):
// version, then optionally encoding (starting with a letter), then optionally
// standalone (yes or no), each an ASCII name and a quoted value of ASCII
// letters, digits, '.', '-' and '_', separated by white space. It reports
// whether the declaration is well formed and says standalone="yes".
func expatXMLDecl(decl string) (standalone, ok bool) {
	p := &pseudoAttributes{s: decl[5 : len(decl)-2]}
	name, val, ok := p.next()
	if !ok || name == "" || name != "version" {
		return false, false
	}
	if name, val, ok = p.next(); !ok {
		return false, false
	}
	if name == "" {
		return false, true
	}
	if name == "encoding" {
		if val == "" || !(val[0] >= 'a' && val[0] <= 'z' || val[0] >= 'A' && val[0] <= 'Z') {
			return false, false
		}
		if name, val, ok = p.next(); !ok {
			return false, false
		}
		if name == "" {
			return false, true
		}
	}
	if name != "standalone" || val != "yes" && val != "no" {
		return false, false
	}
	for p.i < len(p.s) && expatSpace(p.s[p.i]) {
		p.i++
	}
	return val == "yes", p.i == len(p.s)
}

// pseudoAttributes reads an XML declaration's pseudo-attributes
// (parsePseudoAttribute).
type pseudoAttributes struct {
	s string
	i int
}

func expatSpace(c byte) bool { return c == ' ' || c == '\r' || c == '\n' || c == '\t' }

// next returns the next name and value; an empty name means the end (white
// space only); ok is false for anything malformed, a non-ASCII character
// included.
func (p *pseudoAttributes) next() (name, val string, ok bool) {
	s := p.s
	if p.i == len(s) {
		return "", "", true
	}
	if !expatSpace(s[p.i]) {
		return "", "", false
	}
	for p.i < len(s) && expatSpace(s[p.i]) {
		p.i++
	}
	if p.i == len(s) {
		return "", "", true
	}
	start := p.i
	nameEnd := -1
	for {
		if p.i == len(s) || s[p.i] >= utf8.RuneSelf {
			return "", "", false
		}
		c := s[p.i]
		if c == '=' {
			nameEnd = p.i
			break
		}
		if expatSpace(c) {
			nameEnd = p.i
			for p.i < len(s) && expatSpace(s[p.i]) {
				p.i++
			}
			if p.i == len(s) || s[p.i] != '=' {
				return "", "", false
			}
			break
		}
		p.i++
	}
	if nameEnd == start {
		return "", "", false
	}
	p.i++ // '='
	for p.i < len(s) && expatSpace(s[p.i]) {
		p.i++
	}
	if p.i == len(s) || s[p.i] != '"' && s[p.i] != '\'' {
		return "", "", false
	}
	open := s[p.i]
	p.i++
	valStart := p.i
	for {
		if p.i == len(s) {
			return "", "", false
		}
		c := s[p.i]
		if c == open {
			break
		}
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '_') {
			return "", "", false
		}
		p.i++
	}
	val = s[valStart:p.i]
	p.i++
	return s[start:nameEnd], val, true
}

// expatToken applies Expat's rules to one token encoding/xml returned: raw is
// the document from the token's first byte (the token ends at its length,
// given by end). It returns false for a token Expat refuses.
func expatToken(ctx context.Context, tok xml.Token, raw string, length int) (bool, error) {
	switch t := tok.(type) {
	case xml.ProcInst:
		// "xml" is only the declaration at the very start (blanked out before
		// this reader runs); another case of it is no valid target. The target
		// must be followed by white space or the end of the instruction.
		if strings.EqualFold(t.Target, "xml") {
			return false, nil
		}
		after := 2 + len(t.Target)
		if after >= len(raw) {
			return false, nil
		}
		switch raw[after] {
		case ' ', '\t', '\r', '\n':
		case '?':
			if after+1 >= len(raw) || raw[after+1] != '>' {
				return false, nil
			}
		default:
			return false, nil
		}
		return xmlChars(ctx, raw[:length])
	case xml.Comment, xml.Directive:
		// The token's source, delimiters included: a DOCTYPE's comments, which
		// the decoder drops from the directive, are checked too.
		return xmlChars(ctx, raw[:length])
	case xml.CharData:
		if strings.HasPrefix(raw, "<![CDATA[") {
			return true, nil
		}
		return noSurrogateReference(ctx, raw[:length])
	case xml.StartElement:
		if ok, err := attributesSeparated(ctx, raw[:length]); !ok || err != nil {
			return ok, err
		}
		return noSurrogateReference(ctx, raw[:length])
	}
	return true, nil
}

// xmlChars tells whether every character is an XML Char (Expat refuses others
// anywhere in a document).
func xmlChars(ctx context.Context, s string) (bool, error) {
	for i, r := range s {
		if i&0xFFFF == 0 && i > 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if !isXMLChar(r) {
			return false, nil
		}
	}
	return true, nil
}

// noSurrogateReference tells whether a token's source holds no character
// reference to a surrogate code point, which encoding/xml replaces by U+FFFD
// and Expat refuses (checkCharRefNumber). Its other refusals encoding/xml
// shares: the replacement is outside the Char range.
func noSurrogateReference(ctx context.Context, raw string) (bool, error) {
	for i, checked := 0, 0; ; {
		j := strings.Index(raw[i:], "&#")
		if j < 0 {
			return true, nil
		}
		i += j + 2
		if i-checked > 0xFFFF {
			checked = i
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		base := 10
		if i < len(raw) && raw[i] == 'x' {
			base = 16
			i++
		}
		k := i
		for k < len(raw) && ('0' <= raw[k] && raw[k] <= '9' || base == 16 && ('a' <= raw[k] && raw[k] <= 'f' || 'A' <= raw[k] && raw[k] <= 'F')) {
			k++
		}
		if k < len(raw) && raw[k] == ';' && k > i {
			if v, err := strconv.ParseUint(raw[i:k], base, 64); err == nil && v >= 0xD800 && v <= 0xDFFF {
				return false, nil
			}
		}
		i = k
	}
}

// attributesSeparated tells whether a start tag's attributes are separated by
// white space, as Expat requires (encoding/xml reads name="v"name="w"). The
// decoder has already checked the tag's syntax: a name, then attributes each a
// name, '=' and a quoted value.
func attributesSeparated(ctx context.Context, tag string) (bool, error) {
	i := 1
	for i < len(tag) && !expatSpace(tag[i]) && tag[i] != '/' && tag[i] != '>' {
		if i++; i&0xFFFF == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
	}
	for checked := 0; i < len(tag); {
		if i-checked > 0xFFFF {
			checked = i
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		spaced := false
		for i < len(tag) && expatSpace(tag[i]) {
			i, spaced = i+1, true
		}
		if i == len(tag) || tag[i] == '/' || tag[i] == '>' {
			return true, nil
		}
		if !spaced {
			return false, nil
		}
		eq := strings.IndexByte(tag[i:], '=')
		if eq < 0 {
			return true, nil // not a tag the decoder accepts; it has refused it already
		}
		i += eq + 1
		for i < len(tag) && expatSpace(tag[i]) {
			i++
		}
		if i == len(tag) {
			return true, nil
		}
		quote := tag[i]
		end := strings.IndexByte(tag[i+1:], quote)
		if end < 0 {
			return true, nil
		}
		i += 1 + end + 1
	}
	return true, nil
}
