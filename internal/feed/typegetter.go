package feed

import (
	"context"
	"errors"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// TypeGetter reads the document with Android's own pull parser, libcore's
// KXmlParser (com.android.org.kxml2.io, Android 16), namespace aware, neither
// relaxed nor processing the DTD: one next() from the start of the document,
// which skips the XML declaration, comments, processing instructions, the
// DOCTYPE and white space and stops at the first start tag. This is a port of
// that path, rule for rule, over the characters XmlStreamReader produced:
//
//   - an XmlPullParserException (any malformed construct KXmlParser checks, text
//     or an entity before the root, an end tag) makes TypeGetter ask jsoup:
//     the document is a website;
//   - a RuntimeException from the namespace pass (an attribute named ":x" or with
//     an undefined prefix) is "Unable to get type";
//   - the end of the document before a start tag is the unknown type.
//
// KXmlParser checks far less than Expat: it accepts characters XML forbids, an
// XML declaration's version is not checked, and anything at or below ' ' is
// white space between names and attributes. Its buffer holds UTF-16 code units;
// where it counts characters ahead, so does this port.

// kxStop is how the port's reading stops: KXmlParser's two exceptions, the
// end of the document before a start tag, and the parse's cancellation.
type kxStop int

const (
	kxPull     kxStop = iota + 1 // XmlPullParserException
	kxRuntime                    // RuntimeException ("Unable to get type")
	kxCanceled                   // ctx ended
)

func (s kxStop) Error() string { return "feed: KXmlParser stop" }

// KXmlParser's token types (peekType).
const (
	kxEndDocument = iota
	kxStartTag
	kxEndTag
	kxText
	kxCDSect
	kxEntityRef
	kxProcessingInstruction
	kxComment
	kxDocDecl
	kxElementDecl
	kxEntityDecl
	kxAttlistDecl
	kxNotationDecl
	kxParameterEntityRef
	kxXMLDeclaration
)

// kxAttr is one of KXmlParser's attribute slots: namespace, prefix, name, value.
type kxAttr struct {
	ns, prefix, name, value string
	hasNS                   bool // the namespace is not Java's null
}

type kxml struct {
	ctx      context.Context
	s        string
	p        int // byte offset of KXmlParser's position
	steps    int
	systemID bool // a DOCTYPE external ID was read (unknown entities then resolve to nothing)
	// default attribute values by element name, then attribute name (ATTLIST)
	defaults map[string]map[string]string
	depth    int
	nsp      []kxNamespace // the namespace stack
	name     string        // the start tag's local name
	attrs    []kxAttr
	isWS     bool // readValue's isWhitespace
}

type kxNamespace struct {
	prefix    string
	hasPrefix bool // false: the default namespace (Java's null prefix)
	uri       string
}

// typeOf is TypeGetter.getType.
func typeOf(ctx context.Context, text string) (kind string, lang *string, perr *ParseError) {
	k := &kxml{ctx: ctx, s: text}
	err := k.firstStartTag()
	var stop kxStop
	if err != nil && !errors.As(err, &stop) {
		stop = kxPull
	}
	switch {
	case stop == kxCanceled:
		return "", nil, nil // the caller reports the cancellation
	case stop == kxPull:
		return "", nil, websiteError(ctx, text)
	case stop == kxRuntime:
		return "", nil, &ParseError{Label: "unsupported_type", Detail: "Unable to get type"}
	case k.name == "":
		return "", nil, &ParseError{Label: "unsupported_type", Detail: "Unknown problem when trying to determine feed type"}
	}
	switch k.name {
	case "feed":
		if v, ok := k.attribute(nsXML, true, "lang"); ok {
			lang = &v
		}
		return "atom", lang, nil
	case "rss":
		version, ok := k.attribute("", false, "version")
		if !ok || version == "2.0" {
			return "rss20", nil, nil
		}
		if version == "0.91" || version == "0.92" {
			return "rss091", nil, nil
		}
		return "", nil, &ParseError{Label: "unsupported_type", Detail: "Unsupported rss version"}
	}
	return "", nil, websiteError(ctx, text)
}

// attribute is getAttributeValue(namespace, name): the last attribute with that
// name, in that namespace or (namespace null) in any.
func (k *kxml) attribute(ns string, matchNS bool, name string) (string, bool) {
	for i := len(k.attrs) - 1; i >= 0; i-- {
		a := k.attrs[i]
		if a.name == name && (!matchNS || a.hasNS && a.ns == ns) {
			return a.value, true
		}
	}
	return "", false
}

// step counts one unit of work and checks the context every 65,536.
func (k *kxml) step() error {
	if k.steps++; k.steps&0xFFFF == 0 && k.ctx.Err() != nil {
		return kxCanceled
	}
	return nil
}

func (k *kxml) eof() bool { return k.p >= len(k.s) }

// peek is peekCharacter(): the character at the position, or -1 at the end.
func (k *kxml) peek() rune {
	if k.eof() {
		return -1
	}
	if c := k.s[k.p]; c < utf8.RuneSelf {
		return rune(c)
	}
	r, _ := utf8.DecodeRuneInString(k.s[k.p:])
	return r
}

func (k *kxml) advance() {
	if c := k.s[k.p]; c < utf8.RuneSelf {
		k.p++
		return
	}
	_, n := utf8.DecodeRuneInString(k.s[k.p:])
	k.p += n
}

// units tells whether at least n UTF-16 code units remain (fillBuffer(n)).
func (k *kxml) units(n int) bool {
	for i, have := k.p, 0; ; {
		if have >= n {
			return true
		}
		if i >= len(k.s) {
			return false
		}
		r, size := utf8.DecodeRuneInString(k.s[i:])
		i += size
		have++
		if r >= 0x10000 {
			have++
		}
	}
}

// at is buffer[position + i] for an ASCII comparison: the byte there, which is
// the code unit when everything before it is ASCII (callers stop at the first
// mismatch, as KXmlParser's comparisons do).
func (k *kxml) at(i int) byte {
	if k.p+i < len(k.s) {
		return k.s[k.p+i]
	}
	return 0
}

// next(false) from the start of the document, to its first start tag; nil at
// the end of the document (k.name stays empty).
func (k *kxml) firstStartTag() error {
	t, err := k.peekType(false)
	if err != nil {
		return err
	}
	if t == kxXMLDeclaration {
		if err := k.readXMLDeclaration(); err != nil {
			return err
		}
		if t, err = k.peekType(false); err != nil {
			return err
		}
	}
	for {
		if err := k.step(); err != nil {
			return err
		}
		switch t {
		case kxStartTag:
			return k.parseStartTag(false)
		case kxEndDocument:
			return nil
		case kxEndTag:
			return kxPull // readEndTag: an end tag with no tags open
		case kxEntityRef, kxText:
			k.isWS = true
			if _, err := k.readValue('<', valueText); err != nil {
				return err
			}
			if !k.isWS {
				return kxPull // text at depth 0
			}
		case kxCDSect:
			return kxPull // a CDATA section at depth 0, whatever it holds
		case kxComment:
			if err := k.readComment(); err != nil {
				return err
			}
		case kxProcessingInstruction:
			if err := k.readLiteral("<?"); err != nil {
				return err
			}
			if err := k.readUntil("?>"); err != nil {
				return err
			}
		case kxDocDecl:
			if err := k.readDoctype(); err != nil {
				return err
			}
		default: // a second XML declaration, a markup declaration outside the DTD
			return kxPull
		}
		if t, err = k.peekType(false); err != nil {
			return err
		}
	}
}

func (k *kxml) peekType(inDeclaration bool) (int, error) {
	if k.eof() {
		return kxEndDocument, nil
	}
	switch k.s[k.p] {
	case '&':
		return kxEntityRef, nil
	case '<':
		if !k.units(4) {
			return 0, kxPull // "Dangling <"
		}
		switch k.at(1) {
		case '/':
			return kxEndTag, nil
		case '?':
			if k.units(6) && (k.at(2)|0x20) == 'x' && (k.at(3)|0x20) == 'm' && (k.at(4)|0x20) == 'l' && k.at(5) == ' ' {
				return kxXMLDeclaration, nil
			}
			return kxProcessingInstruction, nil
		case '!':
			switch k.at(2) {
			case 'D':
				return kxDocDecl, nil
			case '[':
				return kxCDSect, nil
			case '-':
				return kxComment, nil
			case 'E':
				switch k.at(3) {
				case 'L':
					return kxElementDecl, nil
				case 'N':
					return kxEntityDecl, nil
				}
			case 'A':
				return kxAttlistDecl, nil
			case 'N':
				return kxNotationDecl, nil
			}
			return 0, kxPull // "Unexpected <!"
		}
		return kxStartTag, nil
	case '%':
		if inDeclaration {
			return kxParameterEntityRef, nil
		}
		return kxText, nil
	}
	return kxText, nil
}

// readXMLDeclaration: only at the very start; version first, then optional
// encoding and standalone (yes or no), nothing else. Values are not checked.
func (k *kxml) readXMLDeclaration() error {
	if k.p != 0 {
		return kxPull
	}
	if err := k.readLiteral("<?"); err != nil {
		return err
	}
	if err := k.parseStartTag(true); err != nil {
		return err
	}
	a := k.attrs
	if len(a) < 1 || a[0].name != "version" {
		return kxPull
	}
	pos := 1
	if pos < len(a) && a[pos].name == "encoding" {
		pos++
	}
	if pos < len(a) && a[pos].name == "standalone" {
		if v := a[pos].value; v != "yes" && v != "no" {
			return kxPull
		}
		pos++
	}
	if pos != len(a) {
		return kxPull
	}
	k.attrs = nil
	return nil
}

// readComment: "<!--", anything, then "--" which must end the comment.
func (k *kxml) readComment() error {
	if err := k.readLiteral("<!--"); err != nil {
		return err
	}
	if err := k.readUntil("--"); err != nil {
		return err
	}
	if k.peek() != '>' {
		return kxPull // "Comments may not contain --"
	}
	k.p++
	return nil
}

// readDoctype: "<!DOCTYPE", a name, an optional external ID, an optional
// internal subset, '>'.
func (k *kxml) readDoctype() error {
	if err := k.readLiteral("<!DOCTYPE"); err != nil {
		return err
	}
	k.skip()
	if _, err := k.readName(); err != nil {
		return err
	}
	if _, err := k.readExternalID(true, true); err != nil {
		return err
	}
	k.skip()
	if k.peek() == '[' {
		if err := k.readInternalSubset(); err != nil {
			return err
		}
	}
	k.skip()
	if err := k.readChar('>'); err != nil {
		return err
	}
	k.skip()
	return nil
}

// readExternalID: SYSTEM "system" or PUBLIC "public" ["system"].
func (k *kxml) readExternalID(requireSystemName, assignFields bool) (bool, error) {
	k.skip()
	switch k.peek() {
	case 'S':
		if err := k.readLiteral("SYSTEM"); err != nil {
			return false, err
		}
	case 'P':
		if err := k.readLiteral("PUBLIC"); err != nil {
			return false, err
		}
		k.skip()
		if err := k.readQuoted(); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	k.skip()
	if !requireSystemName {
		if c := k.peek(); c != '"' && c != '\'' {
			return true, nil
		}
	}
	if err := k.readQuoted(); err != nil {
		return false, err
	}
	if assignFields {
		k.systemID = true
	}
	return true, nil
}

func (k *kxml) readQuoted() error {
	q := k.peek()
	if q != '"' && q != '\'' {
		return kxPull
	}
	k.p++
	return k.readUntil(string(q))
}

func (k *kxml) readInternalSubset() error {
	if err := k.readChar('['); err != nil {
		return err
	}
	for {
		if err := k.step(); err != nil {
			return err
		}
		k.skip()
		if k.peek() == ']' {
			k.p++
			return nil
		}
		t, err := k.peekType(true)
		if err != nil {
			return err
		}
		switch t {
		case kxElementDecl:
			err = k.readElementDeclaration()
		case kxAttlistDecl:
			err = k.readAttributeListDeclaration()
		case kxEntityDecl:
			err = k.readEntityDeclaration()
		case kxNotationDecl:
			err = k.readNotationDeclaration()
		case kxProcessingInstruction:
			if err = k.readLiteral("<?"); err == nil {
				err = k.readUntil("?>")
			}
		case kxComment:
			err = k.readComment()
		default: // a parameter entity reference, anything else
			return kxPull
		}
		if err != nil {
			return err
		}
	}
}

func (k *kxml) readElementDeclaration() error {
	if err := k.readLiteral("<!ELEMENT"); err != nil {
		return err
	}
	k.skip()
	if _, err := k.readName(); err != nil {
		return err
	}
	// readContentSpec: balanced parentheses (with a repetition mark), EMPTY or ANY.
	k.skip()
	switch c := k.peek(); c {
	case '(':
		for depth := 0; ; {
			if err := k.step(); err != nil {
				return err
			}
			switch c {
			case '(':
				depth++
			case ')':
				depth--
			case -1:
				return kxPull
			}
			k.advance()
			c = k.peek()
			if depth <= 0 {
				if c == '*' || c == '?' || c == '+' {
					k.p++
				}
				break
			}
		}
	case 'E':
		if err := k.readLiteral("EMPTY"); err != nil {
			return err
		}
	case 'A':
		if err := k.readLiteral("ANY"); err != nil {
			return err
		}
	default:
		return kxPull
	}
	k.skip()
	return k.readChar('>')
}

func (k *kxml) readAttributeListDeclaration() error {
	if err := k.readLiteral("<!ATTLIST"); err != nil {
		return err
	}
	k.skip()
	element, err := k.readName()
	if err != nil {
		return err
	}
	for {
		if err := k.step(); err != nil {
			return err
		}
		k.skip()
		if k.peek() == '>' {
			k.p++
			return nil
		}
		attribute, err := k.readName()
		if err != nil {
			return err
		}
		k.skip()
		if !k.units(2) {
			return kxPull // "Malformed attribute list"
		}
		if k.at(0) == 'N' && k.at(1) == 'O' {
			if err := k.readLiteral("NOTATION"); err != nil {
				return err
			}
			k.skip()
		}
		if k.peek() == '(' {
			k.p++
			for {
				if err := k.step(); err != nil {
					return err
				}
				k.skip()
				if _, err := k.readName(); err != nil {
					return err
				}
				k.skip()
				c := k.peek()
				if c == ')' {
					k.p++
					break
				}
				if c != '|' {
					return kxPull
				}
				k.p++
			}
		} else if _, err := k.readName(); err != nil {
			return err
		}
		k.skip()
		c := k.peek()
		if c == '#' {
			k.p++
			var word string
			switch k.peek() {
			case 'R':
				word = "REQUIRED"
			case 'I':
				word = "IMPLIED"
			case 'F':
				word = "FIXED"
			default:
				return kxPull
			}
			if err := k.readLiteral(word); err != nil {
				return err
			}
			k.skip()
			c = k.peek()
		}
		if c == '"' || c == '\'' {
			k.p++
			value, err := k.readValue(c, valueAttribute)
			if err != nil {
				return err
			}
			if k.peek() == c {
				k.p++
			}
			if k.defaults == nil {
				k.defaults = map[string]map[string]string{}
			}
			if k.defaults[element] == nil {
				k.defaults[element] = map[string]string{}
			}
			k.defaults[element][attribute] = value
		}
	}
}

// readEntityDeclaration reads a declaration; without DTD processing,
// TypeGetter's parser keeps no entity.
func (k *kxml) readEntityDeclaration() error {
	if err := k.readLiteral("<!ENTITY"); err != nil {
		return err
	}
	k.skip()
	if k.peek() == '%' {
		k.p++
		k.skip()
	}
	if _, err := k.readName(); err != nil {
		return err
	}
	k.skip()
	if q := k.peek(); q == '"' || q == '\'' {
		k.p++
		if _, err := k.readValue(q, valueEntityDeclaration); err != nil {
			return err
		}
		if k.peek() == q {
			k.p++
		}
	} else if ok, err := k.readExternalID(true, false); err != nil {
		return err
	} else if ok {
		k.skip()
		if k.peek() == 'N' {
			if err := k.readLiteral("NDATA"); err != nil {
				return err
			}
			k.skip()
			if _, err := k.readName(); err != nil {
				return err
			}
		}
	} else {
		return kxPull
	}
	k.skip()
	return k.readChar('>')
}

func (k *kxml) readNotationDeclaration() error {
	if err := k.readLiteral("<!NOTATION"); err != nil {
		return err
	}
	k.skip()
	if _, err := k.readName(); err != nil {
		return err
	}
	if ok, err := k.readExternalID(false, false); err != nil {
		return err
	} else if !ok {
		return kxPull
	}
	k.skip()
	return k.readChar('>')
}

// parseStartTag reads a start tag (or, xmldecl, the XML declaration's
// pseudo-attributes after "<?") and, for a start tag, runs the namespace pass
// and adds the DTD's default attributes.
func (k *kxml) parseStartTag(xmldecl bool) error {
	if !xmldecl {
		if err := k.readChar('<'); err != nil {
			return err
		}
	}
	name, err := k.readName()
	if err != nil {
		return err
	}
	k.attrs = nil
	for {
		if err := k.step(); err != nil {
			return err
		}
		k.skip()
		if k.eof() {
			return kxPull // "Unexpected EOF"
		}
		c := k.s[k.p]
		if xmldecl {
			if c == '?' {
				k.p++
				return k.readChar('>')
			}
		} else if c == '/' {
			k.p++
			k.skip()
			if err := k.readChar('>'); err != nil {
				return err
			}
			break
		} else if c == '>' {
			k.p++
			break
		}
		attrName, err := k.readName()
		if err != nil {
			return err
		}
		k.skip()
		if k.eof() {
			return kxPull
		}
		if k.s[k.p] != '=' {
			return kxPull // "Attr.value missing"
		}
		k.p++
		k.skip()
		if k.eof() {
			return kxPull
		}
		delimiter := rune(k.s[k.p])
		if delimiter != '"' && delimiter != '\'' {
			return kxPull // "attr value delimiter missing!"
		}
		k.p++
		value, err := k.readValue(delimiter, valueAttribute)
		if err != nil {
			return err
		}
		if k.peek() == delimiter {
			k.p++
		}
		k.attrs = append(k.attrs, kxAttr{name: attrName, value: value, hasNS: true})
	}
	k.depth++
	k.name = name
	if err := k.adjustNsp(); err != nil {
		return err
	}
	if defaults := k.defaults[k.name]; defaults != nil {
		for key, value := range defaults {
			if _, explicit := k.attribute("", false, key); !explicit {
				k.attrs = append(k.attrs, kxAttr{name: key, value: value, hasNS: true})
			}
		}
	}
	return nil
}

// adjustNsp is the namespace pass: xmlns attributes are declarations (and
// removed), prefixed attributes and the tag name are resolved.
func (k *kxml) adjustNsp() error {
	anyPrefixed := false
	kept := k.attrs[:0]
	for _, a := range k.attrs {
		if err := k.step(); err != nil {
			return err
		}
		var prefix, local string
		hasLocal := true
		if cut := strings.IndexByte(a.name, ':'); cut != -1 {
			prefix, local = a.name[:cut], a.name[cut+1:]
		} else if a.name == "xmlns" {
			prefix, hasLocal = "xmlns", false
		} else {
			kept = append(kept, a)
			continue
		}
		if prefix != "xmlns" {
			anyPrefixed = true
			kept = append(kept, a)
			continue
		}
		k.nsp = append(k.nsp, kxNamespace{prefix: local, hasPrefix: hasLocal, uri: a.value})
		if hasLocal && a.value == "" {
			return kxPull // "illegal empty namespace"
		}
	}
	k.attrs = kept
	if anyPrefixed {
		for i := len(k.attrs) - 1; i >= 0; i-- {
			name := k.attrs[i].name
			cut := strings.IndexByte(name, ':')
			if cut == 0 {
				return kxRuntime // "illegal attribute name"
			}
			if cut != -1 {
				prefix := name[:cut]
				ns, ok := k.namespace(prefix, true)
				if !ok {
					return kxRuntime // "Undefined Prefix"
				}
				k.attrs[i].ns, k.attrs[i].prefix, k.attrs[i].name = ns, prefix, name[cut+1:]
			}
		}
	}
	cut := strings.IndexByte(k.name, ':')
	if cut == 0 {
		return kxPull // "illegal tag name"
	}
	if cut != -1 {
		prefix := k.name[:cut]
		k.name = k.name[cut+1:]
		if _, ok := k.namespace(prefix, true); !ok {
			return kxPull // "undefined prefix"
		}
	}
	return nil
}

// namespace is getNamespace(prefix); hasPrefix false is Java's null prefix.
func (k *kxml) namespace(prefix string, hasPrefix bool) (string, bool) {
	if hasPrefix && prefix == "xml" {
		return nsXML, true
	}
	if hasPrefix && prefix == "xmlns" {
		return nsXMLNS, true
	}
	for i := len(k.nsp) - 1; i >= 0; i-- {
		n := k.nsp[i]
		if n.hasPrefix == hasPrefix && (!hasPrefix || n.prefix == prefix) {
			return n.uri, true
		}
	}
	return "", false
}

// readName: a first character among a-z, A-Z, '_', ':' or at least U+00C0,
// then a-z, A-Z, 0-9, '_', '-', ':', '.' or at least U+00B7.
func (k *kxml) readName() (string, error) {
	if k.eof() {
		return "", kxPull
	}
	c := k.peek()
	if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == ':' || c >= 0xC0) {
		return "", kxPull // "name expected"
	}
	start := k.p
	k.advance()
	for !k.eof() {
		if err := k.step(); err != nil {
			return "", err
		}
		c = k.peek()
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == ':' || c == '.' || c >= 0xB7 {
			k.advance()
			continue
		}
		break
	}
	return k.s[start:k.p], nil
}

// skip skips every character at or below ' '.
func (k *kxml) skip() {
	for k.p < len(k.s) && k.s[k.p] <= ' ' {
		k.p++
	}
}

func (k *kxml) readChar(c byte) error {
	if k.eof() || k.s[k.p] != c {
		return kxPull
	}
	k.p++
	return nil
}

func (k *kxml) readLiteral(lit string) error {
	if !strings.HasPrefix(k.s[k.p:], lit) {
		return kxPull
	}
	k.p += len(lit)
	return nil
}

// readUntil consumes through the delimiter; the end of the document first is
// "Unexpected EOF".
func (k *kxml) readUntil(delimiter string) error {
	i := strings.Index(k.s[k.p:], delimiter)
	if i < 0 {
		return kxPull
	}
	k.steps += i
	if err := k.step(); err != nil {
		return err
	}
	k.p += i + len(delimiter)
	return nil
}

// Where readValue reads (ValueContext).
const (
	valueAttribute = iota
	valueText
	valueEntityDeclaration
)

// readValue reads text or a quoted value up to its delimiter, resolving
// references (entities fail when unresolved), and clears isWS at a character
// above ' '.
func (k *kxml) readValue(delimiter rune, where int) (string, error) {
	var b strings.Builder
	for !k.eof() {
		if err := k.step(); err != nil {
			return "", err
		}
		c := k.peek()
		if c == delimiter {
			break
		}
		switch {
		case c == '\r':
			k.p++
			if k.peek() == '\n' {
				k.p++
			}
			if where == valueAttribute {
				b.WriteByte(' ')
			} else {
				b.WriteByte('\n')
			}
			continue
		case c == '\n' && where == valueAttribute:
			k.p++
			b.WriteByte(' ')
			continue
		case c == '&':
			k.isWS = false
			if err := k.readEntity(&b, where); err != nil {
				return "", err
			}
			continue
		case c == '<':
			if where == valueAttribute {
				return "", kxPull // '<' inside an attribute value
			}
			k.isWS = false
		case c == ']' && where == valueText:
			if strings.HasPrefix(k.s[k.p:], "]]>") {
				return "", kxPull // "]]>" outside a CDATA section
			}
			k.isWS = false
		case c == '%' && where == valueEntityDeclaration:
			return "", kxPull // parameter entities
		default:
			if c > ' ' {
				k.isWS = false
			}
		}
		start := k.p
		k.advance()
		b.WriteString(k.s[start:k.p])
	}
	return b.String(), nil
}

// readEntity resolves a reference: a character reference (Integer.parseInt,
// any code point), a predefined entity, nothing after an external DTD; in an entity
// declaration a named reference stays as written. Unterminated, invalid or
// unresolved references fail.
func (k *kxml) readEntity(b *strings.Builder, where int) error {
	k.p++ // '&'
	start := k.p
	for {
		if err := k.step(); err != nil {
			return err
		}
		c := k.peek()
		if c == ';' {
			break
		}
		if c >= 128 || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == '-' || c == '#' {
			k.advance()
			continue
		}
		return kxPull // "unterminated entity ref"
	}
	code := k.s[start:k.p]
	k.p++ // ';'
	if strings.HasPrefix(code, "#") {
		var v int32
		var ok bool
		if strings.HasPrefix(code, "#x") {
			v, ok = tagsoupParseInt(utf16.Encode([]rune(code[2:])), 16)
		} else {
			v, ok = tagsoupParseInt(utf16.Encode([]rune(code[1:])), 10)
		}
		if !ok || v < 0 || v > unicode.MaxRune {
			return kxPull // "Invalid character reference"
		}
		if v >= 0xD800 && v <= 0xDFFF {
			b.WriteRune(utf8.RuneError) // a lone surrogate, which a Go string cannot hold
		} else {
			b.WriteRune(rune(v))
		}
		return nil
	}
	if where == valueEntityDeclaration {
		b.WriteString("&" + code + ";")
		return nil
	}
	switch code {
	case "lt":
		b.WriteByte('<')
		return nil
	case "gt":
		b.WriteByte('>')
		return nil
	case "amp":
		b.WriteByte('&')
		return nil
	case "apos":
		b.WriteByte('\'')
		return nil
	case "quot":
		b.WriteByte('"')
		return nil
	}
	if k.systemID {
		return nil // an entity the skipped external DTD may declare: empty
	}
	return kxPull // "unresolved"
}
