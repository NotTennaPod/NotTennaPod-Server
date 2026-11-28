package feed

import (
	"testing"

	"golang.org/x/text/encoding/japanese"
)

// ISO-2022-JP's JIS X 0201 Roman set (ESC ( J) reads as Java's decoder reads
// it, which Android shows: 0x5C is the yen sign and 0x7E the overline (the
// corpus's rule-t54 document has the device's verdict); every other byte as
// x/text's decoder reads it.
func TestISO2022JPRomanSetIsJavas(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"x\x1b(J\\~\x1b(Bx", "x¥‾x"},
		{"x\x1b(J\\~\x1b$B0!\x1b(J~\x1b(B\\~x", "x¥‾亜‾\\~x"},
		{"\x1b(Jab\ncd", "ab\ncd"},
	} {
		got, err := decodeCharset([]byte(c.in), "ISO-2022-JP")
		if err != nil || got != c.want {
			t.Errorf("%q: %q, %v; want %q", c.in, got, err, c.want)
		}
	}
	for _, in := range []string{
		"plain \x1b$B0!0\"\x1b(B text", "\x1b$B0!\n0!", "\x1b$B0", "a\x1b(Xb", "\x1b$(D0!\x1b(B", "\x1b(I1\x1b(B",
		"\x1b$B0\x1b(B", "a\xffb", "\x1b$", "\x1b$(", "\x1b$B\x1b(B\\",
	} {
		want, err := japanese.ISO2022JP.NewDecoder().Bytes([]byte(in))
		if err != nil {
			t.Fatal(err)
		}
		if got, err := decodeCharset([]byte(in), "ISO-2022-JP"); err != nil || got != string(want) {
			t.Errorf("%q: %q, %v; x/text %q", in, got, err, want)
		}
	}
}
