package compactenc

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// decode(encode(e)) == e byte for byte, for random canonical effects with
// UUIDs anywhere (values, keys, arrays, inside other strings), observation
// values at any depth, escapes and the substitution characters inside
// strings.
func TestRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	ids := make([]string, 6)
	for i := range ids {
		ids[i] = contract.NewUUID()
	}
	var gen func(depth int) any
	gen = func(depth int) any {
		switch k := r.IntN(9); {
		case depth > 3 || k == 0:
			return []any{"#1", "$" + strings.Repeat("a", 32), `"q"\`, "été", ids[r.IntN(len(ids))], strings.ToUpper(ids[0])}[r.IntN(6)]
		case k == 1:
			return int64(r.IntN(1000))
		case k == 2:
			return nil
		case k < 5:
			var a []any
			for i := 0; i < r.IntN(4); i++ {
				a = append(a, gen(depth+1))
			}
			return a
		default:
			m := map[string]any{}
			for i := 0; i < r.IntN(5); i++ {
				key := []string{"kind", "observed", ids[r.IntN(len(ids))], "ref", "#", "x"}[r.IntN(6)]
				m[key] = gen(depth + 1)
			}
			return m
		}
	}
	for i := 0; i < 20000; i++ {
		v := map[string]any{"kind": "observation", "observed": gen(1), "rest": gen(0)}
		canonical, err := contract.Canonical(v)
		if err != nil {
			t.Fatal(err)
		}
		dict := map[string]int64{}
		back := map[int64]string{}
		stored := map[string][]byte{}
		enc, err := Encode(canonical, func(id string) (int64, error) {
			if k, ok := dict[id]; ok {
				return k, nil
			}
			k := int64(len(dict) + 1)
			dict[id], back[k] = k, id
			return k, nil
		}, func(h string, value []byte) error {
			if h != ValueHash(value) {
				return fmt.Errorf("hash %s of %s", h, value)
			}
			d, err := Deflate(value)
			if err != nil {
				return err
			}
			stored[h] = d
			return nil
		})
		if err != nil {
			t.Fatalf("%s: %v", canonical, err)
		}
		if bytes.Contains(enc, []byte(`"`+ids[0]+`"`)) {
			t.Fatalf("a UUID string was not reduced: %s", enc)
		}
		dec, err := Decode(enc, func(k int64) (string, bool) { id, ok := back[k]; return id, ok }, func(h string) ([]byte, bool) {
			d, ok := stored[h]
			if !ok {
				return nil, false
			}
			v, err := Inflate(d)
			return v, err == nil
		})
		if err != nil {
			t.Fatalf("%s: %v", enc, err)
		}
		if !bytes.Equal(dec, canonical) {
			t.Fatalf("round trip:\n %s\n %s\n %s", canonical, enc, dec)
		}
		keys, hashes, err := References(enc)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			if _, ok := back[k]; !ok {
				t.Fatalf("reference to key %d", k)
			}
		}
		for _, h := range hashes {
			if _, ok := stored[h]; !ok {
				t.Fatalf("reference to value %s", h)
			}
		}
	}
}

// A missing dictionary entry or value fails the decode; it never yields
// other bytes.
func TestDecodeMissing(t *testing.T) {
	none := func(int64) (string, bool) { return "", false }
	noValue := func(string) ([]byte, bool) { return nil, false }
	for _, enc := range []string{`{"a":#3}`, `{"observed":$` + strings.Repeat("0", 32) + `}`, `{"a":#}`, `{"a":"unterminated}`} {
		if _, err := Decode([]byte(enc), none, noValue); err == nil {
			t.Errorf("%s decoded", enc)
		}
	}
}

func TestIsUUID(t *testing.T) {
	for s, want := range map[string]bool{
		"aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee": true,
		"AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE": false,
		"aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeee":  false,
		"aaaaaaaabbbb-4ccc-8ddd-eeeeeeeeeeee-": false,
		"g1:aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeee":  false,
	} {
		if IsUUID([]byte(s)) != want {
			t.Errorf("IsUUID(%q) != %v", s, want)
		}
	}
}
