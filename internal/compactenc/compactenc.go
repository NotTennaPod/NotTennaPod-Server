// Package compactenc is the compact encoding of contributions (PROTOCOL
// §17.3): an effect's canonical JSON with its UUID strings reduced to keys of
// the account's ID dictionary and its observation values stored once each.
//
// The encoded form is the canonical JSON text with two kinds of token
// substituted outside strings, where canonical JSON never has '#' or '$':
//
//   - a string whose content is a UUID (36 characters, lowercase hexadecimal
//     in groups 8-4-4-4-12) is written '#' followed by its dictionary key in
//     decimal;
//   - the value of a member named "observed" that is an object is written '$'
//     followed by the value's hash (ValueHash), and the value's canonical JSON
//     is stored under that hash.
//
// Decoding substitutes them back, so decode(encode(e)) is e byte for byte.
package compactenc

import (
	"bytes"
	"compress/flate"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// ErrMalformed reports encoded or canonical text that does not tokenize.
var ErrMalformed = errors.New("compactenc: malformed text")

// ValueHash is a stored value's hash: lowercase hex of the first 16 bytes of
// the SHA-256 of its canonical JSON.
func ValueHash(canonical []byte) string {
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:16])
}

// Deflate compresses a stored value (compress/flate, raw deflate).
func Deflate(value []byte) ([]byte, error) {
	var b bytes.Buffer
	w, err := flate.NewWriter(&b, flate.BestCompression)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(value); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// Inflate decompresses a stored value.
func Inflate(data []byte) ([]byte, error) {
	r := flate.NewReader(bytes.NewReader(data))
	defer r.Close()
	return io.ReadAll(r)
}

// IsUUID reports a string's content in the dictionary's form.
func IsUUID(s []byte) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
				return false
			}
		}
	}
	return true
}

// Dictionary gives the key of a UUID, creating one when needed (encoding).
type Dictionary func(id string) (int64, error)

// Values stores a value's canonical JSON under its hash (encoding).
type Values func(hash string, canonical []byte) error

// Encode returns the compact encoding of an effect's canonical JSON.
func Encode(canonical []byte, key Dictionary, store Values) ([]byte, error) {
	out := make([]byte, 0, len(canonical))
	i := 0
	for i < len(canonical) {
		c := canonical[i]
		if c == '#' || c == '$' {
			return nil, ErrMalformed
		}
		if c != '"' {
			out = append(out, c)
			i++
			continue
		}
		end, err := stringEnd(canonical, i)
		if err != nil {
			return nil, err
		}
		content := canonical[i+1 : end-1]
		if IsUUID(content) {
			k, err := key(string(content))
			if err != nil {
				return nil, err
			}
			if k < 1 {
				return nil, fmt.Errorf("compactenc: dictionary key %d", k)
			}
			out = append(out, '#')
			out = strconv.AppendInt(out, k, 10)
			i = end
			continue
		}
		out = append(out, canonical[i:end]...)
		i = end
		if string(content) == "observed" && i+1 < len(canonical) && canonical[i] == ':' && canonical[i+1] == '{' {
			vend, err := valueEnd(canonical, i+1)
			if err != nil {
				return nil, err
			}
			value := canonical[i+1 : vend]
			h := ValueHash(value)
			if err := store(h, value); err != nil {
				return nil, err
			}
			out = append(out, ':', '$')
			out = append(out, h...)
			i = vend
		}
	}
	return out, nil
}

// References lists the dictionary keys and value hashes an encoding names,
// so a reader can look them up in batches before decoding.
func References(encoded []byte) (keys []int64, hashes []string, err error) {
	i := 0
	for i < len(encoded) {
		switch encoded[i] {
		case '"':
			end, err := stringEnd(encoded, i)
			if err != nil {
				return nil, nil, err
			}
			i = end
		case '#':
			j := i + 1
			for j < len(encoded) && encoded[j] >= '0' && encoded[j] <= '9' {
				j++
			}
			k, err := strconv.ParseInt(string(encoded[i+1:j]), 10, 64)
			if err != nil || k < 1 {
				return nil, nil, ErrMalformed
			}
			keys = append(keys, k)
			i = j
		case '$':
			if i+33 > len(encoded) {
				return nil, nil, ErrMalformed
			}
			hashes = append(hashes, string(encoded[i+1:i+33]))
			i += 33
		default:
			i++
		}
	}
	return keys, hashes, nil
}

// Decode returns the canonical JSON an encoding stands for. ids gives each
// key's UUID and values each hash's canonical JSON.
func Decode(encoded []byte, ids func(int64) (string, bool), values func(string) ([]byte, bool)) ([]byte, error) {
	out := make([]byte, 0, len(encoded)*2)
	i := 0
	for i < len(encoded) {
		switch c := encoded[i]; c {
		case '"':
			end, err := stringEnd(encoded, i)
			if err != nil {
				return nil, err
			}
			out = append(out, encoded[i:end]...)
			i = end
		case '#':
			j := i + 1
			for j < len(encoded) && encoded[j] >= '0' && encoded[j] <= '9' {
				j++
			}
			k, err := strconv.ParseInt(string(encoded[i+1:j]), 10, 64)
			if err != nil || k < 1 {
				return nil, ErrMalformed
			}
			id, ok := ids(k)
			if !ok {
				return nil, fmt.Errorf("compactenc: no dictionary entry %d", k)
			}
			out = append(out, '"')
			out = append(out, id...)
			out = append(out, '"')
			i = j
		case '$':
			if i+33 > len(encoded) {
				return nil, ErrMalformed
			}
			h := string(encoded[i+1 : i+33])
			v, ok := values(h)
			if !ok {
				return nil, fmt.Errorf("compactenc: no stored value %s", h)
			}
			out = append(out, v...)
			i += 33
		default:
			out = append(out, c)
			i++
		}
	}
	return out, nil
}

// stringEnd returns the index just past the JSON string starting at i.
func stringEnd(b []byte, i int) (int, error) {
	j := i + 1
	for j < len(b) {
		switch b[j] {
		case '\\':
			j += 2
			continue
		case '"':
			return j + 1, nil
		}
		j++
	}
	return 0, ErrMalformed
}

// valueEnd returns the index just past the object or array starting at i.
func valueEnd(b []byte, i int) (int, error) {
	depth := 0
	j := i
	for j < len(b) {
		switch b[j] {
		case '"':
			end, err := stringEnd(b, j)
			if err != nil {
				return 0, err
			}
			j = end
			continue
		case '{', '[':
			depth++
		case '}', ']':
			depth--
			if depth == 0 {
				return j + 1, nil
			}
		}
		j++
	}
	return 0, ErrMalformed
}
