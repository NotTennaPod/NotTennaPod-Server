package storage

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// TestReceiptHashVectors runs contract/vectors/receipt_hash.json: a
// receipt's receipt_hash, and a decision's seal version, are the first 16
// bytes of the SHA-256 of their canonical JSON (PROTOCOL §17.3, §17.12).
func TestReceiptHashVectors(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/receipt_hash.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []struct {
			Receipt  json.RawMessage `json:"receipt"`
			Decision json.RawMessage `json:"decision"`
			Output   string          `json:"output"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	for i, c := range file.Cases {
		raw := c.Receipt
		if raw == nil {
			raw = c.Decision
		}
		v, err := contract.DecodeJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		canonical, err := contract.Canonical(v)
		if err != nil {
			t.Fatal(err)
		}
		if got := ReceiptHash(canonical); got != c.Output {
			t.Errorf("case %d: %s, want %s", i, got, c.Output)
		}
	}
}
