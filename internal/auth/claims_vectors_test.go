package auth

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

// TestCredentialVectors runs contract/vectors/credential.json: an issued
// credential is the vector's token byte for byte, a valid token verifies to
// its claims, and every altered one is refused (PROTOCOL §17.15).
func TestCredentialVectors(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/credential.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []struct {
			Claims         *Claims         `json:"claims"`
			CredentialFile string          `json:"credential_file"`
			Key            string          `json:"key"`
			Output         json.RawMessage `json:"output"`
			Token          string          `json:"token"`
			Error          bool            `json:"error"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	for i, c := range file.Cases {
		receipt, _ := hex.DecodeString(c.Key)
		credential, _ := hex.DecodeString(c.CredentialFile)
		key := MACKey(receipt, credential)
		if c.Claims != nil {
			secret, _, err := IssueClaims(*c.Claims, key)
			var want string
			_ = json.Unmarshal(c.Output, &want)
			if err != nil || secret != want {
				t.Errorf("case %d: issued %s (%v), want %s", i, secret, err, want)
			}
			continue
		}
		claims, err := Verify(c.Token, func(string) []byte { return key })
		if c.Error {
			if err == nil {
				t.Errorf("case %d: a token the vector refuses verified", i)
			}
			continue
		}
		var want Claims
		if err := json.Unmarshal(c.Output, &want); err != nil {
			t.Fatal(err)
		}
		got, _ := json.Marshal(claims)
		exp, _ := json.Marshal(want)
		if err != nil || string(got) != string(exp) {
			t.Errorf("case %d: verified %s (%v), want %s", i, got, err, exp)
		}
	}
}
