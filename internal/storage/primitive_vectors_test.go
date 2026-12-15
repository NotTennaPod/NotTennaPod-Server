package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
)

// TestSealVectors runs contract/vectors/seal.json against the seals this
// server writes and verifies (PROTOCOL §17.12): the members' digest and
// the seal's MAC, and a member list out of order, repeated, of an unknown
// kind or of another count refused.
func TestSealVectors(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/seal.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []struct {
			Description   string       `json:"description"`
			Key           string       `json:"key"`
			Seal          Seal         `json:"seal"`
			Members       []SealMember `json:"members"`
			MembersDigest string       `json:"members_digest"`
			Output        string       `json:"output"`
			Error         bool         `json:"error"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	for i, c := range file.Cases {
		key, _ := hex.DecodeString(c.Key)
		if c.Error {
			// Signed over the members as listed, an upload of it is refused.
			canon, err := json.Marshal(c.Members)
			if err != nil {
				t.Fatal(err)
			}
			v, _ := contract.DecodeJSON(canon)
			canon, _ = contract.Canonical(v)
			sum := sha256.Sum256(canon)
			s := c.Seal
			s.MembersDigest = hex.EncodeToString(sum[:])
			if s.MAC, err = sealMAC(key, s); err != nil {
				t.Fatal(err)
			}
			if _, err := verifySeal([]ReceiptKey{{ID: s.KeyID, Secret: key}}, s.AccountID, s, c.Members); err == nil {
				t.Errorf("case %d (%s): accepted", i, c.Description)
			}
			continue
		}
		if err := checkSealMembers(c.Members, c.Seal.MemberCount); err != nil {
			t.Errorf("case %d: members refused: %v", i, err)
		}
		md, _, err := membersDigest(c.Members)
		if err != nil || md != c.MembersDigest {
			t.Errorf("case %d: members digest %s (%v), want %s", i, md, err, c.MembersDigest)
		}
		s := c.Seal
		s.MembersDigest = md
		mac, err := sealMAC(key, s)
		if err != nil || mac != c.Output {
			t.Errorf("case %d: MAC %s (%v), want %s", i, mac, err, c.Output)
		}
		// And a seal so signed is one an upload verifies.
		s.MAC = mac
		if _, err := verifySeal([]ReceiptKey{{ID: s.KeyID, Secret: key}}, s.AccountID, s, c.Members); err != nil {
			t.Errorf("case %d: the signed seal does not verify: %v", i, err)
		}
	}
}

// TestBackupManifestVectors runs contract/vectors/backup_manifest.json
// against the manifests this server writes and reads (PROTOCOL §17.15):
// the MAC, and a manifest whose libraries are out of order or repeated,
// whose base and position disagree, that marks a library without a base
// settled, or names an unknown kind, refused.
func TestBackupManifestVectors(t *testing.T) {
	data, err := os.ReadFile("../../contract/vectors/backup_manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Cases []struct {
			Description string          `json:"description"`
			Key         string          `json:"key"`
			Manifest    json.RawMessage `json:"manifest"`
			Output      string          `json:"output"`
			Error       bool            `json:"error"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	for i, c := range file.Cases {
		var m Manifest
		dec := json.NewDecoder(bytes.NewReader(c.Manifest))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&m); err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if c.Error {
			if m.checkFiles() == nil {
				t.Errorf("case %d (%s): accepted", i, c.Description)
			}
			continue
		}
		if err := m.checkFiles(); err != nil {
			t.Errorf("case %d: refused: %v", i, err)
		}
		key, _ := hex.DecodeString(c.Key)
		mac, err := m.mac(key)
		if err != nil || base64.StdEncoding.EncodeToString(mac) != c.Output {
			t.Errorf("case %d: MAC %s (%v), want %s", i, base64.StdEncoding.EncodeToString(mac), err, c.Output)
		}
	}
}
