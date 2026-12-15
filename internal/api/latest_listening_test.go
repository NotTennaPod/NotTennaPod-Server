package api

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"testing"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/views/viewstest"
)

func TestLatestListeningSummary(t *testing.T) {
	r := newReadEnv(t)
	ctx := context.Background()
	_, err := viewstest.GenerateShaped(ctx, r.store, r.account, "l", viewstest.FixedNow, []viewstest.Shape{{Episodes: 1}, {Episodes: 1}})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("../../contract/vectors/latest_listening.json")
	if err != nil {
		t.Fatal(err)
	}
	var vector struct {
		Cases []struct {
			Records []struct {
				Entity, ID string
				Group      string `json:"field_group"`
				Value      json.RawMessage
			}
			Expected map[string]any
		}
	}
	if err = json.Unmarshal(data, &vector); err != nil {
		t.Fatal(err)
	}
	for i, c := range vector.Cases {
		err := r.store.Write(ctx, func(tx *storage.WriteTx) error {
			for _, row := range c.Records {
				if err := tx.Account(r.account).PutRecord(storage.RecordRow{Entity: row.Entity, EntityID: row.ID, FieldGroup: row.Group, Value: string(row.Value), Provenance: `["n"]`}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		got, ok := r.get("/v1/read/summary").must(http.StatusOK).body["latest_listening"]
		if ok != (c.Expected != nil) || ok && !reflect.DeepEqual(got, c.Expected) {
			t.Errorf("step %d got %v, want %v", i, got, c.Expected)
		}
	}
	r.createAccount(r.session, "second", "correct horse battery", false)
	user := r.env.session("second", "correct horse battery")
	r.registerWeb(user, newID(), newID()).must(http.StatusOK)
	if _, ok := r.do(http.MethodGet, "/v1/read/summary", nil, browser(user)).must(http.StatusOK).body["latest_listening"]; ok {
		t.Fatal("another account saw listening")
	}
}
