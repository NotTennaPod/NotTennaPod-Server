package ops

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"sort"

	"github.com/NotTennaPod/NotTennaPod-Server/internal/contract"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/protocol"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/queue"
	"github.com/NotTennaPod/NotTennaPod-Server/internal/storage"
)

// The self-contained forms compaction writes before it deletes a body
// (PROTOCOL §17.3), and the checks that each gives what the body gives.

// ---- queue steps

// stepForm is what the replay's loader reads of a step's own body: a fact's
// payload and its receipt's position and sort values, or the decision it is
// with the members the loader reads.
func stepForm(row storage.QueueStepRow) (fact, receipt, decision []byte, err error) {
	switch {
	case row.FactType != "":
		if row.FactOutcome == "rejected" {
			return nil, nil, nil, nil // the loader reads nothing of it
		}
		obj, err := decodeObject(row.Fact)
		if err != nil {
			return nil, nil, nil, err
		}
		f := map[string]any{}
		if p, ok := obj["payload"]; ok {
			f["payload"] = p
		}
		if fact, err = contract.Canonical(f); err != nil {
			return nil, nil, nil, err
		}
		r := map[string]any{}
		if row.Receipt != nil {
			rc, err := decodeObject(row.Receipt)
			if err != nil {
				return nil, nil, nil, err
			}
			for _, k := range []string{"epoch", "seq", "index", "sort_values"} {
				if v, ok := rc[k]; ok {
					r[k] = v
				}
			}
		}
		if receipt, err = contract.Canonical(r); err != nil {
			return nil, nil, nil, err
		}
		return fact, receipt, nil, nil
	case row.NodeDecision != nil:
		d, err := decodeObject(row.NodeDecision)
		if err != nil {
			return nil, nil, nil, err
		}
		decision, err = contract.Canonical(decisionForm(d))
		return nil, nil, decision, err
	}
	return nil, nil, nil, nil
}

// decisionForm is the members of a decision the loader reads: its identity
// and rank, its inputs and its result; an import.episode keeps only the
// members of its result that place it in the import's queue.
func decisionForm(d map[string]any) map[string]any {
	out := map[string]any{}
	for _, k := range []string{"decision_id", "decision_type", "subject", "epoch", "seq", "index", "inputs", "result"} {
		if v, ok := d[k]; ok {
			out[k] = v
		}
	}
	if t, _ := str(d, "decision_type"); t == "import.episode" {
		inputs, _ := object(d["inputs"])
		in := map[string]any{}
		if v, ok := inputs["import_id"]; ok {
			in["import_id"] = v
		}
		out["inputs"] = in
		result, _ := object(d["result"])
		res := map[string]any{}
		for _, k := range []string{"queue_index", "queue_key", "episode_id", "generation_id", "occurrence", "position_id", "values"} {
			if v, ok := result[k]; ok {
				res[k] = v
			}
		}
		if list, ok := result["rows"].([]any); ok {
			rows := make([]any, 0, len(list))
			for _, x := range list {
				row, _ := object(x)
				r := map[string]any{}
				for _, k := range []string{"queue_index", "occurrence"} {
					if v, ok := row[k]; ok {
						r[k] = v
					}
				}
				rows = append(rows, r)
			}
			res["rows"] = rows
		}
		out["result"] = res
	}
	return out
}

// importSummary is what an import manifest's queue step reads of its
// import's decisions (rows: the account's import.podcast and import.episode
// decisions, in rank order): the counts of its import.podcast and
// import.episode decisions and the forms of its queued episodes, in
// decision order. full is the same summary with the queued episodes'
// whole decisions, which loads as the decisions themselves do; podcasts and
// episodes count the rows of each type.
func importSummary(rows []storage.DecisionRow, importID string) (form, full []byte, podcasts, episodes int64, err error) {
	var pods, eps int64
	forms, wholes := []any{}, []any{}
	for _, row := range rows {
		if row.DecisionType == "import.podcast" {
			podcasts++
		} else {
			episodes++
		}
		if row.Decision == nil {
			return nil, nil, 0, 0, fmt.Errorf("ops: summarizing import %s: %w", importID, storage.ErrCompacted)
		}
		x, err := decodeObject(row.Decision)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		_, in, result := decisionParts(x)
		if id, _ := str(in, "import_id"); id != importID {
			continue
		}
		if row.DecisionType == "import.podcast" {
			pods++
			continue
		}
		eps++
		_, ok := integer(result["queue_index"])
		if _, queued := result["queue_key"]; ok && queued {
			forms = append(forms, decisionForm(x))
			wholes = append(wholes, x)
		}
	}
	if form, err = contract.Canonical(map[string]any{"podcasts": pods, "episodes": eps, "members": forms}); err != nil {
		return nil, nil, 0, 0, err
	}
	if full, err = contract.Canonical(map[string]any{"podcasts": pods, "episodes": eps, "members": wholes}); err != nil {
		return nil, nil, 0, 0, err
	}
	return form, full, podcasts, episodes, nil
}

// loadImportSummary is loadImports for one import from its summary.
func (l *stepLoader) loadImportSummary(importID string, summary []byte) error {
	s, err := decodeObject(summary)
	if err != nil {
		return err
	}
	if l.importCounts == nil {
		l.importCounts = map[string]importCount{}
	}
	p, _ := integer(s["podcasts"])
	e, _ := integer(s["episodes"])
	l.importCounts[importID] = importCount{podcasts: p, episodes: e}
	var members []importMember
	list, _ := s["members"].([]any)
	for _, x := range list {
		d, _ := object(x)
		did, _, result := decisionParts(d)
		m, queued, err := l.importMemberOf(did, d, result)
		if err != nil {
			return err
		}
		if queued {
			members = append(members, m)
		}
	}
	l.imports[importID] = members
	return nil
}

// loadOne loads one step as the replay's loader does, with a fresh loader.
func loadOne(c *protocol.ApplyContext, row storage.QueueStepRow) (*queue.Step, []string, error) {
	v := newView(c)
	l := &stepLoader{c: c, v: v, imports: map[string][]importMember{}, byRef: map[refKey]queue.Entry{}, byDecision: map[[2]string]queue.Entry{}}
	st, err := l.step(row)
	if err == nil && v.err != nil {
		err = v.err
	}
	return st, l.deferred, err
}

// checkStepForm reports whether a step loads the same from its forms as
// from its bodies (PROTOCOL §17.4 step 2's row check).
func checkStepForm(c *protocol.ApplyContext, body, form storage.QueueStepRow) error {
	want, wantDeferred, err := loadOne(c, body)
	if err != nil {
		return err
	}
	got, gotDeferred, err := loadOne(c, form)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(want, got) || !reflect.DeepEqual(wantDeferred, gotDeferred) {
		return errFormMismatch
	}
	return nil
}

var errFormMismatch = errors.New("ops: a compact form does not give what its body gives")

// ---- catalog observations without media

// noMediaItems is every item an observation body (a catalog.observe fact's,
// a catalog.refresh decision's) names without media, by the episode ID the
// item named; nil for any other body. observedWithoutMedia's body path reads
// the same.
func noMediaItems(fact, decision []byte, factType, outcome string) ([]string, error) {
	var items []any
	switch {
	case fact != nil:
		if factType != "catalog.observe" || outcome == "rejected" {
			return nil, nil
		}
		v, err := contract.DecodeJSON(fact)
		if err != nil {
			return nil, err
		}
		f, _ := object(v)
		payload, _ := object(f["payload"])
		items, _ = payload["items"].([]any)
	case decision != nil:
		v, err := contract.DecodeJSON(decision)
		if err != nil {
			return nil, err
		}
		d, _ := object(v)
		if d["decision_type"] != "catalog.refresh" {
			return nil, nil
		}
		result, _ := object(d["result"])
		items, _ = result["items"].([]any)
	}
	seen := map[string]bool{}
	var out []string
	for _, x := range items {
		it, _ := object(x)
		id, _ := str(it, "episode_id")
		if e, ok := object(it["episode"]); ok {
			id, _ = str(e, "episode_id")
		}
		if id == "" {
			continue
		}
		if fields, ok := object(it["fields"]); ok && fields["media"] == nil && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out, nil
}

// sameBytes compares two optional forms.
func sameBytes(a, b []byte) bool { return (a == nil) == (b == nil) && bytes.Equal(a, b) }
