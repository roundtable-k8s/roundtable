package gateway

import (
	"net/http"
	"testing"

	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

func putCard(t *testing.T, e *env, knight string) {
	t.Helper()
	store, err := natspkg.NewCardStore(e.nc, "cards_gw_test")
	if err != nil {
		t.Fatal(err)
	}
	card := &natspkg.AgentCard{
		SchemaVersion: natspkg.CardSchemaVersion, Name: knight, Description: "Does " + knight,
		Skills:     []natspkg.AgentSkill{{ID: "triage", Name: "Triage", Description: "sorts"}, {ID: "fix"}},
		RoundTable: natspkg.CardMeta{Table: "dev", Knight: knight, Tools: []string{"bash"}},
	}
	if err := store.Put(natspkg.CardKey("dev", knight), card); err != nil {
		t.Fatal(err)
	}
}

func TestGetKnightAndListCards(t *testing.T) {
	t.Parallel()
	e := newEnv(t, Options{})
	e.svc.Cards = &LazyCards{NC: e.nc, Bucket: "cards_gw_test"}

	// Bucket missing: both still work, without cards.
	resp, body := e.do(t, "GET", "/v1/knights/sleepy", testToken, nil)
	if resp.StatusCode != http.StatusOK || body["card"] != nil || body["name"] != "sleepy" {
		t.Fatalf("no bucket: %d %v", resp.StatusCode, body)
	}
	resp, body = e.do(t, "GET", "/v1/knights", testToken, nil)
	if resp.StatusCode != http.StatusOK || len(body["knights"].([]any)) != 3 {
		t.Fatalf("list without bucket: %d %v", resp.StatusCode, body)
	}

	putCard(t, e, "sleepy")
	putCard(t, e, "operator")

	// A suspended knight's card is served and nothing is published.
	e.knight.mu.Lock()
	before := e.knight.count
	e.knight.mu.Unlock()
	resp, body = e.do(t, "GET", "/v1/knights/sleepy", testToken, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d: %v", resp.StatusCode, body)
	}
	card, _ := body["card"].(map[string]any)
	if card == nil || card["description"] != "Does sleepy" || body["description"] != "Does sleepy" || body["suspended"] != true {
		t.Fatalf("get_knight = %v", body)
	}
	e.knight.mu.Lock()
	got := e.knight.count
	e.knight.mu.Unlock()
	if got != before {
		t.Fatalf("a task was published: %d -> %d", before, got)
	}

	// A knight without a card: card null.
	resp, body = e.do(t, "GET", "/v1/knights/reviewer", testToken, nil)
	if v, ok := body["card"]; resp.StatusCode != http.StatusOK || !ok || v != nil {
		t.Fatalf("no card: %d %v", resp.StatusCode, body)
	}
	if resp, _ = e.do(t, "GET", "/v1/knights/nobody", testToken, nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown knight: %d", resp.StatusCode)
	}

	// list_knights carries description and skill ids.
	_, body = e.do(t, "GET", "/v1/knights", testToken, nil)
	for _, k := range body["knights"].([]any) {
		m := k.(map[string]any)
		switch m["name"] {
		case "operator":
			sk, _ := m["skills"].([]any)
			if m["description"] != "Does operator" || len(sk) != 2 || sk[0] != "triage" {
				t.Fatalf("operator = %v", m)
			}
		case "reviewer":
			if m["description"] != nil || m["skills"] != nil {
				t.Fatalf("reviewer = %v", m)
			}
		}
	}
}
