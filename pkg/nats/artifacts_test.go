package nats

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestTaskResultArtifactsRoundTrip(t *testing.T) {
	raw, err := os.ReadFile("contract/testdata/result.artifacts.json")
	if err != nil {
		t.Fatal(err)
	}
	var r TaskResult
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	if len(r.Artifacts) == 0 || r.Artifacts[0].Name == "" {
		t.Fatalf("artifacts not decoded: %+v", r.Artifacts)
	}
	out, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var back TaskResult
	if err := json.Unmarshal(out, &back); err != nil {
		t.Fatal(err)
	}
	if len(back.Artifacts) != len(r.Artifacts) || back.Artifacts[0] != r.Artifacts[0] {
		t.Fatalf("lost artifacts: %+v vs %+v", back.Artifacts, r.Artifacts)
	}
	var none TaskResult
	b, _ := json.Marshal(none)
	if strings.Contains(string(b), "artifacts") {
		t.Fatalf("empty artifacts must be omitted: %s", b)
	}
}
