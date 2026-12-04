/*
Copyright 2026 dapperdivers.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package gateway

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
)

const (
	fileToken   = "file-token-0123456789"
	clientToken = "client-token-0123456789"
)

// clientAuth returns a TokenAuth over a token file holding fileLines, with
// Secret clients recorded to a fake recorder.
func clientAuth(t *testing.T, fileLines ...string) (*TokenAuth, *ClientSecrets, *record.FakeRecorder) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(strings.Join(fileLines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := NewTokenAuth(path, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	rec := record.NewFakeRecorder(10)
	c := NewClientSecrets(rec, logr.Discard())
	a.UseClientSecrets(c)
	return a, c, rec
}

func clientSecret(name string, token string, annotations map[string]string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "roundtable",
			Name:        name,
			Labels:      map[string]string{LabelGatewayToken: "true"},
			Annotations: annotations,
		},
		Data: map[string][]byte{"token": []byte(token)},
	}
}

func authAs(t *testing.T, a *TokenAuth, tok string) (Caller, bool) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/v1/knights", nil)
	c, err := a.authenticate(r, tok)
	return c, err == nil
}

func events(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func TestClientSecretAuthenticatesWithGrants(t *testing.T) {
	t.Parallel()
	a, c, rec := clientAuth(t, fileToken)
	c.Upsert(clientSecret("ci-bot", clientToken+"\n", map[string]string{AnnotationTables: "personal,work/dev"}))

	caller, ok := authAs(t, a, clientToken)
	if !ok {
		t.Fatal("labelled Secret's token refused")
	}
	if caller.Kind != CallerToken || caller.Name != "ci-bot" {
		t.Fatalf("caller = %+v, want token ci-bot", caller)
	}
	if caller.Grants == nil || !slices.Equal(caller.Grants.Tables, []string{"personal", "work/dev"}) {
		t.Fatalf("grants = %+v, want personal, work/dev", caller.Grants)
	}
	if ev := events(rec); len(ev) != 0 {
		t.Fatalf("unexpected events %v", ev)
	}

	// The caller-name annotation renames the client; no tables is unrestricted.
	c.Upsert(clientSecret("ci-bot", clientToken, map[string]string{AnnotationCallerName: "ci"}))
	caller, ok = authAs(t, a, clientToken)
	if !ok || caller.Name != "ci" || caller.Grants != nil {
		t.Fatalf("caller = %+v ok=%v, want unrestricted ci", caller, ok)
	}

	// The file keeps working.
	if caller, ok := authAs(t, a, fileToken); !ok || caller.Name != defaultTokenName {
		t.Fatalf("file token: caller = %+v ok=%v", caller, ok)
	}
}

func TestClientSecretUnlabelledIgnored(t *testing.T) {
	t.Parallel()
	a, c, _ := clientAuth(t, fileToken)
	sec := clientSecret("plain", clientToken, nil)
	sec.Labels = nil
	c.Upsert(sec)
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("unlabelled Secret's token accepted")
	}

	// Removing the label from a client revokes it.
	c.Upsert(clientSecret("plain", clientToken, nil))
	if _, ok := authAs(t, a, clientToken); !ok {
		t.Fatal("labelled Secret's token refused")
	}
	sec.Labels = map[string]string{LabelGatewayToken: "false"}
	c.Upsert(sec)
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("token still accepted after the label was removed")
	}
}

func TestClientSecretDeleteRevokes(t *testing.T) {
	t.Parallel()
	a, c, _ := clientAuth(t, fileToken)
	h := clientSecretHandler(c)
	sec := clientSecret("ci-bot", clientToken, nil)
	h.OnAdd(sec, false)
	if _, ok := authAs(t, a, clientToken); !ok {
		t.Fatal("token refused after add")
	}
	h.OnDelete(sec)
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("token accepted after delete")
	}

	// A delete the watch missed arrives as DeletedFinalStateUnknown.
	h.OnAdd(sec, false)
	h.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "roundtable/ci-bot"})
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("token accepted after a missed delete")
	}

	// Rotation: a changed value replaces the old one.
	h.OnAdd(sec, false)
	rotated := sec.DeepCopy()
	rotated.Data["token"] = []byte("rotated-token-0123456789")
	h.OnUpdate(sec, rotated)
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("old token accepted after update")
	}
	if _, ok := authAs(t, a, "rotated-token-0123456789"); !ok {
		t.Fatal("new token refused after update")
	}
}

func TestClientSecretMalformedSkippedWithEvent(t *testing.T) {
	t.Parallel()
	cases := map[string]*corev1.Secret{
		"bad tables":      clientSecret("ci-bot", clientToken, map[string]string{AnnotationTables: "Not_A_Table"}),
		"empty tables":    clientSecret("ci-bot", clientToken, map[string]string{AnnotationTables: ""}),
		"short token":     clientSecret("ci-bot", "short", nil),
		"no token":        clientSecret("ci-bot", "", nil),
		"spaced token":    clientSecret("ci-bot", "client token 0123456789", nil),
		"bad caller name": clientSecret("ci-bot", clientToken, map[string]string{AnnotationCallerName: "ns/bot"}),
		"bad secret name": clientSecret(strings.Repeat("a", 64), clientToken, nil),
	}
	for name, sec := range cases {
		t.Run(name, func(t *testing.T) {
			a, c, rec := clientAuth(t, fileToken)
			c.Upsert(clientSecret("good", "good-token-0123456789", nil))
			c.Upsert(sec)
			if _, ok := authAs(t, a, clientToken); ok {
				t.Fatal("malformed Secret's token accepted")
			}
			if _, ok := authAs(t, a, "good-token-0123456789"); !ok {
				t.Fatal("a malformed Secret broke the other clients")
			}
			if _, ok := authAs(t, a, fileToken); !ok {
				t.Fatal("a malformed Secret broke the token file")
			}
			ev := events(rec)
			if len(ev) != 1 || !strings.HasPrefix(ev[0], "Warning "+reasonClientInvalid) {
				t.Fatalf("events = %v, want one %s warning", ev, reasonClientInvalid)
			}
		})
	}

	// A good client that turns malformed stops authenticating.
	a, c, _ := clientAuth(t, fileToken)
	c.Upsert(clientSecret("ci-bot", clientToken, nil))
	c.Upsert(clientSecret("ci-bot", clientToken, map[string]string{AnnotationTables: "Bad!"}))
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("token accepted after its Secret turned malformed")
	}
}

func TestClientSecretDuplicateRefused(t *testing.T) {
	t.Parallel()
	// The same value in the file and a Secret: refused, the file's other
	// tokens keep working.
	a, c, rec := clientAuth(t, "ops "+clientToken, fileToken)
	c.Upsert(clientSecret("ci-bot", clientToken, nil))
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("token in both the file and a Secret accepted")
	}
	if _, ok := authAs(t, a, fileToken); !ok {
		t.Fatal("other file token refused")
	}
	if ev := events(rec); len(ev) != 1 || !strings.HasPrefix(ev[0], "Warning "+reasonClientDuplicate) {
		t.Fatalf("events = %v, want one %s warning", ev, reasonClientDuplicate)
	}

	// The same value in two Secrets: refused until one goes.
	a, c, rec = clientAuth(t, fileToken)
	c.Upsert(clientSecret("one", clientToken, nil))
	c.Upsert(clientSecret("two", clientToken, map[string]string{AnnotationTables: "personal"}))
	if _, ok := authAs(t, a, clientToken); ok {
		t.Fatal("token in two Secrets accepted")
	}
	if ev := events(rec); len(ev) != 1 || !strings.HasPrefix(ev[0], "Warning "+reasonClientDuplicate) {
		t.Fatalf("events = %v, want one %s warning", ev, reasonClientDuplicate)
	}
	c.Delete(types.NamespacedName{Namespace: "roundtable", Name: "one"})
	if caller, ok := authAs(t, a, clientToken); !ok || caller.Name != "two" {
		t.Fatalf("caller = %+v ok=%v, want two once the duplicate is gone", caller, ok)
	}
}

func TestTokenFileOnlyUnchanged(t *testing.T) {
	t.Parallel()
	// Without client Secrets, and with an empty set, the file decides alone.
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(fileToken+"\nops "+clientToken+" tables=personal\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	plain, err := NewTokenAuth(path, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	withClients, err := NewTokenAuth(path, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	withClients.UseClientSecrets(NewClientSecrets(nil, logr.Discard()))
	for _, a := range []*TokenAuth{plain, withClients} {
		if caller, ok := authAs(t, a, fileToken); !ok || caller.Name != defaultTokenName || caller.Grants != nil {
			t.Fatalf("file token: caller = %+v ok=%v", caller, ok)
		}
		if caller, ok := authAs(t, a, clientToken); !ok || caller.Name != "ops" || caller.Grants == nil {
			t.Fatalf("named file token: caller = %+v ok=%v", caller, ok)
		}
		if _, ok := authAs(t, a, "unknown-token-0123456789"); ok {
			t.Fatal("unknown token accepted")
		}
	}
}
