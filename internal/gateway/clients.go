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
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// LabelGatewayToken marks a Secret as a gateway client: its key "token"
	// is a bearer token the gateway accepts.
	LabelGatewayToken = "ai.roundtable.io/gateway-token"
	// AnnotationCallerName names the client of a gateway-token Secret (the
	// caller recorded for its requests). Default: the Secret's name.
	AnnotationCallerName = "ai.roundtable.io/caller-name"
	// AnnotationTables limits a gateway-token Secret to named RoundTables:
	// "t1,ns/t2", the same as a token-file line's tables=. Absent means
	// unrestricted.
	AnnotationTables = "ai.roundtable.io/tables"
	// clientTokenKey is the Secret key holding a client's token.
	clientTokenKey = "token"

	// Event reasons on a gateway-token Secret.
	reasonClientInvalid   = "InvalidGatewayClient"
	reasonClientDuplicate = "DuplicateGatewayToken"
)

// ClientSecrets holds the gateway clients defined as Secrets labelled
// ai.roundtable.io/gateway-token: "true". An informer feeds it through Upsert
// and Delete, so a created, changed or deleted Secret takes effect as soon as
// the watch delivers it. A malformed Secret is skipped and reported as a
// Warning event on it; the other clients keep working.
type ClientSecrets struct {
	// Recorder reports malformed and duplicate Secrets. nil records nothing.
	Recorder record.EventRecorder
	// Log records skipped Secrets.
	Log logr.Logger
	// inFile reports whether a token hash is also in the token file; set by
	// TokenAuth.UseClientSecrets.
	inFile func([32]byte) bool

	mu      sync.RWMutex
	clients map[types.NamespacedName]staticToken
}

// NewClientSecrets returns an empty set of Secret clients.
func NewClientSecrets(rec record.EventRecorder, log logr.Logger) *ClientSecrets {
	return &ClientSecrets{Recorder: rec, Log: log, clients: map[types.NamespacedName]staticToken{}}
}

// parseClientSecret reads the client a labelled Secret defines.
func parseClientSecret(sec *corev1.Secret) (staticToken, error) {
	tok := strings.TrimSpace(string(sec.Data[clientTokenKey]))
	if tok == "" {
		return staticToken{}, fmt.Errorf("key %q holds no token", clientTokenKey)
	}
	if strings.ContainsFunc(tok, func(r rune) bool { return r <= ' ' || r == 0x7f }) {
		return staticToken{}, fmt.Errorf("key %q holds whitespace or control characters", clientTokenKey)
	}
	if len(tok) < minTokenLength {
		return staticToken{}, fmt.Errorf("key %q must hold at least %d characters", clientTokenKey, minTokenLength)
	}
	name := sec.Name
	if v, ok := sec.Annotations[AnnotationCallerName]; ok {
		name = strings.TrimSpace(v)
	}
	if !tokenNameRE.MatchString(name) {
		return staticToken{}, fmt.Errorf("caller name %q: names are letters, digits, '.', '_' and '-' (at most 63); "+
			"set the %s annotation", name, AnnotationCallerName)
	}
	t := staticToken{hash: sha256.Sum256([]byte(tok)), name: name}
	if v, ok := sec.Annotations[AnnotationTables]; ok {
		tables, err := parseTableGrants(strings.TrimSpace(v))
		if err != nil {
			return staticToken{}, fmt.Errorf("annotation %s: %v", AnnotationTables, err)
		}
		t.grants = &TableGrants{Tables: tables}
	}
	return t, nil
}

// Upsert adds or replaces the client of sec. A Secret without the label, or
// a malformed one, is (or stays) no client.
func (c *ClientSecrets) Upsert(sec *corev1.Secret) {
	key := types.NamespacedName{Namespace: sec.Namespace, Name: sec.Name}
	if sec.Labels[LabelGatewayToken] != labelTrue {
		c.Delete(key)
		return
	}
	t, err := parseClientSecret(sec)
	if err != nil {
		c.Delete(key)
		c.Log.Info("Skipped gateway client Secret", "secret", key.String(), "reason", err.Error())
		c.event(sec, reasonClientInvalid, "Not used as a gateway client: "+err.Error())
		return
	}
	c.mu.Lock()
	var dup []string
	for k, o := range c.clients {
		if k != key && o.hash == t.hash {
			dup = append(dup, k.String())
		}
	}
	c.clients[key] = t
	inFile := c.inFile
	c.mu.Unlock()
	if inFile != nil && inFile(t.hash) {
		c.Log.Info("Gateway client Secret repeats a token-file token; it is refused", "secret", key.String())
		c.event(sec, reasonClientDuplicate,
			"The token is also in the gateway's token file; the gateway refuses it until each client has its own")
	}
	if len(dup) > 0 {
		slices.Sort(dup)
		c.Log.Info("Gateway client Secrets share a token; it is refused", "secret", key.String(), "others", dup)
		c.event(sec, reasonClientDuplicate,
			"The token is also in Secret "+strings.Join(dup, ", ")+"; the gateway refuses it until each client has its own")
	}
}

// Delete removes the client of the Secret key, if any.
func (c *ClientSecrets) Delete(key types.NamespacedName) {
	c.mu.Lock()
	delete(c.clients, key)
	c.mu.Unlock()
}

// snapshot returns the current clients, keyed by Secret.
func (c *ClientSecrets) snapshot() map[types.NamespacedName]staticToken {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return maps.Clone(c.clients)
}

func (c *ClientSecrets) event(sec *corev1.Secret, reason, msg string) {
	if c.Recorder != nil {
		// event-reasons: InvalidGatewayClient DuplicateGatewayToken
		c.Recorder.Event(sec, corev1.EventTypeWarning, reason, msg)
	}
}

// WatchClientSecrets starts an informer on the Secrets labelled
// ai.roundtable.io/gateway-token: "true" in namespaces (nil or "*" for every
// namespace) that keeps c current, and waits for its first sync. Only the
// labelled Secrets are listed and cached. It stops when ctx is done.
func WatchClientSecrets(ctx context.Context, cfg *rest.Config, scheme *runtime.Scheme, namespaces []string, c *ClientSecrets) error {
	opts := cache.Options{
		Scheme: scheme,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Secret{}: {Label: labels.SelectorFromSet(labels.Set{LabelGatewayToken: labelTrue})},
		},
	}
	if len(namespaces) > 0 && !slices.Contains(namespaces, "*") {
		opts.DefaultNamespaces = map[string]cache.Config{}
		for _, ns := range namespaces {
			opts.DefaultNamespaces[ns] = cache.Config{}
		}
	}
	ca, err := cache.New(cfg, opts)
	if err != nil {
		return fmt.Errorf("gateway client Secrets: %w", err)
	}
	inf, err := ca.GetInformer(ctx, &corev1.Secret{})
	if err != nil {
		return fmt.Errorf("gateway client Secrets: %w", err)
	}
	if _, err := inf.AddEventHandler(clientSecretHandler(c)); err != nil {
		return fmt.Errorf("gateway client Secrets: %w", err)
	}
	go func() {
		if err := ca.Start(ctx); err != nil {
			c.Log.Error(err, "Gateway client Secret informer stopped")
		}
	}()
	if !ca.WaitForCacheSync(ctx) {
		return errors.New("gateway client Secrets: informer did not sync")
	}
	return nil
}

// clientSecretHandler feeds informer events into c.
func clientSecretHandler(c *ClientSecrets) toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if sec, ok := obj.(*corev1.Secret); ok {
				c.Upsert(sec)
			}
		},
		UpdateFunc: func(_, obj any) {
			if sec, ok := obj.(*corev1.Secret); ok {
				c.Upsert(sec)
			}
		},
		DeleteFunc: func(obj any) {
			if d, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				// The watch missed the delete; the key still names the Secret.
				if ns, name, err := toolscache.SplitMetaNamespaceKey(d.Key); err == nil {
					c.Delete(types.NamespacedName{Namespace: ns, Name: name})
				}
				return
			}
			if sec, ok := obj.(*corev1.Secret); ok {
				c.Delete(types.NamespacedName{Namespace: sec.Namespace, Name: sec.Name})
			}
		},
	}
}
