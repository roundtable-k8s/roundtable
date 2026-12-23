package controller

import (
	"context"
	"net/http"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
)

// requestRecorder records every API request a client sends, so the test can
// tell a direct read from a cache-backed one (which lists and watches).
type requestRecorder struct {
	mu   sync.Mutex
	reqs []string
}

func (r *requestRecorder) wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		r.mu.Lock()
		r.reqs = append(r.reqs, req.Method+" "+req.URL.Path)
		r.mu.Unlock()
		return rt.RoundTrip(req)
	})
}

// secretRequests returns the recorded requests that touch Secrets.
func (r *requestRecorder) secretRequests() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, q := range r.reqs {
		if strings.Contains(q, "/secrets") {
			out = append(out, q)
		}
	}
	return out
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

var _ = Describe("Uncached Secret reads", func() {
	It("uses the bypass option for Secrets", func() {
		Expect(ManagerClientOptions().Cache.DisableFor).To(ContainElement(BeAssignableToTypeOf(&corev1.Secret{})))
	})

	It("reads tokens without a Secret informer and sees updates on the next read", func() {
		rec := &requestRecorder{}
		wrapped := rest.CopyConfig(cfg)
		wrapped.WrapTransport = rec.wrap

		c, err := cluster.New(wrapped, func(o *cluster.Options) {
			o.Scheme = scheme.Scheme
			o.Client = ManagerClientOptions()
		})
		Expect(err).NotTo(HaveOccurred())
		cctx, ccancel := context.WithCancel(context.Background())
		defer ccancel()
		go func() { defer GinkgoRecover(); _ = c.Start(cctx) }()

		sec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "uncached-token", Namespace: "default"},
			Data:       map[string][]byte{"token": []byte("v1")},
		}
		Expect(k8sClient.Create(cctx, sec)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(context.Background(), sec) })

		key := types.NamespacedName{Name: sec.Name, Namespace: sec.Namespace}
		got := &corev1.Secret{}
		Expect(c.GetClient().Get(cctx, key, got)).To(Succeed())
		Expect(string(got.Data["token"])).To(Equal("v1"))

		got.Data["token"] = []byte("v2")
		Expect(k8sClient.Update(cctx, got)).To(Succeed())

		// Immediately visible: a cached client would lag behind the update.
		again := &corev1.Secret{}
		Expect(c.GetClient().Get(cctx, key, again)).To(Succeed())
		Expect(string(again.Data["token"])).To(Equal("v2"))

		// Every Secret request from the client must be a single GET of the
		// named Secret. A Secret informer would show up as a LIST or WATCH
		// on the collection path.
		Expect(rec.secretRequests()).To(Equal([]string{
			"GET /api/v1/namespaces/default/secrets/uncached-token",
			"GET /api/v1/namespaces/default/secrets/uncached-token",
		}))
	})
})
