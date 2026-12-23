package mcpgateway

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// The API server of the tests that depend on how it behaves. It starts with the first of them,
// so the others, the attack test among them, run without it.
var api struct {
	once   sync.Once
	env    *envtest.Environment
	config *rest.Config
	kube   client.Client
	scheme *runtime.Scheme
	err    error
	spaces atomic.Int64
}

func TestMain(m *testing.M) {
	code := m.Run()
	if api.env != nil {
		if err := api.env.Stop(); err != nil {
			code = 1
		}
	}
	os.Exit(code)
}

// namespace starts the API server and returns a namespace of its own for the test.
func namespace(t *testing.T) string {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set: use mise run test")
	}
	api.once.Do(func() {
		api.scheme = runtime.NewScheme()
		api.err = errors.Join(clientgoscheme.AddToScheme(api.scheme), v1alpha1.AddToScheme(api.scheme))
		if api.err != nil {
			return
		}
		env := &envtest.Environment{CRDDirectoryPaths: []string{"../../config/crd"}, ErrorIfCRDPathMissing: true}
		if api.config, api.err = env.Start(); api.err != nil {
			return
		}
		api.env = env
		api.kube, api.err = client.New(api.config, client.Options{Scheme: api.scheme})
	})
	if api.err != nil {
		t.Fatal(api.err)
	}
	name := "test-" + strconv.FormatInt(api.spaces.Add(1), 10)
	create(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
	return name
}

func create(t *testing.T, objects ...client.Object) {
	t.Helper()
	for _, o := range objects {
		if err := api.kube.Create(context.Background(), o); err != nil {
			t.Fatal(err)
		}
	}
}

// serve runs a server and returns a transport that reaches it, and others, by host name.
func serve(t *testing.T, hosts map[string]http.HandlerFunc) *http.Transport {
	t.Helper()
	addresses := map[string]string{}
	for host, handler := range hosts {
		s := httptest.NewServer(handler)
		t.Cleanup(s.Close)
		addresses[host] = s.Listener.Addr().String()
	}
	return &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if err != nil || addresses[host] == "" {
			return nil, errors.New("no such host: " + address)
		}
		return (&net.Dialer{}).DialContext(ctx, network, addresses[host])
	}}
}

func reply(w http.ResponseWriter, contentType, body string) {
	w.Header().Set("Content-Type", contentType)
	_, _ = io.WriteString(w, body)
}

// clock is the time of the logins, moved by hand.
type clock struct{ offset atomic.Int64 }

func (c *clock) now() time.Time          { return time.Now().Add(time.Duration(c.offset.Load())) }
func (c *clock) advance(d time.Duration) { c.offset.Add(int64(d)) }
