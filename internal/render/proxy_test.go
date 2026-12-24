package render_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
)

// docker runs one docker command and returns what it printed.
func docker(ctx context.Context, stdin []byte, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdin = bytes.NewReader(stdin)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker %s: %w: %s", args[0], err, out)
	}
	return string(out), nil
}

func mustDocker(ctx context.Context, t *testing.T, args ...string) string {
	t.Helper()
	out, err := docker(ctx, nil, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// startContainer creates a container, lays the files in and starts it. The files go through the
// API, not a mount, so this also works where the test itself runs in a container.
func startContainer(ctx context.Context, t *testing.T, name string, files map[string][]byte, create ...string) {
	t.Helper()
	var archive bytes.Buffer
	w := tar.NewWriter(&archive)
	for path, data := range files {
		if err := w.WriteHeader(&tar.Header{Name: strings.TrimPrefix(path, "/"), Mode: 0o755, Size: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Registered first: a create that was cut short may still have made the container.
	t.Cleanup(func() { _, _ = docker(context.Background(), nil, "rm", "-f", "-v", name) })
	mustDocker(ctx, t, append([]string{"create", "--platform", "linux/amd64", "--name", name}, create...)...)
	if _, err := docker(ctx, archive.Bytes(), "cp", "-", name+":/"); err != nil {
		t.Fatal(err)
	}
	mustDocker(ctx, t, "start", name)
}

// waitFor polls until ok, and shows the log of the container if it never is.
func waitFor(ctx context.Context, t *testing.T, name string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); !ok(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			logs, _ := docker(ctx, nil, "logs", name)
			t.Fatalf("%s is not ready: %s", name, logs)
		}
	}
}

// serverCert is the certificate of the stand-in for the login hosts, which the proxy trusts.
func serverCert(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"api.anthropic.com"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private})
}

// TestLoginsThroughTheProxy sends what Claude Code would send through the pinned proxy with the
// files of a run, and looks at what arrives.
func TestLoginsThroughTheProxy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	if _, err := docker(ctx, nil, "info"); err != nil {
		if os.Getenv("CI") != "" {
			t.Fatalf("the proxy test needs Docker: %v", err)
		}
		t.Skipf("the proxy test needs Docker: %v", err)
	}
	binary := filepath.Join(t.TempDir(), "fakeanthropic")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "../testing/fakeanthropic")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH=amd64")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	fake, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	certPEM, keyPEM := serverCert(t)

	network := fmt.Sprintf("aaso-proxy-%d-%d", os.Getpid(), time.Now().UnixNano())
	mustDocker(ctx, t, "network", "create", network)
	t.Cleanup(func() {
		if _, err := docker(context.Background(), nil, "network", "rm", network); err != nil {
			t.Error(err)
		}
	})
	server := network + "-server"
	// timeout stops the containers even if the test binary dies without cleanup.
	startContainer(ctx, t, server, map[string][]byte{"/fakeanthropic": fake, "/server.crt": certPEM, "/server.key": keyPEM},
		"--network", network, "--network-alias", "api.anthropic.com", "--network-alias", "llm.ai.svc",
		"--entrypoint", "timeout", render.DefaultProxyImage, "900", "/fakeanthropic", "serve", "/server.crt", "/server.key")
	waitFor(ctx, t, server, func() bool {
		logs, _ := docker(ctx, nil, "logs", server)
		return strings.Contains(logs, "listening")
	})

	const credential = "made-up-credential"
	withKey := func(url, header string) v1alpha1.AgentAuthSpec {
		return endpoint(v1alpha1.AuthEndpoint{URL: url, Header: header, SecretKeyRef: &loginKey})
	}
	for i, c := range []struct {
		name string
		auth v1alpha1.AgentAuthSpec
		path string
		// header and value are what arrives; the other of Authorization and x-api-key does not.
		header, value string
	}{
		{"subscription", logins()["subscription"].auth, "/v1/messages", "Authorization", "Bearer " + credential},
		{"api key", logins()["api key"].auth, "/v1/messages", "X-Api-Key", credential},
		{"endpoint with a bearer token and a path", withKey("http://llm.ai.svc:4000/anthropic/", "Authorization"),
			"/anthropic/v1/messages", "Authorization", "Bearer " + credential},
		{"endpoint with an API key", withKey("http://llm.ai.svc:4000", "x-api-key"), "/v1/messages", "X-Api-Key", credential},
		{"endpoint without a Secret", endpoint(v1alpha1.AuthEndpoint{URL: "http://llm.ai.svc:4000", Header: "x-api-key"}),
			"/v1/messages", "X-Api-Key", standIn},
	} {
		t.Run(c.name, func(t *testing.T) {
			out := mustRender(t, inCluster(withAuth(c.auth)))
			spec := out.Job.Spec.Template.Spec
			proxy := spec.InitContainers[0]
			files := map[string][]byte{
				"/fakeanthropic":            fake,
				"/server.crt":               certPEM,
				"/etc/iron-proxy/iron.yaml": []byte(out.ProxyConfig.Data["iron.yaml"]),
				"/ca/ca.crt":                out.CASecret.Data["ca.crt"],
				"/ca/ca.key":                out.CASecret.Data["ca.key"],
				"/etc/aaso-ca/ca.crt":       []byte(out.CACert.Data["ca.crt"]),
			}
			if c.value != standIn {
				files["/creds/cred-0/token"] = []byte(credential)
			}
			name := network + "-proxy-" + strconv.Itoa(i)
			startContainer(ctx, t, name, files, append([]string{"--network", network, "-e", "SSL_CERT_FILE=/server.crt",
				"--entrypoint", "timeout", proxy.Image, "600", "iron-proxy"}, proxy.Args...)...)
			probe := proxy.StartupProbe.Exec.Command
			waitFor(ctx, t, name, func() bool {
				_, err := docker(ctx, nil, append([]string{"exec", name}, probe...)...)
				return err == nil
			})

			// send runs beside the proxy with the environment of the agent container.
			send := func(args ...string) (int, []byte) {
				t.Helper()
				run := []string{"exec"}
				for _, e := range spec.Containers[0].Env {
					run = append(run, "-e", e.Name+"="+strings.ReplaceAll(e.Value, "$$", "$"))
				}
				printed := mustDocker(ctx, t, slices.Concat(run, []string{name, "/fakeanthropic", "send"}, args)...)
				status, body, _ := strings.Cut(printed, "\n")
				code, err := strconv.Atoi(status)
				if err != nil {
					t.Fatalf("send: %s", printed)
				}
				return code, []byte(body)
			}
			code, body := send()
			var seen struct {
				Path    string              `json:"path"`
				Headers map[string][]string `json:"headers"`
			}
			if err := json.Unmarshal(body, &seen); err != nil || code != 200 {
				logs, _ := docker(ctx, nil, "logs", name)
				t.Fatalf("%d %s\n%s", code, body, logs)
			}
			t.Logf("the server saw %s %v", seen.Path, seen.Headers)
			if seen.Path != c.path {
				t.Errorf("path %s, want %s", seen.Path, c.path)
			}
			for _, h := range []string{"Authorization", "X-Api-Key"} {
				var want []string
				if h == c.header {
					want = []string{c.value}
				}
				same(t, h, seen.Headers[h], want)
			}
			if c.value == standIn {
				return
			}
			for h, values := range seen.Headers {
				if strings.Contains(strings.Join(values, " "), standIn) {
					t.Errorf("the placeholder arrives in %s", h)
				}
			}
			if code, body := send("/v1/other"); code != 403 {
				t.Errorf("another path: %d %s", code, body)
			}
		})
	}
}
