package mcpgateway

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"

	"golang.org/x/net/dns/dnsmessage"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// resolveTo makes every name resolve to ip for the test.
func resolveTo(t *testing.T, ip [4]byte) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	old := net.DefaultResolver
	t.Cleanup(func() {
		net.DefaultResolver = old
		_ = pc.Close()
	})
	go func() {
		b := make([]byte, 1500)
		for {
			n, from, err := pc.ReadFrom(b)
			if err != nil {
				return
			}
			var m dnsmessage.Message
			if m.Unpack(b[:n]) != nil {
				continue
			}
			m.Response, m.RecursionAvailable, m.Additionals = true, true, nil
			if q := m.Questions[0]; q.Type == dnsmessage.TypeA {
				header := dnsmessage.ResourceHeader{Name: q.Name, Type: q.Type, Class: q.Class, TTL: 1}
				m.Answers = []dnsmessage.Resource{{Header: header, Body: &dnsmessage.AResource{A: ip}}}
			}
			out, _ := m.Pack()
			_, _ = pc.WriteTo(out, from)
		}
	}()
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", pc.LocalAddr().String())
	}}
}

// A name that resolves to an inside address is not reached through the gateway's own transport.
func TestNameOfAnInsideAddress(t *testing.T) {
	resolveTo(t, [4]byte{127, 0, 0, 1})
	var reached atomic.Bool
	inside := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached.Store(true) }))
	defer inside.Close()
	_, port, _ := net.SplitHostPort(inside.Listener.Addr().String())
	g := New(Options{})
	defer g.Close()
	for _, host := range []string{"inside.example.com", "inside.tools.svc"} {
		_, err := discoverer(g).discover(context.Background(), &v1alpha1.AgentMcpServer{
			Spec: v1alpha1.McpServerSpec{URL: "http://" + host + ":" + port + "/mcp"},
		})
		if err == nil || reached.Load() {
			t.Errorf("%s: reached %v, %v", host, reached.Load(), err)
		}
	}
}

func TestCheckAddress(t *testing.T) {
	denied := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	for address, want := range map[string]struct{ external, service bool }{
		"93.184.216.34:443":       {true, true},
		"10.1.2.3:80":             {false, true},
		"[::ffff:10.1.2.3]:80":    {false, true},
		"127.0.0.1:80":            {},
		"[::1]:80":                {},
		"[::ffff:127.0.0.1]:80":   {},
		"169.254.169.254:80":      {},
		"[fe80::1%eth0]:80":       {},
		"[fd00:ec2::254]:80":      {},
		"0.0.0.0:80":              {},
		"224.0.0.1:80":            {},
		"[ff05::1]:80":            {},
		"[fd20:ce::254]:80":       {},
		"0.1.2.3:80":              {},
		"[::127.0.0.1]:80":        {},
		"[64:ff9b::a9fe:a9fe]:80": {},
		"[64:ff9b::a01:203]:80":   {false, true},
	} {
		if got := checkAddress(address, false, denied) == nil; got != want.external {
			t.Errorf("%s as a name: allowed %v", address, got)
		}
		if got := checkAddress(address, true, denied) == nil; got != want.service {
			t.Errorf("%s as a Service: allowed %v", address, got)
		}
	}
}
