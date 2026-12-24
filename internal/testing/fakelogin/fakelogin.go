// Package fakelogin is an OIDC login server for tests: discovery, keys, and a token endpoint
// for client credentials.
package fakelogin

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	jose "github.com/go-jose/go-jose/v4"
)

// Server is one login server with one signing key at a time.
type Server struct {
	audience string
	http     *httptest.Server

	mu      sync.Mutex
	key     *rsa.PrivateKey
	number  int
	fetches int
	down    bool
	keys    string
	extra   []json.RawMessage
}

// New starts a login server whose tokens are for audience.
func New(audience string) *Server {
	s := &Server{audience: audience}
	s.Rotate()
	s.http = httptest.NewServer(s.Handler())
	return s
}

// Issuer is the address of the server.
func (s *Server) Issuer() string { return s.http.URL }

// Close stops the server.
func (s *Server) Close() { s.http.Close() }

// Handler serves the endpoints, to serve them under another name too.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, map[string]any{
			"issuer":                                s.Issuer(),
			"authorization_endpoint":                s.Issuer() + "/authorize",
			"token_endpoint":                        s.Issuer() + "/token",
			"jwks_uri":                              s.Issuer() + "/keys",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.keys != "" {
			_, _ = w.Write([]byte(s.keys))
			return
		}
		keys := []any{jose.JSONWebKey{Key: &s.key.PublicKey, KeyID: s.keyID(), Algorithm: string(jose.RS256), Use: "sig"}}
		for _, extra := range s.extra {
			keys = append(keys, extra)
		}
		reply(w, map[string]any{"keys": keys})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		client, secret, ok := r.BasicAuth()
		if !ok {
			client, secret = r.PostFormValue("client_id"), r.PostFormValue("client_secret")
		}
		if r.PostFormValue("grant_type") != "client_credentials" || client == "" || secret == "" {
			http.Error(w, "client credentials only", http.StatusBadRequest)
			return
		}
		reply(w, map[string]any{
			"access_token": s.Token(map[string]any{"sub": client, "azp": client}),
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		if r.URL.Path == "/keys" {
			s.fetches++
		}
		down := s.down
		s.mu.Unlock()
		if down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// Token is a signed token; claims win over iss, aud, sub, azp and exp, and a nil one removes.
func (s *Server) Token(claims map[string]any) string {
	all := map[string]any{
		"iss": s.Issuer(), "aud": s.audience, "sub": "agent", "azp": "agent-client",
		"exp": time.Now().Add(time.Hour).Unix(),
	}
	maps.Copy(all, claims)
	maps.DeleteFunc(all, func(_ string, v any) bool { return v == nil })
	payload, err := json.Marshal(all)
	if err != nil {
		panic(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	signer, err := jose.NewSigner(jose.SigningKey{
		Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: s.key, KeyID: s.keyID()},
	}, nil)
	if err != nil {
		panic(err)
	}
	signed, err := signer.Sign(payload)
	if err != nil {
		panic(err)
	}
	token, err := signed.CompactSerialize()
	if err != nil {
		panic(err)
	}
	return token
}

// Rotate takes a new key; the old one is gone from the key set.
func (s *Server) Rotate() {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.key = key
	s.number++
}

// KeyFetches counts the requests for the key set, refused ones too.
func (s *Server) KeyFetches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fetches
}

// SetDown makes every endpoint answer 503.
func (s *Server) SetDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

// SetKeys makes the key endpoint answer body; empty gives the key set again.
func (s *Server) SetKeys(body string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = body
}

// AddKey puts a key into the key set as it is.
func (s *Server) AddKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.extra = append(s.extra, json.RawMessage(key))
}

func (s *Server) keyID() string { return fmt.Sprintf("key-%d", s.number) }

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
