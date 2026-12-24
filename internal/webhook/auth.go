// Package webhook turns an event from outside into a prompt for a Session. What it reads comes
// from anyone who reaches the address, so no error of it quotes the event or a secret.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// Authorized says whether the request carries the login of the Webhook. Without auth every
// request does; with an empty secret none does.
func Authorized(a *v1alpha1.WebhookAuth, secret string, h http.Header, body []byte) bool {
	switch {
	case a == nil:
		return true
	case secret == "":
		return false
	case a.HMAC != nil:
		value := h.Get(headerName(a.HMAC, "X-Hub-Signature-256"))
		if rest, ok := cutPrefixFold(value, "sha256="); ok {
			value = rest
		}
		signature, err := hex.DecodeString(value)
		if err != nil {
			return false
		}
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		return hmac.Equal(signature, mac.Sum(nil))
	case a.Token != nil:
		name := headerName(a.Token, "Authorization")
		value := h.Get(name)
		if strings.EqualFold(name, "Authorization") {
			rest, ok := cutPrefixFold(value, "Bearer ")
			if !ok {
				return false
			}
			value = rest
		}
		// Hashed first: ConstantTimeCompare returns at once when the lengths differ.
		got, want := sha256.Sum256([]byte(value)), sha256.Sum256([]byte(secret))
		return subtle.ConstantTimeCompare(got[:], want[:]) == 1
	}
	return false
}

func headerName(s *v1alpha1.WebhookSecret, fallback string) string {
	if s.Header == "" {
		return fallback
	}
	return s.Header
}

func cutPrefixFold(s, prefix string) (string, bool) {
	if len(s) < len(prefix) || !strings.EqualFold(s[:len(prefix)], prefix) {
		return s, false
	}
	return s[len(prefix):], true
}
