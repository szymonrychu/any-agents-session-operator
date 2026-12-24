// Package webhook turns an event from outside into a prompt for a Session. What it reads comes
// from anyone who reaches the address, so no error of it quotes the event or a secret.
package webhook

import (
	"cmp"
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
		got := signature(a, h)
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		return hmac.Equal(got, mac.Sum(nil))
	case a.Token != nil:
		name := loginHeader(a)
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

// signature is what the request says the HMAC of its body is; nil if it says nothing that could
// be one.
func signature(a *v1alpha1.WebhookAuth, h http.Header) []byte {
	value := h.Get(loginHeader(a))
	if rest, ok := cutPrefixFold(value, "sha256="); ok {
		value = rest
	}
	sum, err := hex.DecodeString(value)
	if err != nil || len(sum) != sha256.Size {
		return nil
	}
	return sum
}

// loginHeader is the header that carries the login; empty without one.
func loginHeader(a *v1alpha1.WebhookAuth) string {
	switch {
	case a == nil:
	case a.HMAC != nil:
		return cmp.Or(a.HMAC.Header, "X-Hub-Signature-256")
	case a.Token != nil:
		return cmp.Or(a.Token.Header, "Authorization")
	}
	return ""
}

func cutPrefixFold(s, prefix string) (string, bool) {
	if len(s) < len(prefix) || !strings.EqualFold(s[:len(prefix)], prefix) {
		return s, false
	}
	return s[len(prefix):], true
}
