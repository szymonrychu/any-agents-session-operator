package webhook

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

func TestAuthorized(t *testing.T) {
	secret, other := rand.Text(), rand.Text()
	body := []byte(`{"action":"opened"}`)
	sum := func(key string, body []byte) string {
		m := hmac.New(sha256.New, []byte(key))
		m.Write(body)
		return hex.EncodeToString(m.Sum(nil))
	}
	signed := &v1alpha1.WebhookAuth{HMAC: &v1alpha1.WebhookSecret{}}
	ownSigned := &v1alpha1.WebhookAuth{HMAC: &v1alpha1.WebhookSecret{Header: "x-own-proof"}}
	bearer := &v1alpha1.WebhookAuth{Token: &v1alpha1.WebhookSecret{}}
	gitlab := &v1alpha1.WebhookAuth{Token: &v1alpha1.WebhookSecret{Header: "X-Gitlab-Token"}}

	for _, c := range []struct {
		name          string
		auth          *v1alpha1.WebhookAuth
		secret        string
		header, value string
		want          bool
	}{
		{"hmac with prefix", signed, secret, "X-Hub-Signature-256", "sha256=" + sum(secret, body), true},
		{"hmac without prefix", signed, secret, "X-Hub-Signature-256", sum(secret, body), true},
		{"hmac in upper case", signed, secret, "X-Hub-Signature-256", "SHA256=" + strings.ToUpper(sum(secret, body)), true},
		{"hmac in a header of its own", ownSigned, secret, "X-Own-Proof", sum(secret, body), true},
		{"hmac of a changed body", signed, secret, "X-Hub-Signature-256", sum(secret, []byte(`{}`)), false},
		{"hmac with another secret", signed, secret, "X-Hub-Signature-256", sum(other, body), false},
		{"hmac missing", signed, secret, "X-Other", sum(secret, body), false},
		{"hmac with an empty secret", signed, "", "X-Hub-Signature-256", sum("", body), false},
		{"bearer", bearer, secret, "Authorization", "Bearer " + secret, true},
		{"bearer without the word", bearer, secret, "Authorization", secret, false},
		{"bearer wrong", bearer, secret, "Authorization", "Bearer " + other, false},
		{"bearer missing", bearer, secret, "X-Other", secret, false},
		{"bearer with an empty secret", bearer, "", "Authorization", "Bearer ", false},
		{"gitlab token", gitlab, secret, "X-Gitlab-Token", secret, true},
		{"gitlab token wrong", gitlab, secret, "X-Gitlab-Token", other, false},
		{"gitlab token with an empty secret", gitlab, "", "X-Gitlab-Token", "", false},
		{"neither way set", &v1alpha1.WebhookAuth{}, secret, "Authorization", "Bearer " + secret, false},
		{"no auth", nil, "", "X-Other", "", true},
	} {
		h := http.Header{}
		h.Set(c.header, c.value)
		if got := Authorized(c.auth, c.secret, h, body); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}
