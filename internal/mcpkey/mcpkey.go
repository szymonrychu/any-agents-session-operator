// Package mcpkey signs and checks the key that names a session pod's run to the MCP gateway.
package mcpkey

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// MinSecretLen is the shortest signing secret Verify accepts.
const MinSecretLen = 32

const version = "v1"

// Claims name one run of one Session.
type Claims struct {
	Namespace string `json:"ns"`
	Session   string `json:"session"`
	UID       string `json:"uid"`
	Run       int32  `json:"run"`
}

// Live tells whether s is the Session of the claims and their run is its current one, warm,
// starting or running. A key is good for nothing else.
func (c Claims) Live(s *v1alpha1.Session) bool {
	return string(s.UID) == c.UID && s.Status.Run == c.Run && InRun(s)
}

// InRun reports whether the Session is in a phase in which its pod may call.
func InRun(s *v1alpha1.Session) bool {
	// Warm too: claude may ask before a cache has seen that the Session was taken.
	return s.Status.Phase == v1alpha1.PhaseWarm || s.Status.Phase == v1alpha1.PhaseStarting ||
		s.Status.Phase == v1alpha1.PhaseRunning
}

// ErrKey is any key Verify refuses.
var ErrKey = errors.New("mcp key is not valid")

var encoding = base64.RawURLEncoding.Strict()

func mac(secret, payload []byte) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write(payload)
	return h.Sum(nil)
}

// Sign returns the key of c as v1.<payload>.<HMAC-SHA256 of the payload bytes>.
func Sign(secret []byte, c Claims) string {
	payload, _ := json.Marshal(c) // strings and an int32 always marshal
	return version + "." + encoding.EncodeToString(payload) + "." + encoding.EncodeToString(mac(secret, payload))
}

// Verify returns the claims of a key signed with secret.
func Verify(secret []byte, token string) (Claims, error) {
	parts := strings.Split(token, ".")
	if len(secret) < MinSecretLen || len(parts) != 3 || parts[0] != version {
		return Claims{}, ErrKey
	}
	payload, err := encoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, ErrKey
	}
	sum, err := encoding.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sum, mac(secret, payload)) {
		return Claims{}, ErrKey
	}
	var c Claims
	if err := json.Unmarshal(payload, &c); err != nil {
		return Claims{}, ErrKey
	}
	return c, nil
}
