package mcpkey

import (
	"strings"
	"testing"
)

func TestSignVerify(t *testing.T) {
	secret := []byte(strings.Repeat("k", MinSecretLen))
	claims := Claims{Namespace: "sessions", Session: "one", UID: "uid-1", Run: 3}
	token := Sign(secret, claims)
	got, err := Verify(secret, token)
	if err != nil || got != claims {
		t.Fatalf("Verify = %+v, %v; want %+v", got, err, claims)
	}
	other := claims
	other.Session = "two"
	parts, others := strings.Split(token, "."), strings.Split(Sign(secret, other), ".")
	for name, bad := range map[string]string{
		"other payload": parts[0] + "." + others[1] + "." + parts[2],
		"other secret":  Sign([]byte(strings.Repeat("x", MinSecretLen)), claims),
		"other version": "v2." + parts[1] + "." + parts[2],
		"no signature":  parts[0] + "." + parts[1] + ".",
		"empty":         "",
	} {
		if _, err := Verify(secret, bad); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := Verify(nil, Sign(nil, claims)); err == nil {
		t.Error("an empty secret: accepted")
	}
}
