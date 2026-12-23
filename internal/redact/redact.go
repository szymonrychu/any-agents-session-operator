// Package redact masks secrets in text that leaves the process: final turn text, screen tails in
// errors, transcript text and tool payloads.
package redact

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	// Mask replaces every redacted value.
	Mask = "***"
	// MinValueLen is the shortest exact value that is redacted, so a short value of a name that
	// merely looks secret cannot mask common text.
	MinValueLen = 8
	// MaxText is the longest text kept of one record or tool output.
	MaxText = 768 << 10
)

var (
	// KEY and AUTH count only as the end of a word, so GIT_AUTHOR_NAME stays readable.
	secretName = regexp.MustCompile(`(?i)TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL|AUTHORIZATION|(KEY|AUTH)S?(_|$)`)
	// pathName is a secret-looking name that holds a location.
	pathName = regexp.MustCompile(`(?i)_SOCK$`)
	patterns = []*regexp.Regexp{
		regexp.MustCompile(`sk-ant-[A-Za-z0-9_-]+`),
		regexp.MustCompile(`(?i)Bearer\s+[A-Za-z0-9._~+/=-]+`),
		regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{20,}`),
		regexp.MustCompile(`glpat-[A-Za-z0-9_-]{20,}`),
	}
	bearerPrefix = regexp.MustCompile(`(?i)^Bearer\s`)
	urlUserinfo  = regexp.MustCompile(`(://[^/\s:@]+:)[^@\s/]+(@)`)
)

// Redactor replaces known secret values and well-known token shapes with Mask. A nil Redactor
// leaves text unchanged. It is safe for concurrent use.
type Redactor struct {
	mu     sync.RWMutex
	values []string // longest first
}

// New returns a Redactor for the exact values (those shorter than MinValueLen are skipped).
func New(values ...string) *Redactor {
	r := &Redactor{}
	r.Add(values...)
	return r
}

// FromEnv returns a Redactor for the values of the KEY=VALUE entries whose name matches
// a credential (TOKEN, KEY, SECRET, PASSWORD, AUTH, CREDENTIAL and alike).
func FromEnv(env []string) *Redactor {
	var values []string
	for _, kv := range env {
		name, value, ok := strings.Cut(kv, "=")
		if ok && secretName.MatchString(name) && !pathName.MatchString(name) {
			values = append(values, value)
		}
	}
	return New(values...)
}

// Add redacts more exact values from now on.
func (r *Redactor) Add(values ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, v := range values {
		if len(v) < MinValueLen {
			continue
		}
		for _, form := range []string{v, inJSON(v)} {
			if !contains(r.values, form) {
				r.values = append(r.values, form)
			}
		}
	}
	sort.SliceStable(r.values, func(i, j int) bool { return len(r.values[i]) > len(r.values[j]) })
}

// inJSON is v as it stands inside a JSON string that claude wrote: a saved tool output can be
// JSON. Claude does not escape <, > and &.
func inJSON(v string) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v) // a string always encodes
	return strings.TrimSuffix(b.String(), "\n")[1 : b.Len()-2]
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// Cut shortens text to MaxText at a rune boundary and says whether it did. Redact first: a cut
// secret is not recognised.
func Cut(text string) (string, bool) {
	if len(text) <= MaxText {
		return text, false
	}
	n := MaxText
	for n > MaxText-utf8.UTFMax && !utf8.RuneStart(text[n]) {
		n--
	}
	return text[:n], true
}

// Redact returns text with secrets masked.
func (r *Redactor) Redact(text string) string {
	if r == nil {
		return text
	}
	r.mu.RLock()
	for _, v := range r.values {
		text = strings.ReplaceAll(text, v, Mask)
	}
	r.mu.RUnlock()
	for _, p := range patterns {
		text = p.ReplaceAllStringFunc(text, func(m string) string {
			if bearerPrefix.MatchString(m) {
				return "Bearer " + Mask
			}
			return Mask
		})
	}
	return urlUserinfo.ReplaceAllString(text, "${1}"+Mask+"${2}")
}

// RedactValue returns a copy of a decoded JSON value (strings, maps, slices) with every string
// redacted. Other values are returned as they are.
func (r *Redactor) RedactValue(v any) any {
	switch x := v.(type) {
	case string:
		return r.Redact(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[r.Redact(k)] = r.RedactValue(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = r.RedactValue(e)
		}
		return out
	default:
		return v
	}
}
