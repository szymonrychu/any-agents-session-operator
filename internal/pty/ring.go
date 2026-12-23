package pty

import (
	"regexp"
	"strings"
	"sync"
	"unicode"
)

// DefaultRingSize is the output tail kept by default.
const DefaultRingSize = 64 * 1024

var (
	csi     = regexp.MustCompile("\x1b\\[[0-?]*[ -/]*[@-~]")
	osc     = regexp.MustCompile("\x1b\\][^\x07\x1b]*(?:\x07|\x1b\\\\)?")
	otherES = regexp.MustCompile("\x1b[ -/]*[0-~]")
	control = regexp.MustCompile("[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\x1b]")
)

// StripANSI removes CSI, OSC and other escape sequences and non-whitespace control characters.
func StripANSI(s string) string {
	s = csi.ReplaceAllString(s, "")
	s = osc.ReplaceAllString(s, "")
	s = otherES.ReplaceAllString(s, "")
	return control.ReplaceAllString(s, "")
}

// Squash removes all whitespace and folds case. The TUI positions words with cursor moves, not
// spaces, so screen matching must ignore both.
func Squash(s string) string {
	return strings.ToLower(strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, s))
}

// Ring keeps the newest bytes of PTY output and reads them as clean screen text. It is the only
// window into the interactive TUI: boot dialogs, fatal patterns and error tails. Turn results
// never come from here.
type Ring struct {
	mu      sync.Mutex
	buf     []byte
	cap     int
	written int64
}

// NewRing returns a Ring keeping the last capacity bytes.
func NewRing(capacity int) *Ring {
	if capacity <= 0 {
		capacity = DefaultRingSize
	}
	return &Ring{cap: capacity}
}

// Append adds output.
func (r *Ring) Append(data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf = append(r.buf, data...)
	if over := len(r.buf) - r.cap; over > 0 {
		r.buf = append(r.buf[:0], r.buf[over:]...)
	}
	r.written += int64(len(data))
}

// Reset empties the buffer (before a relaunch, so stale dialog text cannot match). Written stays
// monotonic.
func (r *Ring) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buf = r.buf[:0]
}

// Written is the total number of bytes ever appended.
func (r *Ring) Written() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.written
}

// Raw returns the newest bytes exactly as appended.
func (r *Ring) Raw() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.buf...)
}

var spaces = regexp.MustCompile(`\s+`)

// Text returns the buffer with escapes removed and whitespace runs collapsed.
func (r *Ring) Text() string {
	return spaces.ReplaceAllString(StripANSI(strings.ToValidUTF8(string(r.Raw()), "\ufffd")), " ")
}

// Contains reports whether needle is on screen, ignoring whitespace and case.
func (r *Ring) Contains(needle string) bool {
	return strings.Contains(Squash(r.Text()), Squash(needle))
}

// Tail returns the last n characters of Text.
func (r *Ring) Tail(n int) string {
	if n <= 0 {
		return ""
	}
	runes := []rune(r.Text())
	if len(runes) > n {
		runes = runes[len(runes)-n:]
	}
	return strings.TrimSpace(string(runes))
}

// completeEsc matches a complete escape sequence at the start of a string: CSI, terminated OSC,
// or a short escape whose final byte is not [ or ] (those open a CSI or OSC still incomplete).
var completeEsc = regexp.MustCompile("^\x1b(?:\\[[0-?]*[ -/]*[@-~]|\\][^\x07\x1b]*(?:\x07|\x1b\\\\)|[ -/]*[0-Z\\\\^-~])")

const maxEscHold = 256

// Scanner finds patterns in a stream of output chunks, each occurrence exactly once. Matching
// ignores escapes, whitespace and case. A carry of the previous chunks' tail lets a pattern split
// across chunks match, and an escape sequence cut at a chunk end is held back until it completes.
type Scanner struct {
	patterns []scanPattern
	keep     int
	carry    string
	hold     string
}

type scanPattern struct{ pattern, needle string }

// NewScanner returns a Scanner for patterns.
func NewScanner(patterns []string) *Scanner {
	s := &Scanner{}
	for _, p := range patterns {
		if n := Squash(p); n != "" {
			s.patterns = append(s.patterns, scanPattern{p, n})
			if len(n)-1 > s.keep {
				s.keep = len(n) - 1
			}
		}
	}
	return s
}

// Reset forgets the carried tail (after a relaunch).
func (s *Scanner) Reset() { s.carry, s.hold = "", "" }

// Feed returns the patterns (as configured) whose occurrence ends inside chunk, in screen order.
// Not safe for concurrent use.
func (s *Scanner) Feed(chunk string) []string {
	raw, hold := splitPartialEscape(s.hold + chunk)
	s.hold = hold
	window := s.carry + Squash(StripANSI(raw))
	type hit struct {
		pos     int
		pattern string
	}
	var hits []hit
	for _, p := range s.patterns {
		from := len(s.carry) - len(p.needle) + 1
		if from < 0 {
			from = 0
		}
		for from <= len(window) {
			i := strings.Index(window[from:], p.needle)
			if i < 0 {
				break
			}
			hits = append(hits, hit{from + i, p.pattern})
			from += i + len(p.needle)
		}
	}
	if s.keep > 0 && len(window) > s.keep {
		s.carry = window[len(window)-s.keep:]
	} else if s.keep > 0 {
		s.carry = window
	}
	for i := 1; i < len(hits); i++ { // insertion sort by position, stable
		for j := i; j > 0 && hits[j].pos < hits[j-1].pos; j-- {
			hits[j], hits[j-1] = hits[j-1], hits[j]
		}
	}
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.pattern
	}
	return out
}

func splitPartialEscape(text string) (string, string) {
	i := strings.LastIndexByte(text, 0x1b)
	if i < 0 || len(text)-i > maxEscHold || completeEsc.MatchString(text[i:]) {
		return text, ""
	}
	return text[:i], text[i:]
}
