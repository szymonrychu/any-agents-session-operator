package session

import "strings"

// MaxText is the largest text claude is given.
const MaxText = 256 << 10

// CheckText says why a text cannot be given to claude: bad_text, too_large, blocked_command,
// or nothing.
func CheckText(text string) (reason string) {
	switch {
	case text == "" || strings.ContainsRune(text, 0):
		return "bad_text"
	case len(text) > MaxText:
		return "too_large"
	case Blocked(text):
		return "blocked_command"
	}
	return ""
}
