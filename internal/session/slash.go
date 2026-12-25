package session

import (
	"regexp"
	"strings"
	"unicode"
)

// Ignorable is a character that counts for nothing, as the wrapper or Claude Code drops it: a
// control, format, default ignorable or variation selector character that is not white space.
// White space is unicode.IsSpace, as Claude Code sees it after the paste: the paste drops U+FEFF
// (a format character) and turns U+0085 into a new line.
func Ignorable(r rune) bool {
	return !unicode.IsSpace(r) && unicode.In(r, unicode.Cc, unicode.Cf, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}

var (
	commandName    = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9:_-]*$`)
	trailingMarker = regexp.MustCompile(`\n\n<!--\s*aaso\s+(?:turn|message):\s*\S+?\s*-->[\s\x{85}\x{a0}\x{feff}]*$`)
)

// blockedCommands would end the process or change its credentials.
var blockedCommands = map[string]bool{"exit": true, "quit": true, "login": true, "logout": true}

// shellSafe keeps claude from running a text that is no shell command in the shell, a lone "!":
// a space in front prevents it, else the marker behind it would run.
func shellSafe(text string) string {
	if strings.HasPrefix(strings.TrimLeftFunc(text, Ignorable), "!") {
		return " " + text
	}
	return text
}

// ShellCommand is text as it is typed when claude would run it in the shell, else "".
func ShellCommand(text string) string {
	text = strings.Map(func(r rune) rune {
		if Ignorable(r) {
			return -1
		}
		return r
	}, text)
	if !strings.HasPrefix(text, "!") || strings.TrimSpace(text[1:]) == "" {
		return ""
	}
	return text
}

// Command reports a text claude runs itself, a slash or a shell command: it carries no marker.
func Command(text string) bool {
	_, _, slash := SlashCommand(text)
	return slash || ShellCommand(text) != ""
}

// typedAsCommand reports a typed text that claude is to run as a slash command. Any other text,
// also one with leading white space, stays one paste, so claude keeps marking a long one.
func typedAsCommand(text string) bool {
	_, _, ok := SlashCommand(text)
	return ok && strings.HasPrefix(text, "/")
}

// Blocked reports whether text runs a command that is never typed.
func Blocked(text string) bool {
	name, _, ok := SlashCommand(text)
	return ok && blockedCommands[strings.ToLower(name)]
}

// SlashCommand reports the name and args when Claude's own parser would run text as a slash
// command (mirroring claude 2.1.x: trim, a leading "/", the name up to the first whitespace, the
// args trimmed), else ok is false. A trailing aaso marker is ignored. Leading whitespace and
// invisible characters are skipped because the paste drops ESC and Claude ignores the rest. An
// empty name is a command too (Claude answers "Commands are in the form /command [args]"); a name
// that is not a command name (a path such as "/etc/hosts") is prose that Claude sends to the
// model.
func SlashCommand(text string) (name, args string, ok bool) {
	text = trailingMarker.ReplaceAllString(text, "")
	runes := []rune(text)
	start := 0
	for start < len(runes) && (unicode.IsSpace(runes[start]) || Ignorable(runes[start])) {
		start++
	}
	if start >= len(runes) || runes[start] != '/' {
		return "", "", false
	}
	end := start + 1
	for end < len(runes) && !unicode.IsSpace(runes[end]) {
		end++
	}
	var nb strings.Builder
	for _, r := range runes[start+1 : end] {
		if !Ignorable(r) {
			nb.WriteRune(r)
		}
	}
	name = nb.String()
	if name != "" && !commandName.MatchString(name) {
		return "", "", false
	}
	return name, strings.TrimSpace(string(runes[end:])), true
}
