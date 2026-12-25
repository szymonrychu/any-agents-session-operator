package chat

import (
	"path"
	"regexp"
	"strings"
	"unicode"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/session"
)

// rawCommand is text as it goes to a living session without the prompt of the room, or "".
func rawCommand(spec v1alpha1.AgentsChatSpec, text string) string {
	if _, _, ok := session.SlashCommand(text); ok && spec.EnableSlashCommands {
		return strings.TrimLeftFunc(text, func(r rune) bool { return unicode.IsSpace(r) || session.Ignorable(r) })
	}
	if spec.EnableExclCommands && session.ShellCommand(text) != "" {
		return text
	}
	return ""
}

// Check is the rule of chat_send for a text that no prompt of a room is put around.
func Check(text string, slash, at, excl bool) error {
	return forbidden(v1alpha1.AgentsChatSpec{EnableSlashCommands: slash, EnableAtCommands: at, EnableExclCommands: excl}, text, "")
}

// forbidden is why text would do what the room does not allow. own is what the prompt of the room
// gives without the words of the sender; what it does by itself is the owner's.
func forbidden(spec v1alpha1.AgentsChatSpec, text, own string) error {
	if name, _, ok := session.SlashCommand(text); ok && !spec.EnableSlashCommands {
		if ownName, _, ownOK := session.SlashCommand(own); !ownOK || ownName != name {
			return Error{"slash_commands_not_allowed",
				"the text would run as a slash command in the receiver's session, which this chat does not allow"}
		}
	}
	if word := shellWord(text); word != "" && !spec.EnableExclCommands && word != shellWord(own) {
		return Error{"excl_commands_not_allowed",
			"the text would run as a shell command in the receiver's session, which this chat does not allow"}
	}
	// In a shell command "@" is for the shell.
	if spec.EnableAtCommands || spec.EnableExclCommands && session.ShellCommand(text) != "" {
		return nil
	}
	// Word by word, not by number: a template may hold another "@" for this text than for none.
	owned := map[string]int{}
	for _, w := range atWords(own) {
		owned[w]++
	}
	for _, w := range atWords(text) {
		if owned[w] == 0 {
			return Error{"at_commands_not_allowed",
				`"` + w + `" would act in the receiver's session, which this chat does not allow; put it in backticks`}
		}
		owned[w]--
	}
	return nil
}

// shellWord is the first word of the shell command text is, or "".
func shellWord(text string) string {
	cmd := session.ShellCommand(text)
	if cmd == "" {
		return ""
	}
	return strings.Fields(cmd[1:])[0]
}

// What follows is the rule of any-agents-matrix-connector 0.5.1 (internal/prompt).

// fileEndings are the endings that make a word after "@" a file. Endings that are also common in
// addresses and names (com, pl, app, a single letter) are not among them.
var fileEndings = func() map[string]bool {
	out := map[string]bool{}
	for _, e := range strings.Fields("txt md markdown log csv tsv json jsonl yaml yml toml xml ini cfg conf env properties lock " +
		"go mod sum py js mjs cjs ts tsx jsx java kt cpp hpp cs rb rs php swift sh bash zsh sql html htm css scss vue " +
		"pdf doc docx xls xlsx ppt pptx odt ods png jpg jpeg gif webp svg heic bmp mp3 mp4 mov wav zip tar gz tgz 7z " +
		"pem key crt pub p12 kubeconfig tf tfvars tfstate db sqlite dockerfile dockerignore gitignore") {
		out["."+e] = true
	}
	return out
}()

// atWords are the "@" words of text that attach a path or start a subagent. Claude Code takes an
// "@" only at the start, after white space or after one of four full stops and marks.
func atWords(text string) []string {
	text = strings.Map(func(r rune) rune {
		if session.Ignorable(r) {
			return -1
		}
		return r
	}, text)
	var out []string
	prev := ' '
	for i, r := range text {
		if r == '@' && (unicode.IsSpace(prev) || strings.ContainsRune("\u3002\u3001\uff1f\uff01", prev)) {
			if word, acts := atWord(text[i+1:]); acts {
				out = append(out, "@"+word)
			}
		}
		prev = r
	}
	return out
}

// agentMention is how Claude Code starts a subagent, apart from @"name (agent)". Both forms are
// case sensitive.
var agentMention = regexp.MustCompile(`^agent-[A-Za-z0-9_:.@-]*[A-Za-z0-9_]`)

const quotedAgent = " (agent)"

// atWord is what follows an "@", as written, and whether it acts as a file or a subagent, not as
// a name. A resource address with "://" holds a "/".
func atWord(rest string) (word string, acts bool) {
	token, quoted := "", false
	if after, ok := strings.CutPrefix(rest, `"`); ok {
		token, _, quoted = strings.Cut(after, `"`)
	}
	if quoted {
		word = `"` + token + `"`
	} else {
		token = rest
		if end := strings.IndexFunc(token, unicode.IsSpace); end >= 0 {
			token = token[:end]
		}
		word = token
	}
	switch {
	case strings.HasPrefix(token, ".") || strings.HasPrefix(token, "~"):
		return word, true
	case quoted && len(token) > len(quotedAgent) && strings.HasSuffix(token, quotedAgent):
		return word, true
	case !quoted:
		if agentMention.MatchString(token) {
			return word, true
		}
		token = strings.TrimRightFunc(token, func(r rune) bool {
			return r != '/' && r != '_' && (r > unicode.MaxASCII || !unicode.IsLetter(r) && !unicode.IsDigit(r))
		})
		token, _, _ = strings.Cut(token, "#")
	}
	return word, strings.Contains(token, "/") || fileEndings[strings.ToLower(path.Ext(token))]
}
