package session

import "testing"

func TestSlashCommand(t *testing.T) {
	cases := []struct {
		text     string
		ok       bool
		name, ar string
	}{
		{"/compact", true, "compact", ""},
		{"  /clear now\n", true, "clear", "now"},
		{"\u200b/model sonnet", true, "model", "sonnet"},
		{"\x1b/help", true, "help", ""},
		{"\ufe0f/com\u034fpact", true, "compact", ""},
		{"\u0085/help", true, "help", ""},
		{"/\ufeffexit", true, "exit", ""},
		{"/exit\u0085x", true, "exit", "x"},
		{"/", true, "", ""},
		{"/review-pr:fast args here", true, "review-pr:fast", "args here"},
		{"/etc/hosts is a file", false, "", ""},
		{"/tmp", true, "tmp", ""},
		{"hello /compact", false, "", ""},
		{"", false, "", ""},
		{"/compact\n\n<!-- aaso turn: turn-1 -->", true, "compact", ""},
		{"plain\n\n<!-- aaso turn: turn-1 -->", false, "", ""},
	}
	for _, c := range cases {
		name, args, ok := SlashCommand(c.text)
		if ok != c.ok || name != c.name || args != c.ar {
			t.Errorf("SlashCommand(%q) = %q, %q, %v; want %q, %q, %v", c.text, name, args, ok, c.name, c.ar, c.ok)
		}
	}
}

func TestShellCommand(t *testing.T) {
	cases := []struct{ text, typed string }{
		{"!ls", "!ls"},
		{"! ls", "! ls"},
		{"!echo a\necho b", "!echo a\necho b"},
		{"\u200b!ls", "!ls"},
		{"\x1b!ls", "!ls"},
		{"\ufe0f!ls", "!ls"},
		{"!echo a\u3164b", "!echo ab"},
		{"!echo a\u034fb", "!echo ab"},
		{"!echo a\u0085b", "!echo a\u0085b"},
		{"!\u0085", ""},
		{" !ls", ""},
		{"!", ""},
		{"! ", ""},
		{"a !ls", ""},
		{"/x", ""},
	}
	for _, c := range cases {
		if typed := ShellCommand(c.text); typed != c.typed {
			t.Errorf("ShellCommand(%q) = %q, want %q", c.text, typed, c.typed)
		}
	}
}
