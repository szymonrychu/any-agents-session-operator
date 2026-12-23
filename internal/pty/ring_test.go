package pty

import "testing"

func TestStripANSI(t *testing.T) {
	in := "\x1b[31mred\x1b[0m \x1b]0;title\x07text\x1b]8;;x\x1b\\ \x1b7ok\x1b(B\x00\x7f"
	if got := StripANSI(in); got != "red text ok" {
		t.Fatalf("got %q", got)
	}
}

func TestRingContainsIgnoresEscapesWhitespaceAndCase(t *testing.T) {
	r := NewRing(1024)
	r.Append([]byte("\x1b[1CBypass\x1b[2C\x1b[1CPermissions\r\n  mode"))
	if !r.Contains("bypass permissions mode") {
		t.Fatalf("text = %q", r.Text())
	}
	if r.Contains("trust") {
		t.Fatal("unexpected match")
	}
}

func TestRingKeepsOnlyTail(t *testing.T) {
	r := NewRing(8)
	r.Append([]byte("0123456789"))
	if string(r.Raw()) != "23456789" {
		t.Fatalf("raw = %q", r.Raw())
	}
	if r.Written() != 10 {
		t.Fatalf("written = %d", r.Written())
	}
	r.Reset()
	if len(r.Raw()) != 0 || r.Written() != 10 {
		t.Fatal("reset must empty the buffer but keep the counter")
	}
}

func TestRingTail(t *testing.T) {
	r := NewRing(1024)
	r.Append([]byte("hello   \x1b[0m world"))
	if got := r.Tail(5); got != "world" {
		t.Fatalf("tail = %q", got)
	}
}

func TestScannerMatchesAcrossChunks(t *testing.T) {
	s := NewScanner([]string{"API Error: 401"})
	var hits []string
	for _, chunk := range []string{"xx API Er", "ror", ": 4", "01 yy"} {
		hits = append(hits, s.Feed(chunk)...)
	}
	if len(hits) != 1 || hits[0] != "API Error: 401" {
		t.Fatalf("hits = %v", hits)
	}
}

func TestScannerHoldsBackPartialEscape(t *testing.T) {
	s := NewScanner([]string{"Please run /login"})
	var hits []string
	for _, chunk := range []string{"Please\x1b[1", "Crun\x1b[1C/log", "in"} {
		hits = append(hits, s.Feed(chunk)...)
	}
	if len(hits) != 1 {
		t.Fatalf("hits = %v", hits)
	}
}

func TestScannerReportsEachOccurrenceOnce(t *testing.T) {
	s := NewScanner([]string{"boom"})
	if n := len(s.Feed("boom")); n != 1 {
		t.Fatalf("first = %d", n)
	}
	if n := len(s.Feed(" quiet")); n != 0 {
		t.Fatalf("second = %d", n)
	}
	if n := len(s.Feed("boom")); n != 1 {
		t.Fatalf("third = %d", n)
	}
	s.Reset()
	if n := len(s.Feed("oom")); n != 0 {
		t.Fatalf("after reset = %d", n)
	}
}
