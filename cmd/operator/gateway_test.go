package main

import (
	"bytes"
	"log"
	"log/slog"
	"testing"

	"github.com/szymonrychu/any-agents-session-operator/internal/logs"
)

func TestQuietPeers(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	writer, flags := log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
	logs.Setup(&out, "test")
	log.SetOutput(quietPeers{log.Writer()})
	log.Printf("Unsolicited response received on idle HTTP channel starting with %q", "a secret")
	if out.Len() != 0 {
		t.Errorf("logged %s", &out)
	}
	// What an agent names a tool hides no line.
	slog.Info("tool call", "tool", "Unsolicited response received on idle HTTP channel")
	if out.Len() == 0 {
		t.Error("a line of slog is hidden")
	}
}
