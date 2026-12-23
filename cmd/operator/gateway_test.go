package main

import (
	"bytes"
	"log"
	"log/slog"
	"os"
	"testing"
)

func TestQuietPeers(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(quietPeers{&out})
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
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
