package session

import (
	"errors"
	"log/slog"
	"slices"
	"strings"

	"github.com/szymonrychu/any-agents-session-operator/internal/events"
)

// ErrSelfCommand: messages from outside wait until the command and the next message are typed.
var ErrSelfCommand = errors.New("session: a self-command waits or runs")

// defaultNext is the message that follows a command when the caller gave none.
const defaultNext = "The command ran. Go on with your task."

// selfState is what SelfCommand holds until it is typed.
type selfState struct {
	commands []string
	next     string // the last one given
	owed     bool   // the next message is still to be started
	quiet    bool   // a nudge alone asked: without next, no message follows
	typing   *turn  // the turn of the next message until its text is typed
}

// SelfCommand holds command until the running turn is over, then runs it as a turn of its own,
// followed by next (or a default text) as another one. It fails with ErrSlashCommand unless
// command is a slash command that may be typed and next is no command, and with ErrNotReady when
// claude is not up.
func (s *Session) SelfCommand(command, next string) error {
	if _, _, ok := SlashCommand(command); !ok || Blocked(command) {
		return ErrSlashCommand
	}
	if Command(next) {
		return ErrSlashCommand
	}
	s.flushTranscript() // a text claude read only after its turn is a turn once its record is read
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != StateReady && s.state != StateBusy {
		return ErrNotReady
	}
	s.self.commands = append(s.self.commands, command)
	if next != "" {
		s.self.next = next
	}
	s.self.owed = true
	if t := s.cur; t != nil && nudge(t.ref) && !t.joined && len(s.queued) == 0 {
		s.self.quiet = true
	}
	s.selfLocked()
	return nil
}

// DropSelfCommands forgets the commands and the next message not typed yet.
func (s *Session) DropSelfCommands() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.self = selfState{}
}

// selfBusyLocked reports whether messages from outside have to wait. With no turn running and a
// message claude never read, one is taken: only the end of its turn gets the command going.
func (s *Session) selfBusyLocked() bool {
	return (s.self.owed || s.self.typing != nil) && (s.cur != nil || len(s.queued) == 0)
}

// selfLocked starts what is due, once no turn runs and no typed message is unread: claude runs
// such a message first, and its Stop would end the command's turn.
func (s *Session) selfLocked() {
	if !s.self.owed || s.cur != nil || s.state != StateReady || len(s.queued) > 0 {
		return
	}
	var t *turn
	if len(s.self.commands) > 0 {
		text := s.self.commands[0]
		s.self.commands = s.self.commands[1:]
		name, _, _ := SlashCommand(text)
		s.selfTyped = append(s.selfTyped, name)
		t = s.beginLocked(text, "", SourceSelf)
	} else if s.self.quiet && s.self.next == "" {
		s.self = selfState{}
		return
	} else {
		text := s.self.next
		if text == "" {
			text = defaultNext
		}
		s.self.next, s.self.owed = "", false
		t = s.beginLocked(text, events.SelfMessageID+newID("next"), SourceSelf)
		s.self.typing = t
	}
	go func() {
		if err := s.typeTurn(t); err != nil {
			slog.Warn("typing a self-command turn failed", "turn", t.id, "err", err)
		}
	}()
}

// selfRecordLocked reports whether text records a command that selfLocked typed.
func (s *Session) selfRecordLocked(text string) bool {
	if !strings.HasPrefix(text, "<command-") {
		return false
	}
	i := slices.IndexFunc(s.selfTyped, func(name string) bool {
		return strings.Contains(text, "<command-name>/"+name+"</command-name>")
	})
	if i < 0 {
		return false
	}
	s.selfTyped = slices.Delete(s.selfTyped, i, i+1)
	return true
}
