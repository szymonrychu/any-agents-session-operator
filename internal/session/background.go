package session

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/szymonrychu/any-agents-session-operator/internal/hooks"
)

// Claude's background work (shells, subagents, monitors, scheduled wakeups) outlives its turns.
// The Stop hook lists what is unfinished. A turn that is interrupted or fails runs no Stop, so
// the starts seen by PostToolUse and the ends reported by task notifications fill the gap.

var (
	taskID     = regexp.MustCompile(`<task-id>([^<]+)</task-id>`)
	taskStatus = regexp.MustCompile(`<status>[^<]+</status>`) // absent from a monitor's progress
)

// Background counts the unfinished background tasks first seen less than max ago; 0 is no limit.
func (s *Session) Background(max time.Duration) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, since := range s.background {
		if max <= 0 || time.Since(since) < max {
			n++
		}
	}
	return n
}

// listedLocked replaces the tasks with the Stop hook's list.
func (s *Session) listedLocked(p hooks.Payload) {
	if p.BackgroundTasks == nil {
		return
	}
	listed := map[string]time.Time{}
	for _, task := range append(p.BackgroundTasks, p.SessionCrons...) {
		since, known := s.background[task.ID]
		if !known {
			since = time.Now()
		}
		listed[task.ID] = since
	}
	s.background = listed
}

func (s *Session) startedLocked(p hooks.Payload) {
	var r struct {
		BackgroundTaskID string `json:"backgroundTaskId"`
		AgentID          string `json:"agentId"`
		IsAsync          bool   `json:"isAsync"`
		TaskID           string `json:"taskId"`
		ID               string `json:"id"`
	}
	if json.Unmarshal(p.ToolResponse, &r) != nil {
		return
	}
	id := r.BackgroundTaskID
	switch {
	case r.IsAsync:
		id = r.AgentID
	case p.ToolName == "Monitor":
		id = r.TaskID
	case p.ToolName == "CronCreate":
		id = r.ID
	}
	if _, known := s.background[id]; id != "" && !known {
		s.background[id] = time.Now()
	}
}

func (s *Session) reportedLocked(prompt string) {
	if !strings.HasPrefix(strings.TrimSpace(prompt), "<task-notification>") || !taskStatus.MatchString(prompt) {
		return
	}
	if m := taskID.FindStringSubmatch(prompt); m != nil {
		delete(s.background, m[1])
	}
}
