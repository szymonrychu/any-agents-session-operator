package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// An image that cannot be pulled, the most common failed start, ends as a start timeout.
func TestAStartTimeoutNeverStarted(t *testing.T) {
	for reason, want := range map[string]string{"StartTimeout": "never_started", "ProtocolViolation": "aborted"} {
		s := &v1alpha1.Session{Status: v1alpha1.SessionStatus{Conditions: []metav1.Condition{
			{Type: ConditionAborted, Status: metav1.ConditionTrue, Reason: reason},
		}}}
		if got := endReason(s, v1alpha1.PhaseFailed, -1, false); got != want {
			t.Errorf("%s = %s, want %s", reason, got, want)
		}
	}
}
