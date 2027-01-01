package app

import (
	"sync"

	"github.com/Shrimpworks/reef-v2/engine/internal/domain"
)

// A command can be delivered more than once, because a caller that loses a reply
// cannot know whether the command arrived. The first result is kept and returned
// again, and a command id reused for something else is refused.
//
// Limits: answers are kept for the life of the process and are not yet part of
// snapshots, and the batch variants do not use them.

type retryKey struct{ runID, participantID, commandID string }

type retryEntry struct {
	once    sync.Once
	content any
	result  domain.SubmitOrderResult
}

// answerOnce runs a command the first time its id is seen. content holds the
// fields that decide the command's effect, and must be comparable.
func (s *Service) answerOnce(key retryKey, content any, orderID, occurredAt string, run func() domain.SubmitOrderResult) domain.SubmitOrderResult {
	if key.commandID == "" {
		return run()
	}
	stored, _ := s.answers.LoadOrStore(key, &retryEntry{content: content})
	entry := stored.(*retryEntry)
	if entry.content != content {
		return rejectedResult("evt-reject-command-conflict-"+key.commandID, orderID, "COMMAND_ID_CONFLICT",
			"commandId was already used for a different command", s.occurredAt(occurredAt))
	}
	entry.once.Do(func() { entry.result = run() })
	return entry.result
}

// The delivery details of a command (trace ids, actor, time) may differ between
// two attempts and are left out of its content.
func submitContent(c domain.SubmitOrder) domain.SubmitOrder {
	c.TraceID, c.CausationID, c.CorrelationID, c.ActorID, c.OccurredAt = "", "", "", "", ""
	return c
}

func cancelContent(c domain.CancelOrder) domain.CancelOrder {
	c.TraceID, c.CausationID, c.CorrelationID, c.ActorID, c.OccurredAt = "", "", "", "", ""
	return c
}

func modifyContent(c domain.ModifyOrder) domain.ModifyOrder {
	c.TraceID, c.CausationID, c.CorrelationID, c.ActorID, c.OccurredAt = "", "", "", "", ""
	return c
}
