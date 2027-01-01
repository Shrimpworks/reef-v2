package app

import (
	"sync"

	"github.com/dills122/reef/services/matching-engine/internal/domain"
)

// A command can be delivered more than once, because a caller that loses a reply
// cannot know whether the command arrived. The first result is kept and returned
// again, and a command id reused for something else is refused.
//
// Limits: only the most recent answers are kept, they are not part of snapshots,
// and the batch variants do not use them. Commands from the log are recognised by
// their lane (streamdirect/repeats.go), which has already published the first
// answer and has only to refuse the repeat.

const maxKeptAnswers = 100_000

type retryKey struct{ runID, participantID, commandID string }

type retryEntry struct {
	once    sync.Once
	content any
	result  domain.SubmitOrderResult
}

type keptAnswers struct {
	mu      sync.Mutex
	entries map[retryKey]*retryEntry
	keys    []retryKey // a ring once full; next is the oldest
	next    int
}

func (k *keptAnswers) entry(key retryKey, content any) *retryEntry {
	k.mu.Lock()
	defer k.mu.Unlock()
	if entry, ok := k.entries[key]; ok {
		return entry
	}
	if k.entries == nil {
		k.entries = make(map[retryKey]*retryEntry)
	}
	if len(k.keys) < maxKeptAnswers {
		k.keys = append(k.keys, key)
	} else {
		delete(k.entries, k.keys[k.next])
		k.keys[k.next] = key
		k.next = (k.next + 1) % maxKeptAnswers
	}
	entry := &retryEntry{content: content}
	k.entries[key] = entry
	return entry
}

// answerOnce runs a command the first time its id is seen. content holds the
// fields that decide the command's effect, and must be comparable.
func (s *Service) answerOnce(key retryKey, content any, orderID, occurredAt string, run func() domain.SubmitOrderResult) domain.SubmitOrderResult {
	if key.commandID == "" {
		return run()
	}
	entry := s.answers.entry(key, content)
	if entry.content != content {
		return rejectedResult("evt-reject-command-conflict-"+key.commandID, orderID, "COMMAND_ID_CONFLICT",
			"commandId was already used for a different command", s.occurredAt(occurredAt))
	}
	entry.once.Do(func() { entry.result = run() })
	return entry.result
}

// RefuseRepeat answers a command from the log that was carried out before.
func (s *Service) RefuseRepeat(commandID, orderID, occurredAt string) domain.SubmitOrderResult {
	if !validOccurredAt(occurredAt) {
		occurredAt = ""
	}
	return withCommandOutcomeEventID(rejectedResult("", orderID, "DUPLICATE_COMMAND",
		"this command was carried out before, and its first result stands", s.occurredAt(occurredAt)), commandID)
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
