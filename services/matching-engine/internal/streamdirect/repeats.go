package streamdirect

import "crypto/sha256"

// rememberedCommands is how many commands back a lane recognises a repeat. At the highest speed measured that is several
// minutes; intake stops trying to send a command after half a minute.
const rememberedCommands = 1_000_000

type commandKey [16]byte

// recentCommands knows the last commands of one lane, so that one that arrives again is not carried out again. It holds
// nothing but what the lane's log says, in the log's order, so a lane that is rebuilt comes to the same answers.
type recentCommands struct {
	limit int
	known map[commandKey]struct{}
	ring  []commandKey // grows to limit; from then on, next is the oldest
	next  int
	undo  []commandKey // what this batch's commands took the place of; the zero key is nothing
}

func newRecentCommands(limit int) *recentCommands {
	return &recentCommands{limit: limit, known: make(map[commandKey]struct{})}
}

// isRepeat reports whether the command is known, and remembers it if not. The parts hold no control characters.
func (r *recentCommands) isRepeat(runID, participantID, commandID string) bool {
	if commandID == "" {
		return false
	}
	sum := sha256.Sum256([]byte(runID + "\x00" + participantID + "\x00" + commandID))
	key := commandKey(sum[:16])
	if _, known := r.known[key]; known {
		return true
	}
	var oldest commandKey
	if len(r.ring) < r.limit {
		r.ring = append(r.ring, key)
	} else {
		oldest = r.ring[r.next]
		delete(r.known, oldest)
		r.ring[r.next] = key
		r.next = (r.next + 1) % r.limit
	}
	r.known[key] = struct{}{}
	r.undo = append(r.undo, oldest)
	return false
}

// commit ends a batch whose results are stored, rollback one that will be done again.
func (r *recentCommands) commit() { r.undo = r.undo[:0] }

func (r *recentCommands) rollback() {
	for i := len(r.undo) - 1; i >= 0; i-- {
		if oldest := r.undo[i]; oldest == (commandKey{}) {
			last := len(r.ring) - 1
			delete(r.known, r.ring[last])
			r.ring = r.ring[:last]
		} else {
			r.next = (r.next + r.limit - 1) % r.limit
			delete(r.known, r.ring[r.next])
			r.ring[r.next] = oldest
			r.known[oldest] = struct{}{}
		}
	}
	r.undo = r.undo[:0]
}
