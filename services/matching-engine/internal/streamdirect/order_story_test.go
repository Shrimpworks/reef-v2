// The service keeps its picture of every order from the published results alone.
// So the results must tell the whole story: which order of which run each one is
// about, and what became of it.
package streamdirect

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
	"pgregory.net/rapid"
)

// orderStory is one order, as a reader of the results or the engine itself sees it.
type orderStory struct {
	RunID      string `json:"runId"`
	OrderID    string `json:"orderId"`
	Status     string `json:"status"`
	Quantity   int64  `json:"quantity"`
	Remaining  int64  `json:"remaining"`
	LimitPrice int64  `json:"limitPrice"`
}

func storyKey(run, order string) string { return fmt.Sprintf("%q %q", run, order) }

func units(t *rapid.T, value string) int64 {
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		t.Fatalf("not a whole number: %q", value)
	}
	return n
}

// toldByResults reads only what a stored result holds: the service does not keep
// the run id that stands beside it in the batch.
func toldByResults(t *rapid.T, outcomes []CommandOutcomeFact) map[string]orderStory {
	orders := map[string]orderStory{}
	change := func(run, id string, apply func(*orderStory)) {
		order, known := orders[storyKey(run, id)]
		if !known {
			t.Fatalf("a result is about order %q of run %q, which no result accepted", id, run)
		}
		apply(&order)
		orders[storyKey(run, id)] = order
	}
	for _, outcome := range outcomes {
		result, run := outcome.Result, outcome.Result.RunID
		if fact := result.AcceptedOrder; fact != nil {
			run = fact.RunID
		}
		if run != outcome.RunID {
			t.Fatalf("%s %s of run %q: its result names run %q", outcome.CommandType, outcome.CommandID, outcome.RunID, run)
		}
		if result.Accepted == nil {
			continue
		}
		switch outcome.CommandType {
		case "SubmitOrder":
			fact := result.AcceptedOrder
			orders[storyKey(run, fact.OrderID)] = orderStory{RunID: run, OrderID: fact.OrderID, Status: "OPEN",
				Quantity: units(t, fact.QuantityUnits), Remaining: units(t, fact.QuantityUnits), LimitPrice: units(t, fact.LimitPrice)}
		case "ModifyOrder":
			change(run, outcome.OrderID, func(o *orderStory) {
				quantity := units(t, result.QuantityUnits)
				o.Quantity, o.Remaining, o.LimitPrice = quantity, o.Remaining+quantity-o.Quantity, units(t, result.LimitPrice)
			})
		case "CancelOrder":
			change(run, outcome.OrderID, func(o *orderStory) { o.Status = "CANCELLED" })
		}
		for _, fill := range result.Executions {
			change(run, fill.OrderID, func(o *orderStory) { o.Remaining -= units(t, fill.QuantityUnits) })
		}
		if result.Cancelled != nil {
			change(run, result.Cancelled.OrderID, func(o *orderStory) { o.Status = "CANCELLED" })
		}
	}
	for key, o := range orders {
		switch {
		case o.Status == "CANCELLED":
			o.Remaining = 0
		case o.Remaining == 0:
			o.Status = "FILLED"
		case o.Remaining < o.Quantity:
			o.Status = "PARTIALLY_FILLED"
		}
		orders[key] = o
	}
	return orders
}

func heldByEngine(s *app.Service) map[string]orderStory {
	orders := map[string]orderStory{}
	for _, o := range s.Snapshot().Orders {
		story := orderStory{o.RunID, o.OrderID, string(o.Status), o.OriginalQuantity, o.RemainingQuantity, o.LimitPrice}
		if o.Status == domain.OrderStatusAccepted {
			story.Status = "OPEN"
		}
		orders[storyKey(o.RunID, o.OrderID)] = story
	}
	return orders
}

func TestResultsTellTheWholeStoryOfEveryOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		l := newLane(&laneBroker{}, rapid.IntRange(1, 12).Draw(t, "batchSize"), stoppedClock)
		for i := range rapid.IntRange(1, 60).Draw(t, "commands") {
			subject, command := drawCommand(t, i)
			l.broker.log = append(l.broker.log, logEntry{subject, []byte(asJSON(t, command))})
		}
		for l.broker.committed < len(l.broker.log) {
			if _, err := l.process(12, commits); err != nil {
				t.Fatal(err)
			}
		}
		if a, b := asJSON(t, toldByResults(t, l.broker.visible)), asJSON(t, heldByEngine(l.service)); a != b {
			t.Fatalf("orders:\nfrom the results %s\nin the engine    %s", a, b)
		}
	})
}

// sampleResults is a fixed stretch of real results with the orders the engine
// then holds. The service's OrderViewsTest reads it, so that neither side can
// change the format, or its meaning, without the other noticing. After a wanted
// change: UPDATE_SAMPLES=1 go test -count=1 ./internal/streamdirect -run TestSampleResults
const sampleResults = "../../../../contracts/samples/engine-results.json"

func TestSampleResultsAreWhatTheEnginePublishes(t *testing.T) {
	type numbered struct {
		subject string
		command any
	}
	drawn := rapid.Custom(func(t *rapid.T) []numbered {
		var out []numbered
		for i := range 90 {
			subject, command := drawCommand(t, i)
			out = append(out, numbered{subject, command})
		}
		return out
	}).Example(3)
	l := newLane(&laneBroker{}, 7, stoppedClock)
	l.processor.now = func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }
	for _, n := range drawn {
		data, err := json.Marshal(n.command)
		if err != nil {
			t.Fatal(err)
		}
		l.broker.log = append(l.broker.log, logEntry{n.subject, data})
	}
	for l.broker.committed < len(l.broker.log) {
		if _, err := l.process(12, commits); err != nil {
			t.Fatal(err)
		}
	}
	held := heldByEngine(l.service)
	orders := make([]orderStory, 0, len(held))
	for _, key := range slices.Sorted(maps.Keys(held)) {
		orders = append(orders, held[key])
	}
	var current bytes.Buffer
	line := func(prefix string, v any, suffix string) {
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		current.WriteString(prefix + string(data) + suffix)
	}
	current.WriteString("{\"batches\": [\n")
	for i, batch := range l.broker.batches {
		line("", batch, map[bool]string{true: "\n", false: ",\n"}[i == len(l.broker.batches)-1])
	}
	current.WriteString("],\n\"orders\": [\n")
	for i, order := range orders {
		line("", order, map[bool]string{true: "\n", false: ",\n"}[i == len(orders)-1])
	}
	current.WriteString("]}\n")
	if os.Getenv("UPDATE_SAMPLES") != "" {
		if err := os.WriteFile(sampleResults, current.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	stored, err := os.ReadFile(sampleResults)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, current.Bytes()) {
		t.Fatalf("the engine no longer publishes what %s holds", sampleResults)
	}
}
