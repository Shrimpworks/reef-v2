package app_test

import (
	"reflect"
	"strconv"
	"sync"
	"testing"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
)

func sellTen(commandID, orderID, participant string) domain.SubmitOrder {
	return domain.SubmitOrder{CommandID: commandID, OccurredAt: occurredAt, OrderID: orderID, InstrumentID: "ACME",
		ParticipantID: participant, AccountID: participant, Side: domain.SideSell, QuantityUnits: "10",
		LimitPrice: "10", Currency: "USD", TimeInForce: "DAY"}
}

func TestARepeatedCommandReturnsItsFirstResult(t *testing.T) {
	s := app.NewService()
	first := s.SubmitOrder(sellTen("c1", "o1", "ann"))

	resent := sellTen("c1", "o1", "ann")
	resent.TraceID, resent.OccurredAt = "another-trace", "2026-01-02T03:05:00Z" // delivery details may differ

	if again := s.SubmitOrder(resent); !reflect.DeepEqual(first, again) {
		t.Fatalf("first %+v, again %+v", first, again)
	}
	if resting := s.RestingOrders("ACME", domain.SideSell); resting != 1 {
		t.Fatalf("%d orders resting, want 1", resting)
	}

	cancel := domain.CancelOrder{CommandID: "c2", OccurredAt: occurredAt, OrderID: "o1"}
	first = s.CancelOrder(cancel)
	if again := s.CancelOrder(cancel); first.Accepted == nil || !reflect.DeepEqual(first, again) {
		t.Fatalf("repeated cancel: first %+v, again %+v", first, again)
	}
}

func TestACommandIDCannotBeReusedForSomethingElse(t *testing.T) {
	s := app.NewService()
	s.SubmitOrder(sellTen("c1", "o1", "ann"))

	other := sellTen("c1", "o1", "ann")
	other.QuantityUnits = "99"
	for name, result := range map[string]domain.SubmitOrderResult{
		"other quantity": s.SubmitOrder(other),
		"another action": s.CancelOrder(domain.CancelOrder{CommandID: "c1", OrderID: "o1", ParticipantID: "ann"}),
	} {
		if result.Rejected == nil || result.Rejected.Code != "COMMAND_ID_CONFLICT" {
			t.Errorf("%s: %+v", name, result)
		}
	}
	state, _ := s.OrderState("", "o1")
	if state.RemainingQuantity != "10" || state.Status != domain.OrderStatusAccepted {
		t.Fatalf("original order changed: %+v", state)
	}

	// Command ids belong to a participant.
	if result := s.SubmitOrder(sellTen("c1", "o2", "bob")); result.Accepted == nil {
		t.Fatalf("another participant's c1: %+v", result)
	}
}

func TestConcurrentDeliveriesRunOnce(t *testing.T) {
	s := app.NewService()
	results := make([]domain.SubmitOrderResult, 32)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() { results[i] = s.SubmitOrder(sellTen("c1", "o1", "ann")) })
	}
	wg.Wait()
	for _, result := range results {
		if !reflect.DeepEqual(results[0], result) {
			t.Fatalf("different answers: %+v and %+v", results[0], result)
		}
	}
	if results[0].Accepted == nil || s.RestingOrders("ACME", domain.SideSell) != 1 {
		t.Fatalf("want one accepted order, got %+v", results[0])
	}
}

// The memory of answers is bounded: an old one is dropped and its slot reused.
func TestOnlyRecentAnswersAreKept(t *testing.T) {
	s := app.NewService()
	s.SubmitOrder(sellTen("first", "o1", "ann"))
	for i := range 100_000 {
		s.CancelOrder(domain.CancelOrder{CommandID: strconv.Itoa(i), OrderID: "none", ParticipantID: "ann"})
	}
	if result := s.SubmitOrder(sellTen("first", "o1", "ann")); result.Rejected == nil || result.Rejected.Code != "DUPLICATE_ORDER_ID" {
		t.Fatalf("want the forgotten command run again and refused as a duplicate order, got %+v", result)
	}
}
