// Model-based (state machine) tests. A deliberately naive matcher runs beside the
// real engine on random submit, cancel and modify commands. They must agree on
// every result and on every order's state after every step.
package app_test

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
	"pgregory.net/rapid"
)

const occurredAt = "2026-01-02T03:04:05Z"

// ---- the naive model: a map of orders, scanned in full every time ----

type modelOrder struct {
	id, participant, account   string
	side                       domain.Side
	original, remaining, price int64
	priority                   int
	cancelled                  bool
}

func (o *modelOrder) resting() bool { return !o.cancelled && o.remaining > 0 }

func (o *modelOrder) status() domain.OrderStatus {
	switch {
	case o.cancelled:
		return domain.OrderStatusCancelled
	case o.remaining == o.original:
		return domain.OrderStatusAccepted
	case o.remaining == 0:
		return domain.OrderStatusFilled
	default:
		return domain.OrderStatusPartiallyFilled
	}
}

type modelTrade struct {
	buy, sell       string
	quantity, price int64
}

type outcome struct {
	rejected  string // empty when accepted
	trades    []modelTrade
	cancelled int64 // immediate-or-cancel remainder
}

type model struct {
	mode     app.SelfTradePreventionMode
	orders   map[string]*modelOrder
	priority int
}

// best returns the resting order an incoming order would hit next.
func (m *model) best(incoming *modelOrder, skip map[string]bool) *modelOrder {
	var best *modelOrder
	for _, o := range m.orders {
		if !o.resting() || o.side == incoming.side || o.id == incoming.id || skip[o.id] {
			continue
		}
		if incoming.side == domain.SideBuy && o.price > incoming.price {
			continue
		}
		if incoming.side == domain.SideSell && o.price < incoming.price {
			continue
		}
		better := best == nil
		if best != nil {
			switch {
			case o.price != best.price && incoming.side == domain.SideBuy:
				better = o.price < best.price
			case o.price != best.price:
				better = o.price > best.price
			default:
				better = o.priority < best.priority
			}
		}
		if better {
			best = o
		}
	}
	return best
}

// selfMatches lists the resting orders of the same owner that the incoming
// order could reach before it is filled.
func (m *model) selfMatches(incoming *modelOrder) []*modelOrder {
	var found []*modelOrder
	seen := map[string]bool{}
	for remaining := incoming.remaining; remaining > 0; {
		o := m.best(incoming, seen)
		if o == nil {
			break
		}
		seen[o.id] = true
		if o.participant == incoming.participant || o.account == incoming.account {
			found = append(found, o)
			continue
		}
		remaining -= o.remaining
	}
	return found
}

// preventSelfTrade reports false when the incoming order must be rejected.
func (m *model) preventSelfTrade(incoming *modelOrder) bool {
	found := m.selfMatches(incoming)
	if len(found) == 0 {
		return true
	}
	if m.mode != app.SelfTradePreventionCancelOldest {
		return false
	}
	for _, o := range found {
		o.remaining, o.cancelled = 0, true
	}
	return true
}

func (m *model) match(incoming *modelOrder) []modelTrade {
	var trades []modelTrade
	for incoming.remaining > 0 {
		o := m.best(incoming, nil)
		if o == nil {
			break
		}
		quantity := min(incoming.remaining, o.remaining)
		trade := modelTrade{buy: incoming.id, sell: o.id, quantity: quantity, price: o.price}
		if incoming.side == domain.SideSell {
			trade.buy, trade.sell = o.id, incoming.id
		}
		trades = append(trades, trade)
		incoming.remaining -= quantity
		o.remaining -= quantity
	}
	return trades
}

func (m *model) submit(o *modelOrder, timeInForce string) outcome {
	if _, taken := m.orders[o.id]; taken {
		return outcome{rejected: "DUPLICATE_ORDER_ID"}
	}
	if !m.preventSelfTrade(o) {
		return outcome{rejected: "SELF_TRADE_PREVENTION"}
	}
	m.priority++
	o.priority = m.priority
	result := outcome{trades: m.match(o)}
	m.orders[o.id] = o
	if timeInForce == "IOC" && o.remaining > 0 {
		result.cancelled = o.remaining
		o.remaining, o.cancelled = 0, true
	}
	return result
}

func (m *model) find(id, participant, account string) (*modelOrder, string) {
	o, ok := m.orders[id]
	if !ok {
		return nil, "NOT_FOUND"
	}
	if o.participant != participant || o.account != account {
		return nil, "ORDER_CONTEXT_MISMATCH"
	}
	return o, ""
}

func (m *model) cancel(id, participant, account string) outcome {
	o, code := m.find(id, participant, account)
	if code != "" {
		return outcome{rejected: code}
	}
	if !o.resting() {
		return outcome{rejected: "INVALID_STATE"}
	}
	o.remaining, o.cancelled = 0, true
	return outcome{}
}

func (m *model) modify(id, participant, account string, quantity, price int64) outcome {
	o, code := m.find(id, participant, account)
	if code != "" {
		return outcome{rejected: code}
	}
	if !o.resting() {
		return outcome{rejected: "INVALID_STATE"}
	}
	filled := o.original - o.remaining
	if quantity <= filled {
		return outcome{rejected: "VALIDATION_ERROR"}
	}
	// Changing the price or raising the quantity loses time priority.
	requeue := price != o.price || quantity > o.original
	if requeue {
		proposed := *o
		proposed.original, proposed.remaining, proposed.price = quantity, quantity-filled, price
		if !m.preventSelfTrade(&proposed) {
			return outcome{rejected: "SELF_TRADE_PREVENTION"}
		}
	}
	o.original, o.remaining, o.price = quantity, quantity-filled, price
	if !requeue {
		return outcome{}
	}
	m.priority++
	o.priority = m.priority
	return outcome{trades: m.match(o)}
}

// ---- driving both and comparing ----

type command struct {
	submit *domain.SubmitOrder
	cancel *domain.CancelOrder
	modify *domain.ModifyOrder
}

func apply(s *app.Service, c command) domain.SubmitOrderResult {
	switch {
	case c.submit != nil:
		return s.SubmitOrder(*c.submit)
	case c.cancel != nil:
		return s.CancelOrder(*c.cancel)
	default:
		return s.ModifyOrder(*c.modify)
	}
}

func number(v int64) string { return strconv.FormatInt(v, 10) }

// Small pools on purpose, so that orders cross, repeat ids and hit themselves.
var (
	ids    = rapid.SampledFrom([]string{"o0", "o1", "o2", "o3", "o4", "o5", "o6", "o7", "o8", "o9"})
	owners = rapid.SampledFrom([]string{"ann", "bob", "cat"})
	sides  = rapid.SampledFrom([]domain.Side{domain.SideBuy, domain.SideSell})
	prices = rapid.Int64Range(9, 12)
	sizes  = rapid.Int64Range(1, 20)
)

type machine struct {
	engine, twin *app.Service
	model        *model
	history      []command
	answers      []string // what each command in history was answered
}

func newMachine(mode app.SelfTradePreventionMode) *machine {
	return &machine{
		engine: app.NewService(app.WithSelfTradePreventionMode(mode)),
		twin:   app.NewService(app.WithSelfTradePreventionMode(mode)),
		model:  &model{mode: mode, orders: map[string]*modelOrder{}},
	}
}

// run applies one command to the engine, its twin and the model.
func (mc *machine) run(t *rapid.T, c command, want outcome) {
	got := apply(mc.engine, c)
	mc.answers = append(mc.answers, encode(t, got))

	// Same commands give byte-identical results, trade ids included.
	if a, b := encode(t, got), encode(t, apply(mc.twin, c)); a != b {
		t.Fatalf("not deterministic:\n%s\n%s", a, b)
	}

	if want.rejected != "" {
		if got.Rejected == nil || got.Rejected.Code != want.rejected {
			t.Fatalf("want rejection %s, got %s", want.rejected, encode(t, got))
		}
		if len(got.Trades) != 0 {
			t.Fatalf("a rejected command traded: %s", encode(t, got))
		}
		return
	}
	if got.Accepted == nil {
		t.Fatalf("want accepted, got %s", encode(t, got))
	}
	var trades []modelTrade
	for _, tr := range got.Trades {
		quantity, _ := strconv.ParseInt(tr.QuantityUnits, 10, 64)
		price, _ := strconv.ParseInt(tr.Price, 10, 64)
		trades = append(trades, modelTrade{tr.BuyOrderID, tr.SellOrderID, quantity, price})
	}
	if fmt.Sprint(trades) != fmt.Sprint(want.trades) {
		t.Fatalf("trades differ: engine %v, model %v", trades, want.trades)
	}
	var cancelled string
	if got.Cancelled != nil {
		cancelled = got.Cancelled.CancelledQuantityUnits
	}
	if (want.cancelled == 0 && cancelled != "") || (want.cancelled > 0 && cancelled != number(want.cancelled)) {
		t.Fatalf("cancelled remainder: engine %q, model %d", cancelled, want.cancelled)
	}
}

// check compares every order and asserts what must always hold.
func (mc *machine) check(t *rapid.T) {
	var bestBid, bestAsk int64
	for id, want := range mc.model.orders {
		got, ok := mc.engine.OrderState("", id)
		if !ok {
			t.Fatalf("engine lost order %s", id)
		}
		if got.Status != want.status() || got.RemainingQuantity != number(want.remaining) ||
			got.OriginalQuantity != number(want.original) || got.LimitPrice != number(want.price) {
			t.Fatalf("order %s: engine %+v, model %s remaining=%d original=%d price=%d",
				id, got, want.status(), want.remaining, want.original, want.price)
		}
		if want.resting() && want.side == domain.SideBuy && want.price > bestBid {
			bestBid = want.price
		}
		if want.resting() && want.side == domain.SideSell && (bestAsk == 0 || want.price < bestAsk) {
			bestAsk = want.price
		}
	}
	if bestBid != 0 && bestAsk != 0 && bestBid >= bestAsk {
		t.Fatalf("book is crossed: bid %d, ask %d", bestBid, bestAsk)
	}
}

func encode(t *rapid.T, v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func actions(mc *machine) map[string]func(*rapid.T) {
	// The context of an existing order, sometimes deliberately someone else's.
	contextFor := func(t *rapid.T, id string) (string, string) {
		if o, ok := mc.model.orders[id]; ok && rapid.IntRange(0, 9).Draw(t, "stranger") > 0 {
			return o.participant, o.account
		}
		who := owners.Draw(t, "who")
		return who, "acct-" + who
	}
	do := func(t *rapid.T, c command, want outcome) {
		mc.history = append(mc.history, c)
		mc.run(t, c, want)
	}
	return map[string]func(*rapid.T){
		"submit": func(t *rapid.T) {
			id, who := ids.Draw(t, "id"), owners.Draw(t, "who")
			side, price, size := sides.Draw(t, "side"), prices.Draw(t, "price"), sizes.Draw(t, "size")
			tif := rapid.SampledFrom([]string{"DAY", "DAY", "DAY", "IOC"}).Draw(t, "tif")
			want := mc.model.submit(&modelOrder{id: id, participant: who, account: "acct-" + who,
				side: side, original: size, remaining: size, price: price}, tif)
			do(t, command{submit: &domain.SubmitOrder{CommandID: "c" + number(int64(len(mc.history))),
				OccurredAt: occurredAt, OrderID: id, InstrumentID: "ACME", ParticipantID: who,
				AccountID: "acct-" + who, Side: side, QuantityUnits: number(size), LimitPrice: number(price),
				Currency: "USD", TimeInForce: tif}}, want)
		},
		"cancel": func(t *rapid.T) {
			id := ids.Draw(t, "id")
			who, account := contextFor(t, id)
			want := mc.model.cancel(id, who, account)
			do(t, command{cancel: &domain.CancelOrder{CommandID: "c" + number(int64(len(mc.history))),
				OccurredAt: occurredAt, OrderID: id, InstrumentID: "ACME", ParticipantID: who,
				AccountID: account}}, want)
		},
		"modify": func(t *rapid.T) {
			id := ids.Draw(t, "id")
			who, account := contextFor(t, id)
			size, price := sizes.Draw(t, "size"), prices.Draw(t, "price")
			want := mc.model.modify(id, who, account, size, price)
			do(t, command{modify: &domain.ModifyOrder{CommandID: "c" + number(int64(len(mc.history))),
				OccurredAt: occurredAt, OrderID: id, InstrumentID: "ACME", ParticipantID: who,
				AccountID: account, QuantityUnits: number(size), LimitPrice: number(price)}}, want)
		},
		"resend": func(t *rapid.T) {
			if len(mc.history) == 0 {
				t.Skip("nothing sent yet")
			}
			// The model does not move: a resent command must change nothing.
			i := rapid.IntRange(0, len(mc.history)-1).Draw(t, "earlier")
			if got := encode(t, apply(mc.engine, mc.history[i])); got != mc.answers[i] {
				t.Fatalf("resent command %d: first %s, now %s", i, mc.answers[i], got)
			}
			apply(mc.twin, mc.history[i])
		},
		"": mc.check,
	}
}

var modes = rapid.SampledFrom([]app.SelfTradePreventionMode{
	app.SelfTradePreventionCancelNewest, app.SelfTradePreventionCancelOldest,
})

func TestEngineAgreesWithTheModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		t.Repeat(actions(newMachine(modes.Draw(t, "mode"))))
	})
}

// The same property driven by Go's coverage-guided fuzzer:
//
//	go test ./internal/app -run='^$' -fuzz=FuzzEngineAgreesWithTheModel -fuzztime=60s
func FuzzEngineAgreesWithTheModel(f *testing.F) {
	f.Fuzz(rapid.MakeFuzz(func(t *rapid.T) {
		t.Repeat(actions(newMachine(modes.Draw(t, "mode"))))
	}))
}

// A service restored from a snapshot must behave exactly like one that never
// stopped.
func TestRestoredSnapshotContinuesIdentically(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		mode := modes.Draw(t, "mode")
		mc := newMachine(mode)
		t.Repeat(actions(mc))

		saved, err := json.Marshal(mc.engine.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		var snapshot app.Snapshot
		if err := json.Unmarshal(saved, &snapshot); err != nil {
			t.Fatal(err)
		}
		restored, ok := app.Restore(snapshot, app.WithSelfTradePreventionMode(mode))
		if !ok {
			t.Fatalf("snapshot refused: %s", saved)
		}
		mc.twin = restored // run() now compares the live engine with the restored one
		after := actions(mc)
		delete(after, "resend") // snapshots do not yet carry answered commands
		t.Repeat(after)
	})
}
