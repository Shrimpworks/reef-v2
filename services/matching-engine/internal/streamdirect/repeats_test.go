package streamdirect

import (
	"encoding/json"
	"testing"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
)

// A caller that got no answer sends the command again, and by then the first copy may be in the log as well.
func TestACommandThatArrivesAgainChangesNothing(t *testing.T) {
	submit := func(id, who string, side domain.Side, price string) logEntry {
		return entry(t, "SubmitOrder", domain.SubmitOrder{CommandID: "submit-" + id, OrderID: id, VenueSessionID: "s", InstrumentID: "ACME",
			ParticipantID: who, AccountID: "acct-" + who, Side: side, OrderType: "LIMIT", QuantityUnits: "5", LimitPrice: price,
			Currency: "USD", TimeInForce: "DAY"})
	}
	change := func(commandID, id, who, price string) logEntry {
		return entry(t, "ModifyOrder", domain.ModifyOrder{CommandID: commandID, OrderID: id, VenueSessionID: "s", InstrumentID: "ACME",
			ParticipantID: who, AccountID: "acct-" + who, QuantityUnits: "5", LimitPrice: price})
	}
	cancel := func(commandID, id, who string) logEntry {
		return entry(t, "CancelOrder", domain.CancelOrder{CommandID: commandID, OrderID: id, VenueSessionID: "s", InstrumentID: "ACME",
			ParticipantID: who, AccountID: "acct-" + who})
	}
	sell, buy := submit("sell", "ann", domain.SideSell, "10"), submit("buy", "bob", domain.SideBuy, "10")
	for name, log := range map[string][]logEntry{
		"an order that trades":                    {sell, buy, buy},
		"a change that was changed again since":   {sell, change("up", "sell", "ann", "12"), change("down", "sell", "ann", "9"), change("up", "sell", "ann", "12")},
		"an order that was refused, now possible": {sell, submit("self", "ann", domain.SideBuy, "10"), cancel("gone", "sell", "ann"), submit("self", "ann", domain.SideBuy, "10")},
		"a cancel that came too early":            {cancel("early", "sell", "ann"), sell, cancel("early", "sell", "ann")},
		"a finished order already forgotten":      {sell, cancel("c", "sell", "ann"), submit("z", "bob", domain.SideSell, "11"), cancel("o", "z", "bob"), sell},
	} {
		t.Run(name, func(t *testing.T) {
			for _, batchSize := range []int{1, 10} {
				options := []app.Option{stoppedClock, app.WithTerminalOrderRetentionLimit(1), app.WithSelfTradePreventionMode(app.SelfTradePreventionCancelNewest)}
				once := newLane(&laneBroker{log: log[:len(log)-1]}, batchSize, options...)
				again := newLane(&laneBroker{log: log}, batchSize, options...)
				for _, l := range []*lane{once, again} {
					for l.broker.committed < len(l.broker.log) {
						if _, err := l.process(batchSize, commits); err != nil {
							t.Fatal(err)
						}
					}
				}
				last := again.broker.visible[len(log)-1]
				if last.Result.Rejected == nil || last.Result.Rejected.Code != "DUPLICATE_COMMAND" {
					t.Errorf("the repeat got %+v", last.Result)
				}
				a, _ := json.Marshal(engineState(again.service))
				if b, _ := json.Marshal(engineState(once.service)); string(a) != string(b) {
					t.Errorf("the repeat changed something:\nonce  %s\nagain %s", b, a)
				}
			}
		})
	}
}

// An id belongs to who sent it, and a command without one cannot be recognised.
func TestOnlyTheSameCommandIsARepeat(t *testing.T) {
	recent := newRecentCommands(10)
	for _, id := range [][3]string{{"run", "ann", "c1"}, {"run", "bob", "c1"}, {"other", "ann", "c1"}, {"run", "ann", "c2"}, {"runann", "", "c1"}} {
		if recent.isRepeat(id[0], id[1], id[2]) {
			t.Errorf("%v was taken for another command", id)
		}
		if !recent.isRepeat(id[0], id[1], id[2]) {
			t.Errorf("%v was not recognised", id)
		}
	}
	if recent.isRepeat("run", "ann", "") || recent.isRepeat("run", "ann", "") {
		t.Error("commands without an id were taken for one another")
	}
}

func entry(t *testing.T, kind string, command any) logEntry {
	data, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	return logEntry{"cmd.s.ACME." + kind, data}
}
