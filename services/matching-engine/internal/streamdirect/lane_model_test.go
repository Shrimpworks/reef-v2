// Model-based (state machine) tests for the fast path. A lane reads commands from
// a log, matches them in batches and publishes the results, while the broker
// fails, batches turn out too large, and the engine crashes and recovers. None of
// that may show: the published results must be exactly those of running the log
// once, in order, one command at a time. A command that arrives again is refused,
// and everything else goes as if it had arrived once.
//
// internal/app/model_test.go checks that one command at a time is itself right.
package streamdirect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
	"pgregory.net/rapid"
)

// ---- the broker: what survives a crash ----

type logEntry struct {
	subject string
	data    []byte
}

type laneBroker struct {
	log       []logEntry
	committed int                  // offset of the next command to process
	visible   []CommandOutcomeFact // published results, in order
	batches   []VenueEventBatch    // the same, as they were published
}

func (b *laneBroker) commit(batch VenueEventBatch, deliveries []CommandDelivery) error {
	for i, d := range deliveries {
		if got, want := d.StreamSequence(), uint64(b.committed+i+1); got != want {
			return fmt.Errorf("batch does not continue the log: command %d, want %d", got, want)
		}
	}
	b.visible = append(b.visible, batch.Outcomes...)
	b.batches = append(b.batches, batch)
	b.committed += len(deliveries)
	return nil
}

func (b *laneBroker) delivery(offset int, nak func(int)) CommandDelivery {
	e := b.log[offset]
	return &laneDelivery{fakeDelivery{subject: e.subject, data: e.data, seq: uint64(offset + 1)}, func() { nak(offset) }}
}

func (b *laneBroker) ReplayCommitted(_ context.Context, batchSize int, apply func([]CommandDelivery) error) (int, error) {
	for from := 0; from < b.committed; from += batchSize {
		var batch []CommandDelivery
		for i := from; i < min(from+batchSize, b.committed); i++ {
			batch = append(batch, b.delivery(i, func(int) {}))
		}
		if err := apply(batch); err != nil {
			return from, err
		}
	}
	return b.committed, nil
}

type laneDelivery struct {
	fakeDelivery
	nak func()
}

func (d *laneDelivery) Nak() error { d.nak(); return nil }

type laneSource struct {
	broker *laneBroker
	next   int
}

func (s *laneSource) Fetch(_ context.Context, batchSize int, _ time.Duration) ([]CommandDelivery, error) {
	var out []CommandDelivery
	for len(out) < batchSize && s.next < len(s.broker.log) {
		out = append(out, s.broker.delivery(s.next, func(offset int) { s.next = min(s.next, offset) }))
		s.next++
	}
	return out, nil
}

// lanePublisher is the Kafka transaction: results and offset become visible
// together, or not at all, or the engine cannot tell which.
type lanePublisher struct {
	broker *laneBroker
	fits   int // commands whose results fit in one message
	then   func(commit func() error) error
}

func (p *lanePublisher) PublishEventBatch(context.Context, VenueEventBatch) error {
	return errors.New("the lane must use the transaction")
}

func (p *lanePublisher) PublishEventBatchAndAck(_ context.Context, batch VenueEventBatch, deliveries []CommandDelivery) (int, error) {
	if len(batch.Outcomes) > p.fits {
		return 0, &EventBatchTooLargeError{Bytes: len(batch.Outcomes), Limit: p.fits}
	}
	if err := p.then(func() error { return p.broker.commit(batch, deliveries) }); err != nil {
		return 0, err
	}
	return len(deliveries), nil
}

func commits(commit func() error) error { return commit() }
func aborts(func() error) error         { return errors.New("broker unavailable") }
func commitsWithoutTellingUs(commit func() error) error {
	if err := commit(); err != nil {
		return err
	}
	return abortsWithoutTellingUs(nil)
}
func abortsWithoutTellingUs(func() error) error {
	return &fatalProcessorError{cause: errors.New("commit reply lost"), preserveMutations: true}
}

// ---- a lane, and the same log run one command at a time ----

type lane struct {
	broker    *laneBroker
	service   *app.Service
	processor *Processor
	publisher *lanePublisher
	batchSize int
	remembers int // commands a repeat is recognised among; 0 is the engine's own number
	options   []app.Option
}

func newLane(broker *laneBroker, batchSize int, options ...app.Option) *lane {
	l := &lane{broker: broker, batchSize: batchSize, options: options}
	if err := l.restart(); err != nil {
		panic(err)
	}
	return l
}

// restart throws away everything the engine held in memory and recovers.
func (l *lane) restart() error {
	l.service = app.NewService(l.options...)
	l.publisher = &lanePublisher{broker: l.broker}
	l.processor = NewProcessor(l.service, &laneSource{broker: l.broker, next: l.broker.committed}, l.publisher,
		ProcessorConfig{ShardID: "engine-0", BatchSize: l.batchSize})
	l.processor.growAfter, l.processor.reprobeAfter = 2, 4 // so that short runs reach both
	if l.remembers > 0 {
		l.processor.recent = newRecentCommands(l.remembers)
	}
	_, err := l.processor.RestoreCommitted(context.Background(), l.broker)
	return err
}

func (l *lane) process(fits int, then func(func() error) error) (int, error) {
	l.publisher.fits, l.publisher.then = fits, then
	return l.processor.ProcessOnce(context.Background())
}

type laneMachine struct {
	lane, alone *lane
	commands    int
	checked     int
	recent      []string // ids of the last commands that were not repeats
}

// A command without a time gets the clock's.
var stoppedClock = app.WithClock(func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) })

func newLaneMachine(t *rapid.T) *laneMachine {
	options := []app.Option{
		stoppedClock,
		app.WithSelfTradePreventionMode(rapid.SampledFrom([]app.SelfTradePreventionMode{
			app.SelfTradePreventionCancelNewest, app.SelfTradePreventionCancelOldest}).Draw(t, "mode")),
		// Finished orders are forgotten after this many, which must not depend on
		// where batches are cut either. Zero keeps them all.
		app.WithTerminalOrderRetentionLimit(rapid.SampledFrom([]int{0, 1, 3}).Draw(t, "retention")),
	}
	m := &laneMachine{
		lane:  newLane(&laneBroker{}, rapid.IntRange(1, 12).Draw(t, "batchSize"), options...),
		alone: newLane(&laneBroker{}, 1, options...),
	}
	m.lane.remembers = rapid.SampledFrom([]int{1, 3, 1000}).Draw(t, "remembers")
	m.alone.remembers = m.lane.remembers
	for _, l := range []*lane{m.lane, m.alone} {
		if err := l.restart(); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

func (m *laneMachine) check(t *rapid.T) {
	published := m.lane.broker.visible
	if len(published) != m.lane.broker.committed {
		t.Fatalf("%d results published for %d commands", len(published), m.lane.broker.committed)
	}
	for ; m.checked < len(published); m.checked++ {
		entry, got := m.lane.broker.log[m.checked], published[m.checked]
		id := bestEffortCommandID(entry.data)
		repeat := slices.Contains(m.recent, id)
		if r := got.Result.Rejected; repeat != (r != nil && r.Code == "DUPLICATE_COMMAND") || repeat && (got.CommandID != id || got.Status != "rejected") {
			t.Fatalf("command %d, %s, is a repeat: %v, but got %s", m.checked+1, id, repeat, asJSON(t, got))
		}
		if repeat {
			continue
		}
		if id != "" {
			m.recent = append(m.recent, id)
			m.recent = m.recent[max(0, len(m.recent)-m.lane.remembers):]
		}
		m.alone.broker.log = append(m.alone.broker.log, entry)
		if _, err := m.alone.process(1, commits); err != nil {
			t.Fatalf("one at a time: %v", err)
		}
		want := m.alone.broker.visible[len(m.alone.broker.visible)-1]
		want.StreamSequence = got.StreamSequence
		if a, b := asJSON(t, got), asJSON(t, want); a != b {
			t.Fatalf("command %d:\npublished       %s\none at a time   %s", m.checked+1, a, b)
		}
	}
	if a, b := asJSON(t, engineState(m.lane.service)), asJSON(t, engineState(m.alone.service)); a != b {
		t.Fatalf("engine state after %d commands:\nlane            %s\none at a time   %s", m.checked, a, b)
	}
}

// engineState leaves out books that hold nothing: a batch that was undone may
// have opened one.
func engineState(s *app.Service) app.Snapshot {
	snapshot := s.Snapshot()
	used := map[string]bool{}
	for _, o := range snapshot.Orders {
		used[app.BookScope{RunID: o.RunID, VenueSessionID: o.VenueSessionID, InstrumentID: o.InstrumentID}.Key()] = true
	}
	for key := range snapshot.Books {
		if !used[key] {
			delete(snapshot.Books, key)
		}
	}
	snapshot.Metadata, snapshot.Checksum = app.SnapshotMetadata{}, ""
	return snapshot
}

func asJSON(t rapid.TB, v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Small pools on purpose, so that orders cross, repeat ids and hit themselves.
func drawCommand(t *rapid.T, number int) (string, any) {
	id := rapid.SampledFrom([]string{"o0", "o1", "o2", "o3", "o4", "o5", "o6", "o7"}).Draw(t, "order")
	run := rapid.SampledFrom([]string{"run-1", "run-1", "run-2"}).Draw(t, "run")
	instrument := rapid.SampledFrom([]string{"ACME", "ACME", "BETA"}).Draw(t, "instrument")
	who := rapid.SampledFrom([]string{"ann", "bob"}).Draw(t, "who")
	quantity := fmt.Sprint(rapid.IntRange(1, 9).Draw(t, "quantity"))
	price := fmt.Sprint(rapid.IntRange(9, 11).Draw(t, "price"))
	at := time.Date(2026, 1, 2, 3, 4, number, 0, time.UTC).Format(time.RFC3339)
	commandID := fmt.Sprintf("c%d", number)
	subject := "reef.cmd.v1.p00.session-1." + instrument + "."
	switch rapid.SampledFrom([]string{"submit", "submit", "submit", "cancel", "modify"}).Draw(t, "kind") {
	case "submit":
		return subject + "SubmitOrder", domain.SubmitOrder{CommandID: commandID, OccurredAt: at, OrderID: id, RunID: run,
			VenueSessionID: "session-1", InstrumentID: instrument, ParticipantID: who, AccountID: "acct-" + who,
			Side:      rapid.SampledFrom([]domain.Side{domain.SideBuy, domain.SideSell}).Draw(t, "side"),
			OrderType: "LIMIT", QuantityUnits: quantity, LimitPrice: price, Currency: "USD",
			TimeInForce: rapid.SampledFrom([]string{"DAY", "DAY", "IOC"}).Draw(t, "tif")}
	case "cancel":
		return subject + "CancelOrder", domain.CancelOrder{CommandID: commandID, OccurredAt: at, OrderID: id, RunID: run,
			VenueSessionID: "session-1", InstrumentID: instrument, ParticipantID: who, AccountID: "acct-" + who}
	default:
		return subject + "ModifyOrder", domain.ModifyOrder{CommandID: commandID, OccurredAt: at, OrderID: id, RunID: run,
			VenueSessionID: "session-1", InstrumentID: instrument, ParticipantID: who, AccountID: "acct-" + who,
			QuantityUnits: quantity, LimitPrice: price}
	}
}

func (m *laneMachine) actions() map[string]func(*rapid.T) {
	broker := m.lane.broker
	fits := rapid.IntRange(1, 12)
	return map[string]func(*rapid.T){
		"commands arrive": func(t *rapid.T) {
			for range rapid.IntRange(1, 8).Draw(t, "count") {
				m.commands++
				subject, command := drawCommand(t, m.commands)
				broker.log = append(broker.log, logEntry{subject, []byte(asJSON(t, command))})
			}
		},
		"rubbish arrives": func(t *rapid.T) {
			broker.log = append(broker.log, logEntry{
				"reef.cmd.v1.p00.session-1.ACME." + rapid.SampledFrom([]string{"SubmitOrder", "CancelOrder", "ModifyOrder", "Dance"}).Draw(t, "kind"),
				[]byte(rapid.SampledFrom([]string{"", "{", "[]", `{"commandId":7}`, `{"quantityUnits":{}}`, `{}`}).Draw(t, "data")),
			})
		},
		"a command arrives again": func(t *rapid.T) {
			if len(broker.log) == 0 {
				t.Skip("nothing sent yet")
			}
			broker.log = append(broker.log, broker.log[rapid.IntRange(0, len(broker.log)-1).Draw(t, "earlier")])
		},
		"process": func(t *rapid.T) {
			if _, err := m.lane.process(fits.Draw(t, "fits"), commits); err != nil && !isEventBatchTooLarge(err) {
				t.Fatal(err)
			}
		},
		"publish fails": func(t *rapid.T) {
			if n, err := m.lane.process(fits.Draw(t, "fits"), aborts); n > 0 && err == nil {
				t.Fatal("a failed publish was not reported")
			}
		},
		"commit reply lost": func(t *rapid.T) {
			then := abortsWithoutTellingUs
			if rapid.Bool().Draw(t, "committed") {
				then = commitsWithoutTellingUs
			}
			_, err := m.lane.process(fits.Draw(t, "fits"), then)
			var fatal *fatalProcessorError
			if !errors.As(err, &fatal) {
				return // nothing to process, or the batch was too large to send
			}
			if err := m.lane.restart(); err != nil {
				t.Fatal(err)
			}
		},
		"crash": func(t *rapid.T) {
			if err := m.lane.restart(); err != nil {
				t.Fatal(err)
			}
		},
		"": m.check,
	}
}

func laneProperty(t *rapid.T) {
	m := newLaneMachine(t)
	t.Repeat(m.actions())
	// Once the broker behaves, the lane must catch up.
	for range 4*len(m.lane.broker.log) + 10 {
		if _, err := m.lane.process(1, commits); err != nil && !isEventBatchTooLarge(err) {
			t.Fatal(err)
		}
	}
	if m.lane.broker.committed != len(m.lane.broker.log) {
		t.Fatalf("lane is stuck at %d of %d commands", m.lane.broker.committed, len(m.lane.broker.log))
	}
	m.check(t)
}

func TestLaneMatchesOneCommandAtATime(t *testing.T) { rapid.Check(t, laneProperty) }

// The same property driven by Go's coverage-guided fuzzer:
//
//	go test ./internal/streamdirect -run='^$' -fuzz=FuzzLaneMatchesOneCommandAtATime -fuzztime=60s
func FuzzLaneMatchesOneCommandAtATime(f *testing.F) { f.Fuzz(rapid.MakeFuzz(laneProperty)) }

// The fast path and the direct calls the model test covers must give the same
// answers, so that what is proven for one holds for the other.
func TestLaneAgreesWithDirectCalls(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		direct := app.NewService()
		l := newLane(&laneBroker{}, rapid.IntRange(1, 12).Draw(t, "batchSize"))
		var want []domain.SubmitOrderResult
		for i := range rapid.IntRange(1, 60).Draw(t, "commands") {
			subject, command := drawCommand(t, i)
			l.broker.log = append(l.broker.log, logEntry{subject, []byte(asJSON(t, command))})
			switch c := command.(type) {
			case domain.SubmitOrder:
				want = append(want, direct.SubmitOrder(c))
			case domain.CancelOrder:
				want = append(want, direct.CancelOrder(c))
			case domain.ModifyOrder:
				want = append(want, direct.ModifyOrder(c))
			}
		}
		for l.broker.committed < len(l.broker.log) {
			if _, err := l.process(12, commits); err != nil {
				t.Fatal(err)
			}
		}
		for i, got := range l.broker.visible {
			got.Result.AcceptedOrder, got.Result.RunID = nil, "" // only the fast path adds these, for its readers
			if a, b := asJSON(t, got.Result), asJSON(t, want[i]); a != b {
				t.Fatalf("command %d %s:\nfast path %s\ndirect    %s", i, l.broker.log[i].data, a, b)
			}
		}
		if a, b := asJSON(t, engineState(l.service)), asJSON(t, engineState(direct)); a != b {
			t.Fatalf("engine state:\nfast path %s\ndirect    %s", a, b)
		}
	})
}

// Whatever bytes arrive, each command gets exactly one result, undoing a batch
// restores the engine exactly, and the orders around it still trade.
//
//	go test ./internal/streamdirect -run='^$' -fuzz=FuzzAnyBytesGetOneResult -fuzztime=60s
func FuzzAnyBytesGetOneResult(f *testing.F) {
	order := `{"commandId":"c2","orderId":"%s","runId":"","venueSessionId":"%s","instrumentId":"%s","participantId":"cat","accountId":"acct-cat","side":"%s","orderType":"LIMIT","quantityUnits":"%s","limitPrice":"10","currency":"USD","timeInForce":"DAY"}`
	for _, kind := range []string{"SubmitOrder", "CancelOrder", "ModifyOrder", "Dance", ""} {
		for _, data := range []string{"", "{", "null", `{"commandId":7}`,
			fmt.Sprintf(order, "x", "s", "ACME", "BUY", "3"), fmt.Sprintf(order, "sell", "s", "ACME", "SELL", "-3"),
			fmt.Sprintf(order, "x", "elsewhere", "BETA", "BUY", "99999999999999999999")} {
			f.Add(kind, []byte(data))
		}
	}
	side := func(id, who string, side domain.Side) []byte {
		b, _ := json.Marshal(domain.SubmitOrder{CommandID: "c-" + id, OrderID: id, VenueSessionID: "s", InstrumentID: "ACME",
			ParticipantID: who, AccountID: "acct-" + who, Side: side, OrderType: "LIMIT", QuantityUnits: "5", LimitPrice: "10",
			Currency: "USD", TimeInForce: "DAY"})
		return b
	}
	f.Fuzz(func(t *testing.T, kind string, data []byte) {
		l := newLane(&laneBroker{log: []logEntry{{"cmd.s.ACME.SubmitOrder", side("sell", "ann", domain.SideSell)}}}, 10, stoppedClock)
		if _, err := l.process(10, commits); err != nil {
			t.Fatal(err)
		}
		before, _ := json.Marshal(engineState(l.service))
		l.broker.log = append(l.broker.log, logEntry{"cmd.s.ACME." + kind, data},
			logEntry{"cmd.s.ACME.SubmitOrder", side("buy", "bob", domain.SideBuy)})

		if _, err := l.process(10, aborts); err == nil {
			t.Fatal("a failed publish was not reported")
		}
		if after, _ := json.Marshal(engineState(l.service)); string(after) != string(before) {
			t.Fatalf("undoing the batch left a trace:\nbefore %s\nafter  %s", before, after)
		}
		if _, err := l.process(10, commits); err != nil {
			t.Fatal(err)
		}
		if len(l.broker.visible) != 3 {
			t.Fatalf("%d results for 3 commands", len(l.broker.visible))
		}
		if l.broker.visible[2].Result.Accepted == nil && l.broker.visible[2].Result.Rejected == nil {
			t.Fatal("the order after it got no answer")
		}
	})
}
