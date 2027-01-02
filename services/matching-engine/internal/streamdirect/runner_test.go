package streamdirect

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dills122/reef/services/matching-engine/internal/app"
)

func TestStartRunnerRequiresPartitions(t *testing.T) {
	_, err := StartRunner(context.Background(), app.NewService(), RuntimeConfig{}, &Recovery{})
	if err == nil {
		t.Fatal("expected error when no partitions are configured")
	}
}

func TestStartRunnerWithRetrySucceedsImmediately(t *testing.T) {
	calls := 0
	start := func(context.Context, *app.Service, RuntimeConfig) (*Runner, error) {
		calls++
		return &Runner{}, nil
	}
	runner, err := startRunnerWithRetry(context.Background(), app.NewService(), RuntimeConfig{}, start)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if runner == nil {
		t.Fatal("expected a runner")
	}
	if calls != 1 {
		t.Fatalf("expected exactly one start call, got %d", calls)
	}
}

func TestStartRunnerWithRetryRetriesThenSucceeds(t *testing.T) {
	calls := 0
	start := func(context.Context, *app.Service, RuntimeConfig) (*Runner, error) {
		calls++
		if calls < 3 {
			return nil, errors.New("not ready yet")
		}
		return &Runner{}, nil
	}
	config := RuntimeConfig{ConnectTimeout: 5 * time.Second}
	runner, err := startRunnerWithRetry(context.Background(), app.NewService(), config, start)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if runner == nil {
		t.Fatal("expected a runner after retries")
	}
	if calls != 3 {
		t.Fatalf("expected three start attempts, got %d", calls)
	}
}

func TestStartRunnerWithRetryDoesNotRetryFatalRecoveryFailure(t *testing.T) {
	calls := 0
	start := func(context.Context, *app.Service, RuntimeConfig) (*Runner, error) {
		calls++
		return nil, &fatalStartupError{cause: errors.New("command history truncated")}
	}
	_, err := startRunnerWithRetry(context.Background(), app.NewService(), RuntimeConfig{ConnectTimeout: time.Minute}, start)
	if err == nil {
		t.Fatal("expected fatal recovery error")
	}
	if calls != 1 {
		t.Fatalf("fatal recovery error must not retry partially restored state, calls=%d", calls)
	}
}

func TestStartRunnerWithRetryTimesOut(t *testing.T) {
	start := func(context.Context, *app.Service, RuntimeConfig) (*Runner, error) {
		return nil, errors.New("always fails")
	}
	config := RuntimeConfig{ConnectTimeout: 10 * time.Millisecond}
	_, err := startRunnerWithRetry(context.Background(), app.NewService(), config, start)
	if err == nil {
		t.Fatal("expected timeout error")
	}
}

func TestStartRunnerWithRetryHonorsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	start := func(context.Context, *app.Service, RuntimeConfig) (*Runner, error) {
		cancel()
		return nil, errors.New("still failing")
	}
	config := RuntimeConfig{ConnectTimeout: time.Minute}
	_, err := startRunnerWithRetry(ctx, app.NewService(), config, start)
	if err == nil {
		t.Fatal("expected error when context is cancelled while waiting to retry")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// replayFunc is a lane's log, as far as a restart is concerned.
type replayFunc func(ctx context.Context, apply func([]CommandDelivery) error) (int, error)

func (f replayFunc) ReplayCommitted(ctx context.Context, _ int, apply func([]CommandDelivery) error) (int, error) {
	return f(ctx, apply)
}
func (f replayFunc) committedCommands() int64 { return 2 }

func lanesToRestore(logs ...replayFunc) []kafkaRunnerLane {
	lanes := make([]kafkaRunnerLane, len(logs))
	for partition, log := range logs {
		lanes[partition] = kafkaRunnerLane{partition, log, NewProcessor(app.NewService(), &fakeSource{}, &fakePublisher{}, ProcessorConfig{Partition: partition})}
	}
	return lanes
}

func TestLanesAreRestoredSideBySide(t *testing.T) {
	var reading sync.WaitGroup
	reading.Add(2)
	recovery := &Recovery{}
	log := func(ctx context.Context, apply func([]CommandDelivery) error) (int, error) {
		reading.Done()
		reading.Wait() // for the other lane
		if got := recovery.String(); !strings.HasSuffix(got, "of 4 commands read back") {
			t.Errorf("while reading: %q", got)
		}
		return 2, apply([]CommandDelivery{newFakeDelivery("cmd.s.ACME.CancelOrder", 1, map[string]string{}), newFakeDelivery("cmd.s.ACME.CancelOrder", 2, map[string]string{})})
	}
	done := make(chan error, 1)
	go func() { done <- restoreLanes(context.Background(), lanesToRestore(log, log), recovery) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the second lane waits for the first")
	}
	if got, want := recovery.String(), "4 of 4 commands read back"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestALaneThatCannotBeRestoredStopsTheOthers(t *testing.T) {
	err := restoreLanes(context.Background(), lanesToRestore(
		func(ctx context.Context, _ func([]CommandDelivery) error) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		},
		func(context.Context, func([]CommandDelivery) error) (int, error) {
			return 0, errors.New("orders are missing")
		},
	), &Recovery{})
	if err == nil || err.Error() != "orders are missing" {
		t.Fatalf("want the reason, got %v", err)
	}
}

func TestRunnerStopIsNilSafe(t *testing.T) {
	var runner *Runner
	runner.Stop() // must not panic
}

// Before the lanes run there are none to report, which is an empty list for whoever reads it.
func TestRunnerSnapshotsIsNilSafe(t *testing.T) {
	var runner *Runner
	if snapshots := runner.Snapshots(); snapshots == nil || len(snapshots) != 0 {
		t.Fatalf("expected an empty list for nil runner, got %#v", snapshots)
	}
}

func TestRunnerStopCancelsAndClosesResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	closed := false
	runner := &Runner{
		cancel: cancel,
		close:  func() { closed = true },
	}

	processor := NewProcessor(app.NewService(), &fakeSource{}, &fakePublisher{}, ProcessorConfig{
		ShardID:   "engine-test",
		Partition: 2,
	})
	runner.processors = append(runner.processors, processor)
	runner.wg.Add(1)
	go func() {
		defer runner.wg.Done()
		<-ctx.Done()
	}()

	runner.Stop()

	if ctx.Err() == nil {
		t.Fatal("expected Stop to cancel the runner context")
	}
	if !closed {
		t.Fatal("expected Stop to invoke close")
	}

	snapshots := runner.Snapshots()
	if len(snapshots) != 1 {
		t.Fatalf("expected one snapshot, got %d", len(snapshots))
	}
	if snapshots[0].ShardID != "engine-test" || snapshots[0].Partition != 2 {
		t.Fatalf("unexpected snapshot %#v", snapshots[0])
	}
}

func TestRunnerStopWithoutCloseFunc(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	runner := &Runner{cancel: cancel}
	_ = ctx
	runner.Stop() // close is nil; must not panic
}

// One lane that stops takes the whole engine with it. Its orders would otherwise wait unseen while the rest goes on.
func TestOneStoppedLaneStopsTheEngine(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runner := newRunner(cancel)
	healthy := NewProcessor(app.NewService(), &fakeSource{}, &fakePublisher{}, ProcessorConfig{PollInterval: time.Millisecond})
	broken := NewProcessor(app.NewService(), &fakeSource{fetchErr: &fatalProcessorError{cause: errors.New("shut out")}}, &fakePublisher{}, ProcessorConfig{})
	runner.startLane(ctx, 0, healthy)
	select {
	case err := <-runner.Failed():
		t.Fatalf("a healthy lane stopped the engine: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	runner.startLane(ctx, 1, broken)
	select {
	case err := <-runner.Failed():
		if !strings.Contains(err.Error(), "partition 1") || !strings.Contains(err.Error(), "shut out") {
			t.Fatalf("the reason does not say what stopped: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nobody was told that the lane stopped")
	}
	if ctx.Err() == nil {
		t.Fatal("the other lanes go on")
	}
	runner.Stop()
}

func TestStoppingTheEngineOnPurposeIsNoFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	runner := newRunner(cancel)
	runner.startLane(ctx, 0, NewProcessor(app.NewService(), &fakeSource{}, &fakePublisher{}, ProcessorConfig{PollInterval: time.Millisecond}))
	runner.Stop()
	select {
	case err := <-runner.Failed():
		t.Fatalf("reported as a failure: %v", err)
	default:
	}
}

func TestRunnerReportsALaneInTroubleUntilItRecovers(t *testing.T) {
	now := time.Now()
	source := &fakeSource{}
	processor := NewProcessor(app.NewService(), source, &fakePublisher{}, ProcessorConfig{Partition: 7})
	processor.now = func() time.Time { return now }
	runner := &Runner{processors: []*Processor{processor}}
	if err := runner.Trouble(); err != nil {
		t.Fatalf("nothing went wrong yet: %v", err)
	}
	processor.recordFailure(&EventBatchTooLargeError{Bytes: 2, Limit: 1})
	if err := runner.Trouble(); err != nil {
		t.Fatalf("splitting a batch is no trouble: %v", err)
	}
	processor.recordFailure(errors.New("no broker"))
	if err := runner.Trouble(); err == nil || !strings.Contains(err.Error(), "partition 7") || !strings.Contains(err.Error(), "no broker") {
		t.Fatalf("want partition 7 and its error, got %v", err)
	}
	now = now.Add(troubleLasts)
	if err := runner.Trouble(); err != nil {
		t.Fatalf("still in trouble long after the last error: %v", err)
	}
	var none *Runner
	if err := none.Trouble(); err != nil {
		t.Fatal(err)
	}
}
