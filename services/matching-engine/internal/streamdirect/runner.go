package streamdirect

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dills122/reef/services/matching-engine/internal/app"
)

type Runner struct {
	cancel     context.CancelFunc
	processors []*Processor
	close      func()
	wg         sync.WaitGroup
	failed     chan error
}

func newRunner(cancel context.CancelFunc) *Runner {
	return &Runner{cancel: cancel, failed: make(chan error, 1)}
}

// startLane matches one partition's orders. If a lane stops by itself, it stops all of them: an engine that was shut
// out, or that cannot tell whether its last results were published, cannot go on, and the orders of a lane that
// stopped alone would wait without anybody noticing.
func (r *Runner) startLane(ctx context.Context, partition int, processor *Processor) {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		log.Printf("matching-engine direct stream partition=%d started", partition)
		if err := processor.Run(ctx); err != nil && ctx.Err() == nil {
			select {
			case r.failed <- fmt.Errorf("partition %d: %w", partition, err):
			default: // another lane was first
			}
			r.cancel()
		}
	}()
}

// Failed gives the reason once a lane stopped by itself. The engine has to be started again then.
func (r *Runner) Failed() <-chan error { return r.failed }

// Trouble says which lane met an error just now, if any.
func (r *Runner) Trouble() error {
	if r == nil {
		return nil
	}
	for _, processor := range r.processors {
		if err := processor.trouble(); err != nil {
			return err
		}
	}
	return nil
}

type fatalStartupError struct{ cause error }

func (e *fatalStartupError) Error() string { return e.cause.Error() }
func (e *fatalStartupError) Unwrap() error { return e.cause }

type kafkaRunnerLane struct {
	partition int
	source    committedLog
	processor *Processor
}

type committedLog interface {
	CommittedCommandReplayer
	committedCommands() int64
}

// Recovery tells how far the engine is with rebuilding its books from the log.
type Recovery struct{ done, total atomic.Int64 }

func (r *Recovery) String() string {
	return fmt.Sprintf("%d of %d commands read back", r.done.Load(), r.total.Load())
}

// StartRunner comes back once the books are rebuilt and the lanes run. Until then, recovery tells how far it is.
//
// newService makes the matching state, one for each partition. They share nothing: a partition's own log is all there
// is to rebuild it from, in any order with the others, and every order has to be decided again as it was.
func StartRunner(parent context.Context, newService func() *app.Service, config RuntimeConfig, recovery *Recovery) (*Runner, error) {
	if len(config.Partitions) == 0 {
		return nil, fmt.Errorf("matching-engine direct stream requires at least one partition")
	}
	return startRunnerWithRetry(parent, config, func() (*Runner, error) {
		return startKafkaRunner(parent, newService, config, recovery)
	})
}

func startRunnerWithRetry(parent context.Context, config RuntimeConfig, start func() (*Runner, error)) (*Runner, error) {
	timeout := config.ConnectTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		runner, err := start()
		if err == nil {
			return runner, nil
		}
		var fatal *fatalStartupError
		if errors.As(err, &fatal) {
			return nil, err
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("matching-engine direct stream startup failed after %s: %w", timeout, lastErr)
		}
		log.Printf("matching-engine direct stream startup waiting for Kafka: %v", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-parent.Done():
			timer.Stop()
			return nil, parent.Err()
		case <-timer.C:
		}
	}
}

func startKafkaRunner(parent context.Context, newService func() *app.Service, config RuntimeConfig, recovery *Recovery) (*Runner, error) {
	kafkaConfig := KafkaConfig{
		BootstrapServers:     config.KafkaBootstrap,
		CommandTopic:         config.CommandStream,
		CommandSubjectPrefix: config.CommandSubjectPrefix,
		EventTopic:           config.EventStream,
		EventSubjectPrefix:   config.EventSubjectPrefix,
		OwnershipTopic:       config.OwnershipTopic,
		OwnershipGroup:       config.OwnershipGroup,
		PartitionCount:       config.PartitionCount,
		FetchTimeout:         config.FetchTimeout,
		RecoveryTimeout:      config.RecoveryTimeout,
	}
	if err := EnsureKafkaTopic(kafkaConfig, config.CommandStream); err != nil {
		return nil, err
	}
	if err := EnsureKafkaTopic(kafkaConfig, config.EventStream); err != nil {
		return nil, err
	}
	if err := EnsureKafkaTopic(kafkaConfig, config.OwnershipTopic); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	closers := []func() error{}
	runner := newRunner(cancel)
	runner.close = func() {
		for _, closeFn := range closers {
			if err := closeFn(); err != nil {
				log.Printf("matching-engine direct stream close error: %v", err)
			}
		}
	}
	ownership, err := AcquireKafkaOwnershipLease(ctx, kafkaConfig, config.ShardID, config.Partitions)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("acquire matching-engine Kafka ownership: %w", err)
	}
	closers = append(closers, ownership.Close)
	lanes := make([]kafkaRunnerLane, 0, len(config.Partitions))
	for _, partition := range config.Partitions {
		source, err := NewKafkaCommandSource(kafkaConfig, partition, fmt.Sprintf("%s-%s", config.DurablePrefix, PartitionToken(config.PartitionCount, partition)))
		if err != nil {
			cancel()
			runner.close()
			return nil, err
		}
		source.ownership = ownership
		publisher, err := NewKafkaTransactionalEventBatchPublisher(kafkaConfig, source)
		if err != nil {
			source.Close()
			cancel()
			runner.close()
			return nil, err
		}
		if config.TestFailAckOnce {
			injectedFailureCount := &atomic.Uint64{}
			publisher.beforeOffsetCommit = func() error {
				if injectedFailureCount.CompareAndSwap(0, 1) {
					return errors.New("injected matching-engine transaction offset failure before commit")
				}
				return nil
			}
		}
		closers = append(closers, publisher.Close, source.Close)
		commandSource := CommandSource(source)
		eventPublisher := wrapEventBatchPublisherWithLocalFaultHooks(publisher, config)
		processor := NewProcessor(newService(), commandSource, eventPublisher, ProcessorConfig{
			ShardID:              config.ShardID,
			Partition:            partition,
			BatchSize:            config.BatchSize,
			FetchTimeout:         config.FetchTimeout,
			PollInterval:         config.PollInterval,
			CommandStream:        config.CommandStream,
			EventStreamName:      config.EventStream,
			Source:               "kafka",
			StopAfterAckFail:     config.TestStopAfterAckFail,
			StopAfterPublishFail: config.TestStopAfterPublishFail,
		})
		runner.processors = append(runner.processors, processor)
		lanes = append(lanes, kafkaRunnerLane{
			partition: partition,
			source:    source,
			processor: processor,
		})
	}

	started := time.Now()
	if err := restoreLanes(ctx, lanes, recovery); err != nil {
		cancel()
		runner.close()
		return nil, &fatalStartupError{cause: fmt.Errorf("matching-engine recovery failed: %w", err)}
	}
	books, orders := 0, 0
	for _, processor := range runner.processors {
		b, o := processor.service.Size()
		books, orders = books+b, orders+o
	}
	log.Printf("matching-engine direct kafka recovery complete partitions=%v books=%d orders=%d seconds=%.1f; %s",
		config.Partitions, books, orders, time.Since(started).Seconds(), recovery)

	for _, lane := range lanes {
		runner.startLane(ctx, lane.partition, lane.processor)
	}
	return runner, nil
}

// restoreLanes rebuilds all lanes side by side, as they will run. The first that fails stops the others.
func restoreLanes(parent context.Context, lanes []kafkaRunnerLane, recovery *Recovery) error {
	ctx, stop := context.WithCancelCause(parent)
	defer stop(nil)
	for _, lane := range lanes {
		recovery.total.Add(lane.source.committedCommands())
	}
	var wg sync.WaitGroup
	for _, lane := range lanes {
		wg.Go(func() {
			replayed, err := lane.processor.RestoreCommitted(ctx, countedReplay{lane.source, &recovery.done})
			if err != nil {
				stop(err)
			} else if replayed > 0 {
				log.Printf("matching-engine direct kafka partition=%d restored commands=%d", lane.partition, replayed)
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

type countedReplay struct {
	CommittedCommandReplayer
	done *atomic.Int64
}

func (r countedReplay) ReplayCommitted(ctx context.Context, batchSize int, apply func([]CommandDelivery) error) (int, error) {
	return r.CommittedCommandReplayer.ReplayCommitted(ctx, batchSize, func(deliveries []CommandDelivery) error {
		if err := apply(deliveries); err != nil {
			return err
		}
		r.done.Add(int64(len(deliveries)))
		return nil
	})
}

func wrapEventBatchPublisherWithLocalFaultHooks(publisher EventBatchPublisher, config RuntimeConfig) EventBatchPublisher {
	if !config.TestFailPublishOnce {
		return publisher
	}
	return &localPublishFailurePublisher{
		delegate:             publisher,
		injectedFailureCount: &atomic.Uint64{},
	}
}

type localPublishFailurePublisher struct {
	delegate             EventBatchPublisher
	injectedFailureCount *atomic.Uint64
}

func (p *localPublishFailurePublisher) PublishEventBatch(ctx context.Context, batch VenueEventBatch) error {
	if p.injectedFailureCount.CompareAndSwap(0, 1) {
		return errors.New("injected matching-engine event-batch publish failure before command offset commit")
	}
	return p.delegate.PublishEventBatch(ctx, batch)
}

func (p *localPublishFailurePublisher) PublishEventBatchAndAck(ctx context.Context, batch VenueEventBatch, deliveries []CommandDelivery) (int, error) {
	if p.injectedFailureCount.CompareAndSwap(0, 1) {
		return 0, errors.New("injected matching-engine event-batch publish failure before Kafka transaction")
	}
	atomicPublisher, ok := p.delegate.(AtomicEventBatchPublisher)
	if !ok {
		return 0, &fatalProcessorError{cause: errors.New("wrapped event publisher does not support atomic Kafka transactions")}
	}
	return atomicPublisher.PublishEventBatchAndAck(ctx, batch, deliveries)
}

func (r *Runner) Stop() {
	if r == nil {
		return
	}
	r.cancel()
	r.wg.Wait()
	if r.close != nil {
		r.close()
	}
}

// Services gives each partition's matching state.
func (r *Runner) Services() map[int]*app.Service {
	out := map[int]*app.Service{}
	if r != nil {
		for _, processor := range r.processors {
			out[processor.config.Partition] = processor.service
		}
	}
	return out
}

func (r *Runner) Snapshots() []Snapshot {
	if r == nil {
		return []Snapshot{}
	}
	out := make([]Snapshot, 0, len(r.processors))
	for _, processor := range r.processors {
		out = append(out, processor.Stats())
	}
	return out
}
