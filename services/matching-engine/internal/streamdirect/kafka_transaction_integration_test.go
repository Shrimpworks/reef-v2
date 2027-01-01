package streamdirect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/dills122/reef/services/matching-engine/internal/app"
)

func TestKafkaTransactionalLaneIntegration(t *testing.T) {
	bootstrap := strings.TrimSpace(os.Getenv("REEF_KAFKA_INTEGRATION_BOOTSTRAP"))
	if bootstrap == "" {
		t.Skip("set REEF_KAFKA_INTEGRATION_BOOTSTRAP to run broker-backed transaction tests")
	}

	token := fmt.Sprintf("%d", time.Now().UnixNano())
	commandTopic := "reef-test-commands-" + token
	eventTopic := "reef-test-events-" + token
	groupID := "reef-test-engine-" + token + "-p00"
	config := KafkaConfig{
		BootstrapServers:     bootstrap,
		CommandTopic:         commandTopic,
		CommandSubjectPrefix: "reef.cmd.v1",
		EventTopic:           eventTopic,
		EventSubjectPrefix:   "reef.venue.events.v1",
		PartitionCount:       1,
		FetchTimeout:         time.Second,
	}
	if err := EnsureKafkaTopic(config, commandTopic); err != nil {
		t.Fatalf("ensure command topic: %v", err)
	}
	if err := EnsureKafkaTopic(config, eventTopic); err != nil {
		t.Fatalf("ensure event topic: %v", err)
	}
	t.Cleanup(func() { deleteKafkaIntegrationTopics(config, commandTopic, eventTopic) })

	produceKafkaIntegrationCommand(t, config, "cmd-1", "ord-1", 0)
	service := app.NewService()
	source, err := NewKafkaCommandSource(config, 0, groupID)
	if err != nil {
		t.Fatalf("open command source: %v", err)
	}
	publisher, err := NewKafkaTransactionalEventBatchPublisher(config, source)
	if err != nil {
		_ = source.Close()
		t.Fatalf("open transactional publisher: %v", err)
	}
	processor := NewProcessor(service, source, publisher, ProcessorConfig{
		ShardID:         "engine-integration",
		Partition:       0,
		BatchSize:       10,
		FetchTimeout:    time.Second,
		CommandStream:   commandTopic,
		EventStreamName: eventTopic,
		Source:          "kafka",
	})

	if processed, err := processor.ProcessOnce(context.Background()); err != nil || processed != 1 {
		t.Fatalf("commit transaction: processed=%d err=%v", processed, err)
	}
	if offset := kafkaIntegrationCommittedOffset(t, config, groupID); offset != 1 {
		t.Fatalf("committed command offset=%d want=1", offset)
	}
	if count := kafkaIntegrationReadCommittedCount(t, config, 1, time.Second); count != 1 {
		t.Fatalf("read_committed event count=%d want=1", count)
	}

	produceKafkaIntegrationCommand(t, config, "cmd-2", "ord-2", 0)
	publisher.beforeOffsetCommit = func() error { return errors.New("injected integration abort") }
	if _, err := processor.ProcessOnce(context.Background()); err == nil {
		t.Fatal("expected injected transaction abort")
	}
	if _, exists := service.OrderState("", "ord-2"); exists {
		t.Fatal("aborted transaction retained matching mutation")
	}
	if offset := kafkaIntegrationCommittedOffset(t, config, groupID); offset != 1 {
		t.Fatalf("aborted transaction advanced command offset to %d", offset)
	}
	if count := kafkaIntegrationReadCommittedCount(t, config, 2, 500*time.Millisecond); count != 1 {
		t.Fatalf("read_committed exposed aborted event batch; count=%d", count)
	}

	publisher.beforeOffsetCommit = nil
	if processed, err := processor.ProcessOnce(context.Background()); err != nil || processed != 1 {
		t.Fatalf("retry aborted transaction: processed=%d err=%v", processed, err)
	}
	if offset := kafkaIntegrationCommittedOffset(t, config, groupID); offset != 2 {
		t.Fatalf("retried transaction committed offset=%d want=2", offset)
	}
	wantChecksum := service.Snapshot().Checksum

	if err := publisher.Close(); err != nil {
		t.Fatalf("close first transactional publisher: %v", err)
	}
	if err := source.Close(); err != nil {
		t.Fatalf("close first command source: %v", err)
	}

	recoveryService := app.NewService()
	recoverySource, err := NewKafkaCommandSource(config, 0, groupID)
	if err != nil {
		t.Fatalf("open recovery command source: %v", err)
	}
	t.Cleanup(func() { _ = recoverySource.Close() })
	recoveryPublisher, err := NewKafkaTransactionalEventBatchPublisher(config, recoverySource)
	if err != nil {
		t.Fatalf("open recovery transactional publisher: %v", err)
	}
	t.Cleanup(func() { _ = recoveryPublisher.Close() })
	recoveryProcessor := NewProcessor(recoveryService, recoverySource, recoveryPublisher, ProcessorConfig{
		ShardID:   "engine-integration",
		Partition: 0,
		BatchSize: 1,
	})
	replayed, err := recoveryProcessor.RestoreCommitted(context.Background(), recoverySource)
	if err != nil {
		t.Fatalf("restore committed command prefix: %v", err)
	}
	if replayed != 2 {
		t.Fatalf("replayed commands=%d want=2", replayed)
	}
	if got := recoveryService.Snapshot().Checksum; got != wantChecksum {
		t.Fatalf("recovery checksum=%s want=%s", got, wantChecksum)
	}

}

// Two engines can run for the same lane while one replaces the other. Opening the second one's publisher shuts the
// first one out, and it has to stay out: every later try must fail for good and leave nothing for readers to see,
// even though the client library can restart its own numbering after other errors.
func TestKafkaReplacedPublisherStaysShutOutIntegration(t *testing.T) {
	bootstrap := strings.TrimSpace(os.Getenv("REEF_KAFKA_INTEGRATION_BOOTSTRAP"))
	if bootstrap == "" {
		t.Skip("set REEF_KAFKA_INTEGRATION_BOOTSTRAP to run broker-backed transaction tests")
	}
	token := fmt.Sprintf("%d", time.Now().UnixNano())
	config := KafkaConfig{BootstrapServers: bootstrap, CommandTopic: "reef-test-replaced-commands-" + token, CommandSubjectPrefix: "reef.cmd.v1", EventTopic: "reef-test-replaced-events-" + token, EventSubjectPrefix: "reef.venue.events.v1", PartitionCount: 1, FetchTimeout: time.Second}
	groupID := "reef-test-replaced-" + token + "-p00"
	for _, topic := range []string{config.CommandTopic, config.EventTopic} {
		if err := EnsureKafkaTopic(config, topic); err != nil {
			t.Fatalf("ensure topic %s: %v", topic, err)
		}
	}
	t.Cleanup(func() { deleteKafkaIntegrationTopics(config, config.CommandTopic, config.EventTopic) })
	lane := func() (*Processor, *app.Service) {
		source, err := NewKafkaCommandSource(config, 0, groupID)
		if err != nil {
			t.Fatalf("open command source: %v", err)
		}
		t.Cleanup(func() { _ = source.Close() })
		publisher, err := NewKafkaTransactionalEventBatchPublisher(config, source)
		if err != nil {
			t.Fatalf("open transactional publisher: %v", err)
		}
		t.Cleanup(func() { _ = publisher.Close() })
		service := app.NewService()
		return NewProcessor(service, source, publisher, ProcessorConfig{ShardID: "engine-integration", Partition: 0, BatchSize: 1, FetchTimeout: time.Second, CommandStream: config.CommandTopic, EventStreamName: config.EventTopic, Source: "kafka"}), service
	}

	produceKafkaIntegrationCommand(t, config, "cmd-1", "ord-1", 0)
	old, _ := lane()
	if processed, err := old.ProcessOnce(context.Background()); err != nil || processed != 1 {
		t.Fatalf("first engine: processed=%d err=%v", processed, err)
	}
	replacement, _ := lane()
	produceKafkaIntegrationCommand(t, config, "cmd-2", "ord-2", 0)
	for try := 1; try <= 3; try++ {
		_, err := old.ProcessOnce(context.Background())
		var fatal *fatalProcessorError
		if !errors.As(err, &fatal) {
			t.Fatalf("try %d: the replaced engine must stop for good, got %v", try, err)
		}
	}
	if offset := kafkaIntegrationCommittedOffset(t, config, groupID); offset != 1 {
		t.Fatalf("the replaced engine moved the committed position to %d", offset)
	}
	if processed, err := replacement.ProcessOnce(context.Background()); err != nil || processed != 1 {
		t.Fatalf("replacement engine: processed=%d err=%v", processed, err)
	}
	if count := kafkaIntegrationReadCommittedCount(t, config, 3, time.Second); count != 2 {
		t.Fatalf("readers see %d event batches, want 2", count)
	}
}

// The old engine can still finish work while its replacement starts. The replacement must go on from where the old one
// really stopped, not from where it stood a moment earlier, or it publishes the same results a second time.
func TestKafkaReplacementGoesOnWhereTheOldEngineStoppedIntegration(t *testing.T) {
	bootstrap := strings.TrimSpace(os.Getenv("REEF_KAFKA_INTEGRATION_BOOTSTRAP"))
	if bootstrap == "" {
		t.Skip("set REEF_KAFKA_INTEGRATION_BOOTSTRAP to run broker-backed transaction tests")
	}
	for _, before := range []int{0, 1} {
		t.Run(fmt.Sprintf("%d done before", before), func(t *testing.T) {
			token := fmt.Sprintf("%d", time.Now().UnixNano())
			config := KafkaConfig{BootstrapServers: bootstrap, CommandTopic: "reef-test-handover-commands-" + token, CommandSubjectPrefix: "reef.cmd.v1", EventTopic: "reef-test-handover-events-" + token, EventSubjectPrefix: "reef.venue.events.v1", PartitionCount: 1, FetchTimeout: time.Second}
			groupID := "reef-test-handover-" + token + "-p00"
			for _, topic := range []string{config.CommandTopic, config.EventTopic} {
				if err := EnsureKafkaTopic(config, topic); err != nil {
					t.Fatalf("ensure topic %s: %v", topic, err)
				}
			}
			t.Cleanup(func() { deleteKafkaIntegrationTopics(config, config.CommandTopic, config.EventTopic) })
			openSource := func() *KafkaCommandSource {
				source, err := NewKafkaCommandSource(config, 0, groupID)
				if err != nil {
					t.Fatalf("open command source: %v", err)
				}
				t.Cleanup(func() { _ = source.Close() })
				return source
			}
			takeOver := func(source *KafkaCommandSource) *Processor {
				publisher, err := NewKafkaTransactionalEventBatchPublisher(config, source)
				if err != nil {
					t.Fatalf("open transactional publisher: %v", err)
				}
				t.Cleanup(func() { _ = publisher.Close() })
				return NewProcessor(app.NewService(), source, publisher, ProcessorConfig{ShardID: "engine-integration", Partition: 0, BatchSize: 1, FetchTimeout: time.Second, CommandStream: config.CommandTopic, EventStreamName: config.EventTopic, Source: "kafka"})
			}
			old := takeOver(openSource())
			matchOne := func(number int) {
				produceKafkaIntegrationCommand(t, config, fmt.Sprintf("cmd-%d", number), fmt.Sprintf("ord-%d", number), 0)
				if processed, err := old.ProcessOnce(context.Background()); err != nil || processed != 1 {
					t.Fatalf("old engine, order %d: processed=%d err=%v", number, processed, err)
				}
			}
			for number := 1; number <= before; number++ {
				matchOne(number)
			}
			source := openSource()
			matchOne(before + 1)
			replacement := takeOver(source)
			if replayed, err := replacement.RestoreCommitted(context.Background(), source); err != nil || replayed != before+1 {
				t.Errorf("the replacement rebuilt its books from %d orders, want %d (err=%v)", replayed, before+1, err)
			}
			if processed, err := replacement.ProcessOnce(context.Background()); err != nil || processed != 0 {
				t.Errorf("the replacement matched %d orders again (err=%v)", processed, err)
			}
			if count := kafkaIntegrationReadCommittedCount(t, config, before+2, time.Second); count != before+1 {
				t.Errorf("readers see %d event batches, want %d", count, before+1)
			}
		})
	}
}

func TestKafkaOwnershipLeaseIntegration(t *testing.T) {
	bootstrap := strings.TrimSpace(os.Getenv("REEF_KAFKA_INTEGRATION_BOOTSTRAP"))
	if bootstrap == "" {
		t.Skip("set REEF_KAFKA_INTEGRATION_BOOTSTRAP to run broker-backed ownership tests")
	}
	token := fmt.Sprintf("%d", time.Now().UnixNano())
	ownershipTopic := "reef-test-ownership-" + token
	config := KafkaConfig{
		BootstrapServers: bootstrap,
		OwnershipTopic:   ownershipTopic,
		OwnershipGroup:   "reef-test-ownership-group-" + token,
		PartitionCount:   1,
	}
	if err := EnsureKafkaTopic(config, ownershipTopic); err != nil {
		t.Fatalf("ensure ownership topic: %v", err)
	}
	t.Cleanup(func() { deleteKafkaIntegrationTopics(config, ownershipTopic) })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	shardID := "engine-slot-" + token
	first, err := AcquireKafkaOwnershipLease(ctx, config, shardID, []int{0})
	if err != nil {
		t.Fatalf("acquire first ownership lease: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })
	if err := first.AssertOwned(0); err != nil {
		t.Fatalf("first owner did not acquire partition 0: %v", err)
	}

	second, err := AcquireKafkaOwnershipLease(ctx, config, shardID, []int{0})
	if err != nil {
		t.Fatalf("replacement owner did not acquire static membership: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	if err := second.AssertOwned(0); err != nil {
		t.Fatalf("replacement owner does not own partition 0: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for first.AssertOwned(0) == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if err := first.AssertOwned(0); err == nil {
		t.Fatal("old static owner remained active after replacement acquired the same shard identity")
	}
}

func produceKafkaIntegrationCommand(t *testing.T, config KafkaConfig, commandID string, orderID string, partition int32) {
	t.Helper()
	producer, err := sarama.NewSyncProducer(kafkaBrokers(config), newKafkaClientConfig("reef-transaction-integration-command-producer"))
	if err != nil {
		t.Fatalf("open integration command producer: %v", err)
	}
	defer producer.Close()
	payload, err := json.Marshal(map[string]string{
		"commandId":     commandID,
		"occurredAt":    "2026-07-19T18:00:00Z",
		"orderId":       orderID,
		"instrumentId":  "STK001",
		"participantId": "participant-1",
		"accountId":     "account-1",
		"side":          "BUY",
		"orderType":     "LIMIT",
		"quantityUnits": "100",
		"limitPrice":    "100000000000",
		"currency":      "USD",
		"timeInForce":   "DAY",
	})
	if err != nil {
		t.Fatalf("encode integration command: %v", err)
	}
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{
		Topic:     config.CommandTopic,
		Partition: partition,
		Value:     sarama.ByteEncoder(payload),
		Headers: []sarama.RecordHeader{{
			Key:   []byte(kafkaStreamSubjectHeader),
			Value: []byte("reef.cmd.v1.p00.session.STK001.SubmitOrder"),
		}},
	})
	if err != nil {
		t.Fatalf("publish integration command: %v", err)
	}
}

func kafkaIntegrationCommittedOffset(t *testing.T, config KafkaConfig, groupID string) int64 {
	t.Helper()
	admin, err := sarama.NewClusterAdmin(kafkaBrokers(config), newKafkaClientConfig("reef-transaction-integration-offset-reader"))
	if err != nil {
		t.Fatalf("open integration offset admin: %v", err)
	}
	defer admin.Close()
	response, err := admin.ListConsumerGroupOffsets(groupID, map[string][]int32{
		config.CommandTopic: {0},
	})
	if err != nil {
		t.Fatalf("read integration consumer group offset: %v", err)
	}
	block := response.GetBlock(config.CommandTopic, 0)
	if block == nil {
		t.Fatal("integration consumer group offset response omitted partition 0")
	}
	if block.Err != sarama.ErrNoError {
		t.Fatalf("integration consumer group offset error: %v", block.Err)
	}
	return block.Offset
}

func kafkaIntegrationReadCommittedCount(t *testing.T, config KafkaConfig, stopAfter int, timeout time.Duration) int {
	t.Helper()
	consumerConfig := newKafkaClientConfig("reef-transaction-integration-read-committed")
	consumerConfig.Consumer.IsolationLevel = sarama.ReadCommitted
	consumer, err := sarama.NewConsumer(kafkaBrokers(config), consumerConfig)
	if err != nil {
		t.Fatalf("open read_committed consumer: %v", err)
	}
	defer consumer.Close()
	partitionConsumer, err := consumer.ConsumePartition(config.EventTopic, 0, sarama.OffsetOldest)
	if err != nil {
		t.Fatalf("open read_committed partition: %v", err)
	}
	defer partitionConsumer.Close()

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	count := 0
	for count < stopAfter {
		select {
		case <-deadline.C:
			return count
		case _, ok := <-partitionConsumer.Messages():
			if !ok {
				return count
			}
			count++
		case consumerErr := <-partitionConsumer.Errors():
			if consumerErr != nil {
				t.Fatalf("read_committed consume: %v", consumerErr)
			}
		}
	}
	return count
}

func deleteKafkaIntegrationTopics(config KafkaConfig, topics ...string) {
	admin, err := sarama.NewClusterAdmin(kafkaBrokers(config), newKafkaClientConfig("reef-transaction-integration-cleanup"))
	if err != nil {
		return
	}
	defer admin.Close()
	for _, topic := range topics {
		_ = admin.DeleteTopic(topic)
	}
}
