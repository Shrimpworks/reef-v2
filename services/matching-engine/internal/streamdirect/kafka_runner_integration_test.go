package streamdirect

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"pgregory.net/rapid"
)

// Two partitions get random orders under the same few order ids. How far one partition is when the other meets an id
// is a matter of luck, and differs again when the engine reads the log back. So neither may depend on the other: each
// has to answer, and to hold, what it would if it were alone.
func TestKafkaPartitionsDecideAloneIntegration(t *testing.T) {
	bootstrap := strings.TrimSpace(os.Getenv("REEF_KAFKA_INTEGRATION_BOOTSTRAP"))
	if bootstrap == "" {
		t.Skip("set REEF_KAFKA_INTEGRATION_BOOTSTRAP to run the engine against a broker")
	}
	token := fmt.Sprintf("%d", time.Now().UnixNano())
	config := RuntimeConfig{ShardID: "engine-" + token, KafkaBootstrap: bootstrap, CommandStream: "reef-test-alone-commands-" + token,
		CommandSubjectPrefix: "reef.cmd.v1", EventStream: "reef-test-alone-events-" + token, EventSubjectPrefix: "reef.venue.events.v1",
		OwnershipTopic: "reef-test-alone-ownership-" + token, OwnershipGroup: "reef-test-alone-" + token, PartitionCount: 2, Partitions: []int{0, 1},
		DurablePrefix: "reef-test-alone-" + token, BatchSize: 20, RecoveryTimeout: 30 * time.Second, FetchTimeout: 20 * time.Millisecond, PollInterval: time.Millisecond}
	topics := KafkaConfig{BootstrapServers: bootstrap, CommandTopic: config.CommandStream, EventTopic: config.EventStream, PartitionCount: 2}
	if err := EnsureKafkaTopic(topics, config.CommandStream); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		deleteKafkaIntegrationTopics(topics, config.CommandStream, config.EventStream, config.OwnershipTopic)
	})

	logs := rapid.Custom(func(t *rapid.T) [2][]logEntry {
		var logs [2][]logEntry
		for number := range 1000 {
			subject, command := drawCommand(t, number)
			partition := 0
			if strings.Contains(subject, ".BETA.") {
				partition = 1
			}
			logs[partition] = append(logs[partition], logEntry{subject, []byte(asJSON(t, command))})
		}
		return logs
	}).Example(int(time.Now().UnixNano()))
	var want [2]string
	for partition, entries := range logs {
		produceKafkaIntegrationLog(t, topics, int32(partition), entries)
		alone := newLane(&laneBroker{log: entries}, 500)
		for alone.broker.committed < len(entries) {
			if _, err := alone.process(500, commits); err != nil {
				t.Fatal(err)
			}
		}
		want[partition] = asJSON(t, engineState(alone.service))
	}

	for _, when := range []string{"live", "after a restart", "after another"} {
		runner, err := StartRunner(context.Background(), newTestService, config, &Recovery{})
		if err != nil {
			t.Fatal(err)
		}
		if when == "live" {
			for until := time.Now().Add(10 * time.Second); runner.processors[0].stats.Acked.Load()+runner.processors[1].stats.Acked.Load() < 1000; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(until) {
					t.Fatalf("not done after 10 s: %v", runner.Trouble())
				}
			}
		}
		runner.Stop()
		for partition, processor := range runner.processors {
			if got := asJSON(t, engineState(processor.service)); got != want[partition] {
				t.Errorf("%s, partition %d holds\n%.600s\nand alone\n%.600s", when, partition, got, want[partition])
			}
		}
	}
}

func produceKafkaIntegrationLog(t *testing.T, config KafkaConfig, partition int32, entries []logEntry) {
	t.Helper()
	producer, err := sarama.NewSyncProducer(kafkaBrokers(config), newKafkaClientConfig("reef-integration-log-producer"))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	messages := make([]*sarama.ProducerMessage, len(entries))
	for i, entry := range entries {
		messages[i] = &sarama.ProducerMessage{Topic: config.CommandTopic, Partition: partition, Value: sarama.ByteEncoder(entry.data),
			Headers: []sarama.RecordHeader{{Key: []byte(kafkaStreamSubjectHeader), Value: []byte(entry.subject)}}}
	}
	if err := producer.SendMessages(messages); err != nil {
		t.Fatal(err)
	}
}
