package streamdirect

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type RuntimeConfig struct {
	Enabled                  bool
	ShardID                  string
	KafkaBootstrap           string
	CommandStream            string
	CommandSubjectPrefix     string
	EventStream              string
	EventSubjectPrefix       string
	OwnershipTopic           string
	OwnershipGroup           string
	PartitionCount           int
	Partitions               []int
	DurablePrefix            string
	BatchSize                int
	ConnectTimeout           time.Duration
	RecoveryTimeout          time.Duration // without a command arriving, however long it all takes
	FetchTimeout             time.Duration
	PollInterval             time.Duration
	TestFailAckOnce          bool
	TestStopAfterAckFail     bool
	TestFailPublishOnce      bool
	TestStopAfterPublishFail bool
}

func RuntimeConfigFromEnv() RuntimeConfig {
	partitionCount := envInt("STREAM_ACK_PARTITION_COUNT", 64)
	return RuntimeConfig{
		Enabled:                  envBool("MATCHING_ENGINE_DIRECT_STREAM_ENABLED", false),
		ShardID:                  envString("MATCHING_ENGINE_SHARD_ID", "engine-0"),
		KafkaBootstrap:           envString("STREAM_ACK_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
		CommandStream:            envString("STREAM_ACK_COMMAND_STREAM", "REEF_COMMANDS"),
		CommandSubjectPrefix:     envString("STREAM_ACK_SUBJECT_PREFIX", "reef.cmd.v1"),
		EventStream:              envString("MATCHING_ENGINE_EVENT_STREAM", "REEF_VENUE_EVENTS"),
		EventSubjectPrefix:       envString("MATCHING_ENGINE_EVENT_SUBJECT_PREFIX", "reef.venue.events.v1"),
		OwnershipTopic:           envString("MATCHING_ENGINE_OWNERSHIP_TOPIC", "REEF_ENGINE_OWNERSHIP"),
		OwnershipGroup:           envString("MATCHING_ENGINE_OWNERSHIP_GROUP", "reef-matching-engine-ownership-v1"),
		PartitionCount:           partitionCount,
		Partitions:               envPartitions("MATCHING_ENGINE_DIRECT_STREAM_PARTITIONS", partitionCount),
		DurablePrefix:            envString("MATCHING_ENGINE_DIRECT_STREAM_DURABLE_PREFIX", "reef-engine-direct"),
		BatchSize:                envInt("MATCHING_ENGINE_DIRECT_STREAM_BATCH_SIZE", 500),
		ConnectTimeout:           time.Duration(envInt("MATCHING_ENGINE_DIRECT_STREAM_CONNECT_TIMEOUT_MS", 60000)) * time.Millisecond,
		RecoveryTimeout:          time.Duration(envInt("MATCHING_ENGINE_KAFKA_RECOVERY_TIMEOUT_MS", 120000)) * time.Millisecond,
		FetchTimeout:             time.Duration(envInt("MATCHING_ENGINE_DIRECT_STREAM_FETCH_TIMEOUT_MS", 200)) * time.Millisecond,
		PollInterval:             time.Duration(envInt("MATCHING_ENGINE_DIRECT_STREAM_POLL_MS", 5)) * time.Millisecond,
		TestFailAckOnce:          envBool("MATCHING_ENGINE_DIRECT_TEST_FAIL_ACK_ONCE", false),
		TestStopAfterAckFail:     envBool("MATCHING_ENGINE_DIRECT_TEST_STOP_AFTER_ACK_FAILURE", false),
		TestFailPublishOnce:      envBool("MATCHING_ENGINE_DIRECT_TEST_FAIL_PUBLISH_ONCE", false),
		TestStopAfterPublishFail: envBool("MATCHING_ENGINE_DIRECT_TEST_STOP_AFTER_PUBLISH_FAILURE", false),
	}
}

func PartitionToken(partitionCount int, partition int) string {
	width := len(strconv.Itoa(partitionCount - 1))
	if width < 2 {
		width = 2
	}
	return "p" + leftPad(strconv.Itoa(partition), width, "0")
}

func trimDot(value string) string {
	return strings.Trim(value, ".")
}

func envString(name string, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func envBool(name string, fallback bool) bool {
	value := strings.TrimSpace(strings.ToLower(os.Getenv(name)))
	if value == "" {
		return fallback
	}
	return value == "1" || value == "true" || value == "yes"
}

func envInt(name string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}

func envPartitions(name string, partitionCount int) []int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		partitions := make([]int, 0, partitionCount)
		for partition := 0; partition < partitionCount; partition++ {
			partitions = append(partitions, partition)
		}
		return partitions
	}
	seen := map[int]bool{}
	partitions := []int{}
	for _, token := range strings.Split(raw, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		if strings.Contains(token, "..") {
			parts := strings.SplitN(token, "..", 2)
			start, startErr := strconv.Atoi(strings.TrimSpace(parts[0]))
			end, endErr := strconv.Atoi(strings.TrimSpace(parts[1]))
			if startErr != nil || endErr != nil || end < start {
				continue
			}
			for partition := start; partition <= end; partition++ {
				if partition >= 0 && partition < partitionCount && !seen[partition] {
					seen[partition] = true
					partitions = append(partitions, partition)
				}
			}
			continue
		}
		partition, err := strconv.Atoi(token)
		if err == nil && partition >= 0 && partition < partitionCount && !seen[partition] {
			seen[partition] = true
			partitions = append(partitions, partition)
		}
	}
	return partitions
}

func leftPad(value string, width int, pad string) string {
	for len(value) < width {
		value = pad + value
	}
	return value
}
