// Benchmark topic provisioning for local Kafka runs. The runtime producer and the matching engine auto-create their
// topics with NO config, and Kafka then refuses a message over 1 MiB. The value matches scripts/bench/profiles
// (REEF_TOPIC_MAX_MESSAGE_BYTES).
const config = "max.message.bytes=4194304";
const server = ["--bootstrap-server", "localhost:9092"];

// Commands to run inside the kafka container. The create skips a topic that exists, so each is followed by an alter:
// that also fixes a topic left over from an earlier run.
export function benchTopicCommands(topics, partitions) {
  const names = topics.filter(Boolean);
  if (names.length === 0) throw new Error("benchTopicCommands: no topic names");
  if (!Number.isSafeInteger(partitions) || partitions <= 0) throw new Error(`invalid partition count ${partitions}`);
  return names.flatMap((name) => [
    ["/opt/kafka/bin/kafka-topics.sh", ...server, "--create", "--if-not-exists", "--topic", name,
      "--partitions", String(partitions), "--replication-factor", "1", "--config", config],
    ["/opt/kafka/bin/kafka-configs.sh", ...server, "--alter", "--entity-type", "topics", "--entity-name", name, "--add-config", config],
  ]);
}
