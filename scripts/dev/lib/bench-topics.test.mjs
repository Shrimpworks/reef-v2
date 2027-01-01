import assert from "node:assert/strict";
import test from "node:test";

import { benchTopicCommands } from "./bench-topics.mjs";

test("benchmark topics are created with a 4 MiB message cap, and altered when they exist", () => {
  const commands = benchTopicCommands(["CMD", "EVT", ""], 16);
  assert.equal(commands.length, 4);
  assert.deepEqual(commands[0], ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--if-not-exists", "--topic", "CMD",
    "--partitions", "16", "--replication-factor", "1", "--config", "max.message.bytes=4194304"]);
  assert.deepEqual(commands[3], ["/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "localhost:9092", "--alter", "--entity-type", "topics", "--entity-name", "EVT",
    "--add-config", "max.message.bytes=4194304"]);
});

test("benchmark topic provisioning refuses bad input", () => {
  assert.throws(() => benchTopicCommands([], 16));
  assert.throws(() => benchTopicCommands(["T"], 0));
});
