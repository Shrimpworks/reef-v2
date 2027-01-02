import { devUp } from "./dev-stack.mjs";
import { env, loadDotEnv, setDefault, setValue } from "./dev-utils.mjs";
import { printStreamProfileSummary, validateStreamProfile } from "./stream-profile-guard.mjs";

export async function runStackUp(profile) {
  loadDotEnv();
  if (profile === "stream-direct-nodb") applyStreamDirectNoDbProfile();
  else if (profile !== "stream-ack") throw new Error(`unknown stack profile: ${profile}`);
  applyStreamAckProfile();
  await devUp();
}

function applyStreamAckProfile() {
  setValue("EXTERNAL_API_COMMAND_PROCESSING_MODE", "stream-ack");
  setDefault("EXTERNAL_API_COMMAND_CAPTURE_MODE", "disabled");
  setDefault("STREAM_ACK_COMMAND_STREAM", "REEF_COMMANDS");
  setDefault("STREAM_ACK_SUBJECT_PREFIX", "reef.cmd.v1");
  setDefault("STREAM_ACK_PARTITION_COUNT", "64");
  setDefault("STREAM_ACK_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
  setDefault("STREAM_ACK_KAFKA_PUBLISH_MAX_IN_FLIGHT", "16384");
  setDefault("STREAM_ACK_KAFKA_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION", "5");
  setDefault("STREAM_ACK_KAFKA_LINGER_MS", "1");
  setDefault("STREAM_ACK_KAFKA_BATCH_SIZE", "65536");
  setDefault("STREAM_ACK_KAFKA_COMPRESSION_TYPE", "lz4");
  setDefault("STREAM_ACK_KAFKA_BUFFER_MEMORY_BYTES", "67108864");
  setDefault("STREAM_ACK_KAFKA_MAX_BLOCK_MS", "250");
  setDefault("STREAM_ACK_KAFKA_REQUEST_TIMEOUT_MS", "1000");
  setDefault("STREAM_ACK_KAFKA_DELIVERY_TIMEOUT_MS", "30000");
  setDefault("STREAM_ACK_INTAKE_STORE", "postgres");
  setDefault("STREAM_ACK_PUBLISH_ACK_TIMEOUT_MS", "2000");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_ENABLED", "false");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_QUEUE_CAPACITY", "4096");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_MAX_IN_FLIGHT_PER_LANE", "256");
  setDefault("STREAM_ACK_BACKPRESSURE_SAMPLE_MS", "100");
  setDefault("STREAM_ACK_MARK_PUBLISHED_WORKERS", "4");
  setDefault("STREAM_ACK_MARK_PUBLISHED_QUEUE_CAPACITY", "500000");
  setDefault("STREAM_ACK_MAX_ENGINE_LAG", "50000");
  setDefault("STREAM_ACK_MAX_PROJECTOR_LAG", "0");
  setDefault("STREAM_ACK_DRAIN_BACKPRESSURE_POLICY", "venue-core");
  setDefault("STREAM_ACK_DRAIN_BACKPRESSURE_SAMPLE_MS", "500");
  setDefault("STREAM_ACK_PROJECTOR_ENABLED", "true");
  setDefault("STREAM_ACK_PROJECTOR_0_PARTITIONS", "0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15");
  setDefault("STREAM_ACK_PROJECTOR_1_PARTITIONS", "16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31");
  setDefault("STREAM_ACK_PROJECTOR_2_PARTITIONS", "32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47");
  setDefault("STREAM_ACK_PROJECTOR_3_PARTITIONS", "48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63");
  setDefault("STREAM_ACK_PROJECTOR_BATCH_SIZE", "2000");
  setDefault("STREAM_ACK_PROJECTOR_POLL_MS", "10");
  setDefault("RUNTIME_DB_POOL_STREAM_INTAKE_API_MAX", "64");
  setDefault("RUNTIME_DB_POOL_STREAM_INTAKE_API_MIN_IDLE", "16");
  setDefault("RUNTIME_DB_POOL_STREAM_INTAKE_BACKGROUND_MAX", "4");
  setDefault("RUNTIME_DB_POOL_STREAM_INTAKE_BACKGROUND_MIN_IDLE", "0");

  console.log("stream-ack runtime settings:");
  console.log(`  processingMode=${env("EXTERNAL_API_COMMAND_PROCESSING_MODE")}`);
  console.log(`  kafkaBootstrapServers=${env("STREAM_ACK_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")}`);
  console.log(`  kafkaPublishMaxInFlight=${env("STREAM_ACK_KAFKA_PUBLISH_MAX_IN_FLIGHT")}`);
  console.log(`  kafkaMaxInFlightRequestsPerConnection=${env("STREAM_ACK_KAFKA_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION")}`);
  console.log(`  kafkaLingerMs=${env("STREAM_ACK_KAFKA_LINGER_MS")}`);
  console.log(`  kafkaBatchSize=${env("STREAM_ACK_KAFKA_BATCH_SIZE")}`);
  console.log(`  kafkaCompression=${env("STREAM_ACK_KAFKA_COMPRESSION_TYPE")}`);
  console.log(`  stream=${env("STREAM_ACK_COMMAND_STREAM")}`);
  console.log(`  subjectPrefix=${env("STREAM_ACK_SUBJECT_PREFIX")}`);
  console.log(`  partitions=${env("STREAM_ACK_PARTITION_COUNT")}`);
  console.log(`  intakeStore=${env("STREAM_ACK_INTAKE_STORE")}`);
  console.log(`  publishPipeline=${env("STREAM_ACK_PUBLISH_PIPELINE_ENABLED")}`);
  console.log(`  publishPipelineQueueCapacity=${env("STREAM_ACK_PUBLISH_PIPELINE_QUEUE_CAPACITY")}`);
  console.log(`  publishPipelineInFlightPerLane=${env("STREAM_ACK_PUBLISH_PIPELINE_MAX_IN_FLIGHT_PER_LANE")}`);
  console.log(`  projectorEnabled=${env("STREAM_ACK_PROJECTOR_ENABLED")}`);
  console.log(`  projector0Partitions=${env("STREAM_ACK_PROJECTOR_0_PARTITIONS")}`);
  console.log(`  projector1Partitions=${env("STREAM_ACK_PROJECTOR_1_PARTITIONS")}`);
  console.log(`  projector2Partitions=${env("STREAM_ACK_PROJECTOR_2_PARTITIONS")}`);
  console.log(`  projector3Partitions=${env("STREAM_ACK_PROJECTOR_3_PARTITIONS")}`);
  console.log(`  projectorBatchSize=${env("STREAM_ACK_PROJECTOR_BATCH_SIZE")}`);
  console.log(`  orderLifecycleProjectorEnabled=${env("ORDER_LIFECYCLE_PROJECTOR_ENABLED", "false")}`);
  console.log(`  marketDataProjectorEnabled=${env("MARKET_DATA_PROJECTOR_ENABLED", "false")}`);
  console.log(`  backpressureSampleMs=${env("STREAM_ACK_BACKPRESSURE_SAMPLE_MS")}`);
  console.log(`  drainBackpressureSampleMs=${env("STREAM_ACK_DRAIN_BACKPRESSURE_SAMPLE_MS")}`);
  console.log(`  drainBackpressurePolicy=${env("STREAM_ACK_DRAIN_BACKPRESSURE_POLICY")}`);
  console.log(`  maxEngineLag=${env("STREAM_ACK_MAX_ENGINE_LAG")}`);
  console.log(`  maxProjectorLag=${env("STREAM_ACK_MAX_PROJECTOR_LAG")}`);
  console.log(`  markPublishedMode=${env("STREAM_ACK_MARK_PUBLISHED_MODE")}`);
  console.log(`  streamIntakeApiPool=${env("RUNTIME_DB_POOL_STREAM_INTAKE_API_MIN_IDLE")}/${env("RUNTIME_DB_POOL_STREAM_INTAKE_API_MAX")}`);
  console.log(`  streamIntakeBackgroundPool=${env("RUNTIME_DB_POOL_STREAM_INTAKE_BACKGROUND_MIN_IDLE")}/${env("RUNTIME_DB_POOL_STREAM_INTAKE_BACKGROUND_MAX")}`);
  console.log(`  boundaryJdbcUrl=${env("RUNTIME_DB_URL", "jdbc:postgresql://boundary-postgres:5432/reef?currentSchema=boundary")}`);
  console.log(`  projectionJdbcUrl=${env("RUNTIME_PROJECTION_POSTGRES_JDBC_URL", "jdbc:postgresql://projection-postgres:5432/reef?currentSchema=runtime")}`);
}

function applyStreamDirectNoDbProfile() {
  setValue("RUNTIME_PERSISTENCE", "noop");
  setValue("EXTERNAL_API_IDEMPOTENCY_STORE", "inmemory");
  setValue("EXTERNAL_API_COMMAND_CAPTURE_MODE", "disabled");
  setValue("STREAM_ACK_INTAKE_STORE", "inmemory");
  setDefault("STREAM_ACK_INMEMORY_INTAKE_MAX_ENTRIES", "100000");
  setDefault("STREAM_ACK_INMEMORY_INTAKE_SHARDS", "256");
  setValue("PLATFORM_HTTP_SERVER", "netty");
  setDefault("STREAM_ACK_COMMAND_STREAM", "REEF_DIRECT_NODB_COMMANDS_V2");
  setDefault("STREAM_ACK_SUBJECT_PREFIX", "reef.direct.nodb.v2.cmd.v1");
  setDefault("STREAM_ACK_COMMAND_STREAM_MAX_BYTES", "34359738368");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_ENABLED", "true");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_QUEUE_CAPACITY", "1024");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_MAX_IN_FLIGHT_PER_LANE", "256");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_BATCH_SIZE", "1");
  setDefault("STREAM_ACK_PUBLISH_PIPELINE_BATCH_LINGER_MS", "0");
  setDefault("STREAM_ACK_PARTITION_COUNT", "16");
  setDefault("MATCHING_ENGINE_DIRECT_STREAM_PARTITIONS", "0..15");
  setDefault("MATCHING_ENGINE_KAFKA_COMPRESSION_TYPE", "none");
  if (env("DEV_STREAM_DIRECT_NODB_PROJECTOR_ENABLED", "0") === "1") {
    setValue("STREAM_ACK_PROJECTOR_ENABLED", "true");
  } else {
    setValue("STREAM_ACK_PROJECTOR_ENABLED", "false");
  }
  setValue("MATCHING_ENGINE_DIRECT_STREAM_ENABLED", "true");
  setDefault("MATCHING_ENGINE_DIRECT_STREAM_BATCH_SIZE", "500");
  setDefault("MATCHING_ENGINE_DIRECT_STREAM_FETCH_TIMEOUT_MS", "100");
  setDefault("MATCHING_ENGINE_DIRECT_STREAM_POLL_MS", "1");
  setDefault("MATCHING_ENGINE_EVENT_STREAM", "REEF_DIRECT_NODB_VENUE_EVENTS_V2");
  setDefault("MATCHING_ENGINE_EVENT_SUBJECT_PREFIX", "reef.direct.nodb.v2.venue.events.v1");
  setValue("EXTERNAL_API_ABUSE_BREAKER_MODE", "off");

  console.log("stream-direct no-db settings:");
  console.log(`  publisher=${env("STREAM_ACK_PUBLISHER", "stream") || "stream"}`);
  console.log(`  kafkaBootstrapServers=${env("STREAM_ACK_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")}`);
  console.log(`  kafkaLingerMs=${env("STREAM_ACK_KAFKA_LINGER_MS", "1")}`);
  console.log(`  kafkaBatchSize=${env("STREAM_ACK_KAFKA_BATCH_SIZE", "65536")}`);
  console.log(`  kafkaCompression=${env("STREAM_ACK_KAFKA_COMPRESSION_TYPE", "lz4")}`);
  console.log(`  engineKafkaCompression=${env("MATCHING_ENGINE_KAFKA_COMPRESSION_TYPE", "") || env("STREAM_ACK_KAFKA_COMPRESSION_TYPE", "lz4")}`);
  console.log(`  runtimePersistence=${env("RUNTIME_PERSISTENCE")}`);
  console.log(`  idempotencyStore=${env("EXTERNAL_API_IDEMPOTENCY_STORE")}`);
  console.log(`  streamIntakeStore=${env("STREAM_ACK_INTAKE_STORE")}`);
  console.log(`  streamIntakeMaxEntries=${env("STREAM_ACK_INMEMORY_INTAKE_MAX_ENTRIES")}`);
  console.log(`  streamIntakeShards=${env("STREAM_ACK_INMEMORY_INTAKE_SHARDS")}`);
  console.log(`  stream=${env("STREAM_ACK_COMMAND_STREAM")}`);
  console.log(`  subjectPrefix=${env("STREAM_ACK_SUBJECT_PREFIX")}`);
  console.log(`  streamMaxBytes=${env("STREAM_ACK_COMMAND_STREAM_MAX_BYTES")}`);
  console.log(`  publishPipeline=${env("STREAM_ACK_PUBLISH_PIPELINE_ENABLED")}`);
  console.log(`  publishPipelineQueueCapacity=${env("STREAM_ACK_PUBLISH_PIPELINE_QUEUE_CAPACITY")}`);
  console.log(`  publishPipelineInFlightPerLane=${env("STREAM_ACK_PUBLISH_PIPELINE_MAX_IN_FLIGHT_PER_LANE")}`);
  console.log(`  publishPipelineBatchSize=${env("STREAM_ACK_PUBLISH_PIPELINE_BATCH_SIZE")}`);
  console.log(`  publishPipelineBatchLingerMs=${env("STREAM_ACK_PUBLISH_PIPELINE_BATCH_LINGER_MS")}`);
  console.log(`  httpServer=${env("PLATFORM_HTTP_SERVER")}`);
  console.log(`  streamProjector=${env("STREAM_ACK_PROJECTOR_ENABLED")}`);
  console.log(`  engineDirect=${env("MATCHING_ENGINE_DIRECT_STREAM_ENABLED")}`);
  console.log(`  engineDirectPartitions=${env("MATCHING_ENGINE_DIRECT_STREAM_PARTITIONS")}`);
  console.log(`  engineDirectBatchSize=${env("MATCHING_ENGINE_DIRECT_STREAM_BATCH_SIZE")}`);
  validateStreamProfile(env("STREAM_ACK_PUBLISHER", "").trim().toLowerCase() === "noop" ? "noop-ceiling" : "stream-direct-nodb");
  printStreamProfileSummary(env("STREAM_ACK_PUBLISHER", "").trim().toLowerCase() === "noop" ? "noop-ceiling" : "stream-direct-nodb");
}
