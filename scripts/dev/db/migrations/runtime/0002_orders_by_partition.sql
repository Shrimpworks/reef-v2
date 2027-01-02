-- The engine accepts an order id once for each run in each partition of the command log, so the partition is part of
-- what tells one order from another. Orders that did not come through the log have partition 0.
ALTER TABLE runtime.orders ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runtime.executions ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runtime.trades ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runtime.runtime_events ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runtime.order_lifecycle_state ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runtime.order_lifecycle_dirty ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0;

-- What is stored already: an event's number is its place in the log times 100, and the place has the partition above
-- its lowest 48 bits. Until now a run had one order for an id, so the order's own events say where it belongs.
UPDATE runtime.runtime_events SET partition_id = sequence_number / 100 / 281474976710656
WHERE sequence_number / 100 >= 281474976710656;

CREATE TEMPORARY TABLE order_partitions ON COMMIT DROP AS
SELECT DISTINCT ON (run_id, order_id) run_id, order_id, partition_id
FROM runtime.runtime_events
WHERE event_type IN ('OrderAccepted', 'OrderRejected')
ORDER BY run_id, order_id, event_type, sequence_number DESC;
DELETE FROM order_partitions WHERE partition_id = 0;
ANALYZE order_partitions;

UPDATE runtime.orders target SET partition_id = known.partition_id FROM order_partitions known
WHERE known.run_id = target.run_id AND known.order_id = target.order_id;
UPDATE runtime.executions target SET partition_id = known.partition_id FROM order_partitions known
WHERE known.run_id = target.run_id AND known.order_id = target.order_id;
UPDATE runtime.trades target SET partition_id = known.partition_id FROM order_partitions known
WHERE known.run_id = target.run_id AND known.order_id = target.buy_order_id;
UPDATE runtime.order_lifecycle_state target SET partition_id = known.partition_id FROM order_partitions known
WHERE known.run_id = target.run_id AND known.order_id = target.order_id;
UPDATE runtime.order_lifecycle_dirty target SET partition_id = known.partition_id FROM order_partitions known
WHERE known.run_id = target.run_id AND known.order_id = target.order_id;

ALTER TABLE runtime.orders DROP CONSTRAINT orders_pkey, ADD PRIMARY KEY (run_id, order_id, partition_id);
ALTER TABLE runtime.order_lifecycle_state
  DROP CONSTRAINT order_lifecycle_state_pkey, ADD PRIMARY KEY (run_id, order_id, partition_id);
ALTER TABLE runtime.order_lifecycle_dirty
  DROP CONSTRAINT order_lifecycle_dirty_pkey, ADD PRIMARY KEY (run_id, order_id, partition_id);
