# Order execution contract

[`proto/order_execution.proto`](proto/order_execution.proto) is what an intake service and the
engine share. Either side can be replaced by anything that keeps the messages and the rules below.
Both languages' code is generated from it by `scripts/generate-proto.sh`, and
`scripts/check-proto-additive.sh` refuses changes that would break the other side.

## Rules the messages cannot say

**Resending is safe, and required.** A caller that gets no reply does not know whether the command
arrived. It resends the same command and never reports it as refused on its own.

- The engine answers a repeat of `(run_id, participant_id, command_id)` with its first result and
  changes nothing. Trace ids, actor and time may differ between attempts. It remembers the last
  100,000 answers.
- The same key with different content is rejected with `COMMAND_ID_CONFLICT`.
- Without a `command_id` there is no such protection.

**Values.**

- Quantities are whole units and prices are nanos of the currency, both as decimal strings.
- `occurred_at` is RFC 3339. It is the time of the command, and results carry it.
- `TIME_IN_FORCE_DAY` rests. `TIME_IN_FORCE_IOC` fills what it can and cancels the rest.
  Unspecified rests.

**Rejections** come back as an `OrderRejected`, not as a gRPC error. Codes: `VALIDATION_ERROR`,
`CURRENCY_MISMATCH`, `DUPLICATE_ORDER_ID`, `NOT_FOUND`, `ORDER_CONTEXT_MISMATCH`, `INVALID_STATE`,
`SELF_TRADE_PREVENTION`, `MARKET_INTEGRITY_CONTROL`, `SESSION_STATE_REJECT`,
`UNSUPPORTED_MATCH_ALGORITHM`, `COMMAND_ID_CONFLICT`.

**Determinism.** The same commands in the same order give the same results, trade ids included.

## Results in the log

Fed from the log, the engine publishes its results as JSON batches.
[`samples/engine-results.json`](samples/engine-results.json) holds real ones, with the orders the
engine then had. The engine's tests check that it still publishes exactly these, and the runtime's
tests check that the order views built from them show those orders.

- Every result names its run: `acceptedOrder.runId` for a new order, `runId` for a cancel or a change.
  An accepted change also carries the order's new `quantityUnits` (the new total, filled units
  included) and `limitPrice`.
- A reader needs nothing else: results alone give every order's status, size, price and fills.
- The position in the log is the order of events. `occurredAt` is the client's clock and promises
  nothing.

## Not promised yet

Called directly over gRPC, the engine keeps its books and its answers in memory. A restart loses
both, and a resend after a restart is treated as new. Fed from the log, it rebuilds both by replay. It
then refuses a repeat with `DUPLICATE_COMMAND`, whatever its content, because the first answer is
already in the log of results.
