# Where we stopped

Paused on 2 January 2027, in the middle of step 5, "able to stay on". Steps 1 to 4 are done.

- **`main`** is at `9f89855`. Every test passes, here and on GitHub. Nothing unfinished is on it.
- **`paused-step-5`**, this branch, is `main` plus the three commits below. Delete this file when they are on `main`.

## The three commits

| Commit | What it does | State |
|---|---|---|
| `938f3c4` | The order views keep two orders with one id apart if they are in different partitions. Databases are migrated. | Every test passes. **View speed not settled**, see below. |
| `7f97f99` | Each partition matches on its own. Before, partitions shared one list of order ids, so a restart could decide differently from the first time. | The new tests pass and failed before the change. Not run since: the full set. Intake and matching are as fast as before. |
| `Not tested yet: …` | A command of an unknown kind no longer holds up the order views, and a failed command is no longer recorded as accepted. | Written, **no test run yet**. |

Speed, old version (`97c9c43`) against `7f97f99`, both on one machine with 4 CPUs, taking turns:

| | Old | New |
|---|---|---|
| Orders accepted a second, 4 runs of 30 s each | 6,141 (5,962 to 6,286) | 6,164 (5,795 to 6,749) |
| CPU for one order, all parts | 413 µs | 415 µs |
| Results a second into the order views, 2 runs of 10 s each | 2,112 and 1,932 | 1,900 and 1,916 |

The views may have become a little slower. Two short runs cannot tell.

## To start again

1. Look at what GitHub's tests say about this branch. They run on every push and include the new ones.
2. Third commit: take its changes outside the tests away for a moment and see `OrderViewsTest` and `tests/fastpath/run.sh` fail,
   then put them back and see them pass. Build the runtime first (`./gradlew installDist`), or the script runs an old one.
3. Measure the views again, old against new, at least 3 longer runs each, taking turns (the rule in
   [throughput.md](throughput.md)). The stress profile switches the projectors off: set `STREAM_ACK_PROJECTOR_ENABLED` and
   `ORDER_LIFECYCLE_PROJECTOR_ENABLED` to `true`. If the new version is slower by more than the runs differ among
   themselves, find out why before it goes to `main`.
4. Run every test, then put the commits on `main`.

## What is left of step 5

- **Restart (5.1).** Reading the log back is done, on `main`: a million commands took 31 seconds and take 7, and there is no
  time limit any more. Next were snapshots, with v1's own code (`internal/app/service_snapshot.go`), one for each partition.
  **Measure first whether they help:** how long v1's code takes to save and load a million orders, against those 7 seconds.
  The engine keeps up to 250,000 finished orders a book, so a snapshot can be nearly as big as the log. If it helps: take it
  between batches, write it in the background, and store with it the place in the log and the last million command ids.
- **Slowing intake down (5.2).** The limit for a slow engine works but is off unless it is set (`STREAM_ACK_MAX_ENGINE_LAG`).
  Nothing watches storing. Idea: compare the end of the command log with the last stored place, for each partition; that
  covers matching and storing at once. Ask Kafka over one connection, not one for each partition.
- **Storing (5.3, 5.5, 5.6).** One thread stores all results. Remembering orders in Postgres, the default, was never
  speed-tested. Small speed-ups: bigger reads from Kafka, one shared admin connection, an index for "my orders".
- **Limits and warnings (5.10, 5.11).** Open orders stay in memory, about 3.6 KB each, and nothing warns when memory or disk
  runs out.

## Decisions for the owner

1. **How much history to keep?** Postgres grows by about 7 KB an order and nothing is ever deleted. (5.4)
2. **May an order id be used again** once the engine has forgotten the finished order? I suggest: yes, and the views keep both. (5.9)
3. **"My orders"** shows an order's size as first sent. Show its current size as well? I suggest yes.

After step 5 come step 6, easy to pick up, and then post-trade. Neither has been started.
