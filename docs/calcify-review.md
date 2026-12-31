# Calcify review

**31 December 2026.** A review of Calcify, the post-trade design in Reef v1, and of the sources it
cites. Code was read at [`a093599`](https://github.com/dills122/reef/tree/a093599). Research records
came from [reef-records](https://github.com/dills122/reef-records). Nothing was run.

## Verdict

**Reuse its rules and its ledger core. Do not reuse its pipeline or how it is deployed.**

The ideas hold up and no cited source contradicts them. The running money path would not survive
losing a machine, which is the thing v2 exists to show.

"Calcify" is four things that do not fully agree:

| Part | State |
|---|---|
| Phase 1 and 2: pointer, stub verifier, resolver | Running code |
| Finite P3: a toy-size money path with hard limits | Running code |
| Capacity path: ledger lanes split by instrument, SQL projection | Running code, built 12 to 16 October |
| System RFC: full lifecycle, clearing, netting | Mostly design only |

The RFC got three reviews on 2 October, as a proposal. I found no whole-system review of the capacity
path, which was built later and holds the most reusable code. "Well vetted" fits the ideas, not that
code.

## Sources

129 links, one verdict each.

| Group | Checked | Supported | Partly | Not supported | Out of date | Could not open |
|---|---|---|---|---|---|---|
| Kafka, Redpanda, Flink | 42 | 35 | 4 | 2 | 1 | 0 |
| Databases, ledgers, tools | 41 | 30 | 8 | 0 | 0 | 3 |
| Clearing, research, state fingerprints | 46 | 23 | 9 | 0 | 0 | 14 |
| **Total** | **129** | **88** | **21** | **2** | **1** | **17** |

The two unsupported ones are Kafka tickets cited for a claim that is true by another source. "Could
not open" means a dead link or a site this session could not reach.

If Calcify stays as a reference, fix these:

- A TigerBeetle architecture link used three times is dead.
- Two documents treat TigerBeetle linked transfers as a way to move money between shards. They only
  link transfers inside one request to one cluster.
- The security figure quoted for the LtHash fingerprint is out of date.
- The DTCC T+1 PDF link is dead.

The bigger problems are things it did **not** cite (findings 4, 10 and 11 below).

## Serious findings

From reading code and sources. None was reproduced.

**Surviving failures**

1. **One copy of everything.** The money path pins one log replica and no standbys
   (`FinanceProcessor.kt:162-179`, `CapacityLauncher.kt:22`).
2. **A second instance would not work.** Each lane's log position is read once at start-up and checked
   on every later task start (`CapacityLauncher.kt:77-79`, `CapacityProcessor.kt:121-124`), and the
   projector claims every lane (`CapacityLauncher.kt:89-93`).
3. **Trades could be skipped silently.** If input has been trimmed, the money path starts from the
   earliest record still kept without noticing that history is missing.
4. **The resolver can publish twice.** An instance cut off from the group coordinator, but still
   reaching the brokers, can keep publishing from a Kafka Streams timer. This is
   [KAFKA-21363](https://issues.apache.org/jira/browse/KAFKA-21363), open with no fix.

**Money and operation**

5. Cash is held per instrument lane, and no input exists to move it. A rich member can fail a trade.
6. One refused trade stops its whole lane.
7. Each lane ledger can issue at most about 9.2 billion dollars of cash (a 64-bit limit).

**Proof**

8. CI does not run the capacity path's broker or crash tests.
9. The money path has never faced a broker kill, a lost machine or a network split, and there is no
   separate checker.

**The log broker**

10. Redpanda does not implement the server side of
    [KIP-890](https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense),
    Kafka's fix for a transaction protocol flaw. Redpanda says it is not susceptible. I could not
    confirm that either way. The design never mentions it.
11. A record says transaction ids stop a second process from forking the ledger. They do not by
    themselves, because each instance gets its own id. The real guard is a consumer group check, and
    I found no statement that Redpanda enforces it.

## Keep, change, drop

**Keep**

- The venue log is the source, and post-trade never rewrites it
- One writer per partition, pure processors, output and input position committed together
- Stable ids, and the same request twice has one effect
- Cash and securities move together or not at all; a shortfall is a recorded failure and a numbered
  retry
- Exact integers, and every asset sums to zero
- A hash chain and state fingerprint on every ledger decision
- A fenced SQL projector that is safe to replay
- Separate words for accepted, executed, booked, settled and visible
- Never drop an executed trade
- A second, naive ledger as a test oracle

**Change**

| Calcify | v2 |
|---|---|
| Ledger split by instrument, cash per lane | One owner per market |
| Flat accounts, one cash asset, 64-bit money | Members and accounts, wider money |
| Two inputs merged by timestamp | One ordered input per owner |
| Refusals unrecorded, a bad trade stops the lane | Record them, hold the bad trade aside |
| Restore by scanning the whole store | A warm standby |
| SQL holds current balances only | Also every movement, with times |
| No settlement date | A settlement schedule |

**Drop**

- Pointer, stub verifier, receipt and resolver stages. A new engine can put both members on the trade.
- Kafka Streams and the single-copy settings
- The finite profile's registration steps and hard limits
- Arena credit, the 10,000 trades a second target and the combined capture-and-settle shortcut

**Build new**

Novation, netting and fails, then allocation and affirmation. Calcify's documents give netting rules;
it has no netting code. They also leave open what happens when one member fails inside a netting set.

## The reusable code

The capacity ledger is small, deterministic Kotlin, about 1,300 lines in `calcify/finance`:
`FinanceModel`, `CapacityLedger`, `FlatStateTrie`, `EntityFilter`, `StateCommitment` and
`DecisionChain`. A copy passed 54 tests on its own, with the store, wire and key-value interface it
needs.

## Detail

Working notes written by AI agents during the review:
[architecture](notes/calcify-architecture.md), [ledger](notes/calcify-ledger.md), sources
([streaming](notes/sources-streaming.md), [databases](notes/sources-stores.md),
[clearing](notes/sources-clearing.md)). Not every Calcify file was read.
