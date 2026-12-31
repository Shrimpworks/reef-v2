# Calcify source check: clearing, settlement, architecture, research and state commitments

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Checked 2026-12-31 (UTC). Repositories were read only.

Path keys: `R/` = `reef:docs/`; `REC/` = `reef-records:records/reef/docs/`.

Weight: HIGH = a design choice rests on the claim; LOW = background. No affected claim turned out to be HIGH.

## Counts (one verdict per URL, 46 URLs)

| Verdict | Priority (29) | State commitments (17) | Total |
| --- | --- | --- | --- |
| SUPPORTED | 19 | 4 | 23 |
| PARTLY | 7 | 2 | 9 |
| NOT SUPPORTED | 0 | 0 | 0 |
| CONTRADICTED | 0 | 0 | 0 |
| STALE | 0 | 0 | 0 |
| UNREACHABLE | 3 | 11 | 14 |

One claim inside a PARTLY row is out of date (LtHash "at least 200-bit security", row 7).

## Documents cited below

| Key | File |
| --- | --- |
| TC | `R/work/CALCIFY_ARENA_THROUGHPUT_CONTRACT.md` |
| CP | `R/work/CALCIFY_ARENA_CREDIT_POLICY.md` |
| RFC | `R/work/CALCIFY_SYSTEM_ARCHITECTURE_RFC.md` |
| SAR | `REC/research/CALCIFY_SYSTEM_ARCHITECTURE_RESEARCH_2026-10-02.md` |
| SSR | `REC/research/CALCIFY_SINGLE_SERVER_ARCHITECTURE_REVIEW_2026-10-11.md` |
| P2R | `REC/research/CALCIFY_PHASE2_ARCHITECTURE_REVIEW_2026-09-29.md` |
| IR | `REC/research/calcify-system-architecture-inputs/initial-review.md` |
| ORFC | `REC/research/calcify-system-architecture-inputs/original-rfc.md` |
| CDI | `REC/work/CALCIFY_COMBINED_DECISION_INVESTIGATION.md` |
| P2D | `REC/work/CALCIFY_PHASE2_DISCOVERY.md` |
| SWI | `REC/work/CALCIFY_STORE_WRITES_INVESTIGATION.md` |
| SCI | `REC/work/CALCIFY_STATE_COMMITMENT_INVESTIGATION.md` |
| CPR | `REC/work/CALCIFY_COMMITMENT_PRACTICE_RESEARCH_2026-10-14.md` |
| OSP | `REC/work/CALCIFY_OVERNIGHT_SESSION_PLAN.md` |

## Priority batch

| # | Source | Cited at | Verdict | What the source says (quotes are exact) | Claim affected and weight |
| --- | --- | --- | --- | --- | --- |
| 1 | https://aeron.io/docs/cluster-quickstart/replicated-state-machines/ | SAR:170, IR:293 | SUPPORTED | Raft, deterministic state machine, cluster time, snapshots. | - |
| 2 | https://apple.github.io/foundationdb/testing.html | SSR:365 | PARTLY | Supports simulation with network, machine and disk failures: "Determinism is crucial in that it allows perfect repeatability". Also: "we use a combined regime of robust simulation, live performance testing, and hardware-based failure testing". Nothing on clock faults or shrinking traces; seeds appear only for unit tests. | "disk/network/clock/failure schedules ... persist failing seeds and shrink traces". The column is "Concrete adoption", so clock faults and shrinking are the author's additions. LOW |
| 3 | https://arxiv.org/html/2501.05262v3 | CPR:77 (claim at CPR table, QMDB row) | PARTLY | Figures and pipeline confirmed. Quoted words are not in the paper: it says "in a matter of milliseconds for the previous example of 1 billion entries", not "milliseconds for about 1 billion entries". | Quote accuracy only. LOW |
| 4 | https://arxiv.org/html/2511.13582v1 | SCI:46 | SUPPORTED | Compares MMR and MMB. Note: the paper says MMR backward bagging "takes logarithmic time and needs to be fully recomputed after each append", so "O(1) amortized" covers the frontier update, not producing a root each time. | Background to the append-only option. LOW |
| 5 | https://docs.alpaca.markets/us/docs/websocket-streaming | TC:64 | SUPPORTED | Fill events carry price, qty, position_qty; a "calculated" event covers "remaining settlement calculations are still pending" (listed by the page as a rare event). | - |
| 6 | https://docs.temporal.io/workflows | SAR:172 | SUPPORTED | Durable workflow orchestration. | - |
| 7 | https://engineering.fb.com/2019/03/01/security/homomorphic-hashing/ | SCI:45 | PARTLY | LtHash, 2KB output and deployment confirmed. No security level on the page: "For more information about this work, see our paper." The 200-bit figure rests on row 37 (unreachable) and is out of date per row 10. | "LtHash ... at least 200-bit security". LtHash is parked, not adopted. LOW |
| 8 | https://github.com/LMAX-Exchange/disruptor/blob/master/src/docs/asciidoc/en/disruptor.adoc | P2D:135 | SUPPORTED | In-memory, single writer; no post-match join described (as the note says). Read from a git clone. | - |
| 9 | https://github.com/cometbft/cometbft/blob/main/spec/core/data_structures.md | CPR:71 | SUPPORTED | AppHash is "returned by the application after executing and committing the previous block". Read from a git clone. | - |
| 10 | https://github.com/solana-foundation/solana-improvement-documents/blob/main/proposals/0215-accounts-lattice-hash.md | CPR:76 | PARTLY | Size, XOF, no inclusion proofs, 128-bit target, activation confirmed. The 2^81 attack is not separate from ePrint 2026/2083, it comes from it: "A subsequent analysis [6, Section 6.1] describes a collision attack on these parameters with an expected cost of approximately `2^81` hash queries", where [6] is ePrint 2026/2083, "Polynomial-Time Collision Attacks on LtHash". The proposal adds "The reported query complexity is below `2^128`, but the evaluated attack remains impractical". | CPR says the ePrint argues a cost "below the original 200-bit claim". It is below the 128-bit target itself. This weakens "LtHash is the successor that addresses the margin" (CPR section 2). Spike candidate only. LOW, but fix before any LtHash spike. |
| 11 | https://github.com/transparency-dev/merkle/blob/main/docs/compact_ranges.md | SCI:46 | SUPPORTED | O(log N) size; incremental appends total O(N); root nodes are recomputed from the range. | - |
| 12 | https://jepsen.io/analyses/tigerbeetle-0.16.11 | SSR:364 | SUPPORTED | Versions 0.16.11 to 0.16.30; timestamp order then semantics; indefinite errors. | - |
| 13 | https://lmax-exchange.github.io/disruptor/disruptor.html | SSR:359 | SUPPORTED | Single writer, batching, mechanical sympathy. | - |
| 14 | https://martinfowler.com/articles/lmax.html | CPR:78, SWI:126 | SUPPORTED | Nightly snapshot, restart "less than a minute", input journal. Note: CPR adds "The LMAX list notes the article is somewhat out of date"; not found in the article or in the LMAX repository, wiki or site pages checked. | Side remark, source unknown. LOW |
| 15 | https://new.nzx.com/services/nzx-clearing/the-role-of-nzx-clearing | CDI:100 | PARTLY | "NZC becomes the central counterparty to both the buy and sell side of the trade through the process of novation"; "Nets Clearing Participants' settlement obligations (BIS Model 3)". No T+1 or T+2 and no "confirmation" step on the page. The depository also offers "Real-Time Gross Settlement (RTGS) functionality (BIS Model 1) of OTC trades". | "keep capture (novation, confirmation) and settlement as separate steps because settlement is netted and deferred (T+1, T+2)". The "no reason to log them separately" conclusion is the author's inference; this page does not show it. Feeds the adopted combined capture-and-settle mode, but that decision rests on measurements. LOW |
| 16 | https://people.eecs.berkeley.edu/~daw/papers/genbday.html | SCI:45 | SUPPORTED | Page and linked paper: k-sum cost O(k 2^(n/(1+floor lg k))), consistent with design 4.2 of `CALCIFY_FINANCE_STATE_COMMITMENT_DESIGN.md` (128 bits at n = 3072 with up to 2^22 entities and two elements each). | - |
| 17 | https://sre.google/workbook/data-processing/ | TC:66 | SUPPORTED | "X% of data processed in Y", oldest-data age, golden data. | - |
| 18 | https://sre.google/workbook/implementing-slos/ | TC:65 | SUPPORTED | SLI specification versus implementation; latency, coverage, correctness, freshness. | - |
| 19 | https://www.bis.org/committees/cpmi/pfmi/overview | RFC:493, SSR:386, SAR:181, ORFC:581 | SUPPORTED | Principles 8 and 12. See ordering note 2 for RFC:492. | - |
| 20 | https://www.bis.org/publications/principles-financial-market-infrastructures.pdf | CP:19 | SUPPORTED | Principles 4, 7, 12, 13 (April 2012). See note 6 on principle 13. | - |
| 21 | https://www.dtcc.com/-/media/Files/PDFs/T2/Accelerating-the-US-Securities-Settlement-Cycle-to-T1-December-1-2021.pdf | P2R:30 | UNREACHABLE | HTTP 404, "Not Found \| DTCC". Dead link; a second copy on a co-publisher host was refused by the proxy. | "DTCC describes allocation, confirmation, and affirmation as subsequent institutional steps". Replace the link. LOW |
| 22 | https://www.dtcc.com/clearing-and-settlement-services/equities-clearing-services/cns | ORFC:580 (used at ORFC:275) | SUPPORTED | Old URL redirects to row 23. Netting to member and security positions; "maintains records of securities and cash balances". | - |
| 23 | https://www.dtcc.com/products-and-services/clearing-settlement-services/equities-clearing/cns | RFC:697, SSR:379, SAR:180, IR:320 | PARTLY | Netting, novation, guarantee, fail control and "partial settlements are permitted" (in a collapsed section) confirmed. The page says "By netting eligible transactions into a single daily position per security and Member"; it does not say executed-trade history is retained. | "Netting reduces eligible obligations, not executed-trade history" (RFC:697) and "rather than erasing gross trades", labelled "Fact" (SAR:180). Sound as Reef's own rule, not as a DTCC statement. LOW |
| 24 | https://www.fixtrading.org/online-specification/ | RFC:492, SAR:179 | UNREACHABLE | Redirects to a non-www host that the proxy refused (403). | SAR:179 "FIX separates allocation, confirmation, trade capture and settlement instructions" is supported by row 25. Point both citations at the PDF. LOW |
| 25 | https://www.fixtrading.org/wp-content/uploads/download-manager-files/FIX-Latest-Specification-PostTrade.pdf | P2R:30 | SUPPORTED | Separate categories, TradeReportID versus TradeID, cancel/replace, affirmation. Note: the file is a snapshot "As of EP97, August 2019" despite "Latest" in the name. | - |
| 26 | https://www.investor.gov/introduction-investing/general-resources/news-alerts/alerts-bulletins/investor-bulletins/new-t1-settlement-cycle-what-investors-need-know-investor-bulletin | TC:63 | SUPPORTED | "The compliance date for the rule amendments is May 28, 2024". | - |
| 27 | https://www.rba.gov.au/payments-and-infrastructure/financial-market-infrastructure/clearing-and-settlement-facilities/standards/securities-settlement-facilities/2024/standard-10.html | CDI:100 | PARTLY | Model 1 described correctly, but the quoted words are not verbatim. Source: "contemporaneously and on a trade-by-trade (or line-by-line) basis in real time". CDI has "contemporaneously and trade-by-trade in real time". | Quote accuracy only. LOW |
| 28 | https://www.rfc-editor.org/rfc/rfc9162.html | SCI:46 | SUPPORTED | Append-only Merkle tree with consistency proofs. | - |
| 29 | https://www.sec.gov/exams/educationhelpguidesfaqs/t1-faq | ORFC:582 | UNREACHABLE | 403, "SEC.gov \| Request Rate Threshold Exceeded", on repeated tries. | Listed as D3, never cited inline. LOW |

## State-commitment batch (lower priority)

"Via copy" means the cited page was not read; an official copy or the source it is generated from was.

| # | Source | Cited at | Verdict | What the source says | Claim affected and weight |
| --- | --- | --- | --- | --- | --- |
| 30 | https://bitcoincore.org/en/doc/30.0.0/rpc/blockchain/gettxoutsetinfo/ | CPR:83 | SUPPORTED | Via copy (bitcoin v30.0 `src/rpc/blockchain.cpp`): `hash_serialized_3` (default), `muhash`, `none`. | - |
| 31 | https://blog.ethereum.org/2023/09/12/geth-v1-13-0 | CPR:75 | UNREACHABLE | No official copy of the post. Checked the claim against go-ethereum `triedb/pathdb` instead: `maxDiffLayers = 128`, reverse diffs and shutdown journal confirmed. But one state history is written per diff layer (per block) as it leaves the window, in v1.13.0, v1.16.0 and current code. What is batched is the flush of buffered trie nodes and state. | CPR Geth row and Q12: reverse diffs written "in batches off the hot path" is wrong for the histories (in v1.13.0 the write was synchronous inside the commit). It motivated suggestion 2 (batch the undo ring); design 5.6 uses one put per decision. LOW |
| 32 | https://developers.diem.com/docs/technical-papers/jellyfish-merkle-tree-paper | SCI:47 | SUPPORTED | Via copy (diem/diem repository, markdown and PDF): radix 16, LSM design. Notes: empty subtrees become a placeholder digest, not "that leaf"; JMT proofs stay binary ("the proof format will always be indistinguishable from that of the equivalent AMT"), so SCI's "radix 16 about 45" blocks estimate (flat 16-child hashing) does not describe JMT. | Rejection of higher radix. LOW |
| 33 | https://docs.monad.xyz/monad-arch/consensus/asynchronous-execution | CPR:73 | UNREACHABLE | - | "D = 3" comparison used for Q11. LOW |
| 34 | https://docs.monad.xyz/monad-arch/consensus/deferred-execution | CPR:73 | UNREACHABLE | - | Same. CPR itself says it got a 404. LOW |
| 35 | https://doxygen.bitcoincore.org/class_mu_hash3072.html | SCI:45 | PARTLY | Via copy (v30.0 `src/crypto/muhash.h`): "representing the running value as a fraction" with one "modular inverse" confirmed. The timings are not there; the header only links a 2017 mailing list thread. | "1.2 us to expand an element, 1.5 to 2.5 us per multiplication" is unverified. SCI's decision uses its own JDK measurements. LOW |
| 36 | https://eips.ethereum.org/EIPS/eip-7862 | CPR:72 | PARTLY | Via copy (ethereum/EIPs): draft, one-block delay, pre-state retention, one slot proof latency confirmed. Quote is wrong: the text is "State root computation is a significant bottleneck in block production". | CPR quotes "a major bottleneck in block production". LOW |
| 37 | https://eprint.iacr.org/2019/227 | SCI:45 | UNREACHABLE | No arXiv or GitHub copy. | 200-bit claim; see rows 7 and 10. LOW |
| 38 | https://eprint.iacr.org/2026/2083.pdf | CPR:76 | UNREACHABLE | arXiv title search found nothing. Its headline figure is reported in row 10. | LtHash margin. LOW |
| 39 | https://ethresear.ch/t/delayed-execution-design-tradeoffs/21877 | CPR:72 | UNREACHABLE | - | Delayed-root tradeoffs. LOW |
| 40 | https://forum.sei.io/t/seidb-improving-long-term-storage/22 | CPR:80 | UNREACHABLE | - | memiavl row (CPR already says search summary). LOW |
| 41 | https://hackernoon.com/benchmarking-rocksdbs-three-amplification-factors | SWI:125 | UNREACHABLE | - | RocksDB amplification; row 44 covers the topic. LOW |
| 42 | https://learn.chatgpt.com/docs/environments/git-worktrees | OSP:163 | UNREACHABLE | - | Process note, not design. LOW |
| 43 | https://reth.rs/docs/src/reth_trie_parallel/state_root_task.rs.html | CPR:74 | SUPPORTED | Via copy (paradigmxyz/reth): a background "multiproof and sparse-trie pipeline that computes state roots incrementally while a block executes"; parallel subtrie hashing above a dirty-leaf threshold; trie preserved across payloads. The logic has moved out of this file into `crates/engine/tree` and `crates/trie/sparse`. The "v2.0" and "1-2ms" statements belong to row 45. | - |
| 44 | https://www.mintlify.com/facebook/rocksdb/guide/tuning-performance | SWI:125 | SUPPORTED | Via copy (official RocksDB wiki, Tuning Guide): universal compaction is "intended to decrease write amplification. However, it may increase read amplification and always increases space amplification". Cite the wiki instead of the mirror. | - |
| 45 | https://www.paradigm.xyz/2026/04/releasing-reth-2-0 | CPR:74 | UNREACHABLE | - | "final root step just 1-2ms" unverified. LOW |
| 46 | https://www.theblock.co/post/343093/aptos-unpacked-scaling-beyond-limits | CPR:81 | UNREACHABLE | - | Aptos row (CPR already says search summary). LOW |

## Delivery-versus-payment, netting and settlement ordering (BIS, DTCC, RBA, SEC material)

No statement about DvP itself was found wrong: atomic gross DvP is model 1, and PFMI principle 12 says to eliminate principal risk "by conditioning the final settlement of one obligation upon the final settlement of the other". The points below are gaps. All are LOW because netting is deferred and the product is a simulator, but items 1 to 3 should be in the netting contract before netting is built.

1. **Failure inside a netting set.** The netting contract (RFC section 9 capability table; ORFC 9.2) does not say whether a failed net obligation is guaranteed or the set is unwound, or how DvP applies to net legs. RBA standard 10.2.5: a default "that triggered recalculation of obligations within the net settlement batch could, if obligations were sufficiently large, cause survivors to face significant liquidity pressures on a short horizon". PFMI 3.4.12 and 3.4.13 require collateral or other resources for DvP models 2 and 3 to avoid or mitigate an unwind. The RFC does ask for "credit/default rules before calling it CCP behavior" under Clearing / novation; netting needs the same.
2. **Gross-before-netting is Reef's choice.** RFC:492 "Gross journal proof precedes netting" sits next to the FIX and PFMI citations. Neither source read (FIX PDF, PFMI) orders gross settlement proof before netting; PFMI accepts net settlement (DvP models 2 and 3). RBA 10.2.6 expects trade-by-trade settlement only where individual trade values are large. Label the sentence as a design decision.
3. **Fail handling.** CNS handles fails by "marking open fail positions to market daily and re-netting them with new activity", allows partial settlement, and has buy-in notices that raise a member's allocation priority. The Calcify documents searched have no re-netting, mark-to-market of fails or buy-in. Partial settlement is listed in RFC section 9.
4. **Pending gross obligations.** ORFC:314 says funding only "permits a new recorded attempt". There is no queue or automatic retry. PFMI says an RTGS system "may be able to reduce its liquidity needs by implementing a queuing facility or other liquidity-saving mechanisms". Arena prefunding reduces the need there.
5. **Finality and revocation.** `R/work/CALCIFY_DISCOVERY.md:62` says "Financial commit defines finality". PFMI 3.8.8 also wants a clearly defined point "after which unsettled payments, transfer instructions, or other obligations may not be revoked". No such cut-off or value-date deadline for pending obligations was found.
6. **Participant default.** CP cites principle 13, which asks for "effective and clearly defined rules and procedures to manage a participant default". CP defers loss allocation: "Any loss allocation/write-off is a new versioned operator decision, outside this model". Acceptable for a simulator that claims no compliance, but it is an open rule.
7. **SEC.** Only the investor.gov bulletin was readable. It confirms T+1 and says nothing on affirmation, DvP or netting. No same-day affirmation statement could be checked.

## Method

- Pages and PDFs were fetched through the proxy into a scratch folder; GitHub material was read from read-only clones.
- For blocked hosts in the lower-priority batch, only GitHub or arXiv copies were tried.
- The Temporal documentation page contains text addressed to AI agents (asking them to call a search or feedback service). It was ignored.
