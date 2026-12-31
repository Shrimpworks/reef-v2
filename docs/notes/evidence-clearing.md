# Fact check: post-trade design (CCP, shards by clearing member)

> Working note by an AI agent, 31 December 2026. Code claims come from reading; nothing was run.
> `reef:` is dills122/reef and `reef-records:` is dills122/reef-records.

Date of check: 2026-12-31.

## Source status labels

- **READ**: I downloaded the text and read the relevant section myself.
- **READ (via fetch tool)**: the fetch tool's small model answered from the page.
- **SUMMARY**: only a search-result summary. Wording attributed to these sources is the summary's, not verified against the document.

Access, second pass: www.bis.org, www.sec.gov and www.rba.gov.au became reachable. READ in this pass: the 1992 DvP report, the PFMI (April 2012) and NSCC filings on sec.gov. Still unread: the current NSCC rulebook and DTC service guide (www.dtcc.com redirects to files.dtcc.com, which is blocked). NSCC rule text below comes from filing exhibits and may not be the current wording. Anything still marked SUMMARY was not re-checked.

## Verdict on the claim

Claim: "each obligation touches one member, so its cash and securities settle in that one shard, and no coordination across shards is needed on the normal path."

- "Each obligation touches one member": correct (novation).
- "Netting can be computed per member, in that member's shard": correct. It follows from novation: a member's net position against the CCP depends only on that member's obligations.
- "Cash and securities settle in that one shard with no cross-shard coordination": **wrong** for CCP settlement. It breaks on a single trade with no failure.

Minimal counterexample (my own reasoning): A (shard 1) sells 100 X to B (shard 2) at price p.
- Shard 1: A delivers 100 X to CCP@1. CCP@1 must pay A 100p, but has received no cash.
- Shard 2: B pays 100p to CCP@2. CCP@2 must deliver 100 X to B, but holds none.
Both legs need a transfer between the CCP's own sub-accounts. Per instrument, net positions sum to zero over all members, not within a shard.

Ways a shard could pay out anyway, and why each fails:
1. CCP sub-account holds inventory: real CCPs deliver what sellers deliver; I found no source showing a CCP keeping own-account stock for this.
2. CCP sub-account goes negative in securities: that is securities creation. Forbidden for a CSD: PFMI Principle 11 key consideration 2 and para 3.11.3 (READ); CSDR Art. 37(3) (SUMMARY). See 'Short positions' under Q3 for the limit of this.
3. Apply each side from the ordered log and let the contra balances offset later: valid only if pay-in can never fail (pre-funded), and then the sub-account is an accounting contra account, not custody.

Also: detecting a fail is not local. A buyer's shard cannot know a seller in another shard failed to deliver unless it hears from that shard. So the check for the exceptional case is itself normal-path coordination.

## Q1. Novation and multilateral netting

- CCP: interposes itself between counterparties to contracts, "becoming the buyer to every seller and the seller to every buyer". PFMI wording as reproduced in the RBA glossary.
  - https://www.rba.gov.au/payments-and-infrastructure/financial-market-infrastructure/clearing-and-settlement-facilities/standards/central-counterparties/2012/glossary.html (SUMMARY)
  - Same phrase read in https://arxiv.org/pdf/1506.08595 (READ, secondary).
- Novation: the original buyer-seller obligation is discharged and replaced by obligations with the CCP. RBA glossary (SUMMARY, snippet cut off); CPMI glossary https://www.bis.org/cpmi/glossary.pdf (SUMMARY).
- Netting: offsetting of obligations between or among participants, reducing number and value of payments or deliveries. RBA glossary (SUMMARY).
- https://en.wikipedia.org/wiki/Central_counterparty_clearing (READ): trade A-B becomes A-CCP and CCP-B.
- Official PFMI para 1.13 (READ, https://www.bis.org/publications/cpmi-paper/d101a.pdf): the CCP definition above is confirmed verbatim.

Design status: correct.

## Q2. DvP models (CPSS, September 1992)

READ: https://www.bis.org/publications/delivery-versus-payment-securities-settlement-systems.pdf, paras 1.9, 2.3, 3.3, 3.14-3.21.

- Model 1: securities and funds both trade by trade (gross), final at the same time.
- Model 2: securities gross with final transfer throughout the cycle; funds net, final at end of cycle.
- Model 3: both net, both final at end of cycle.

"Net per member, both legs settled at the cut-off" = Model 3.

What Model 3 requires (para 3.14): the system checks the participants in a net debit position, and "If and only if all participants in net debit positions have sufficient balances of funds and securities, final transfers of the net securities balances and net funds balances are executed." The condition is over ALL participants. Shards that each finalise independently do not implement this.

- Paras 3.16-3.19: if one participant fails to settle, some or all of its transfers may be unwound and others' obligations recalculated.
- Para 3.21: in some Model 3 systems completion is guaranteed by the operator or by a clearing corporation acting as central counterparty.
- The models classify how a settlement system transfers. CCP netting is a clearing step (para 2.3). CCP-netted obligations can also be settled instruction by instruction, so the design must say which.
- US CNS is not textbook Model 3: see Q3, deliveries are free of payment and money is a separate function. Calling DTC "Model 2" remains my inference.

## Q3. Can the CCP deliver or pay before it receives?

### Securities: NSCC CNS (READ)
- Procedure VII, as reproduced in a 2018 filing exhibit (https://www.sec.gov/files/rules/sro/nscc/2018/34-84256-ex5.pdf):
  - Securities received from members with short positions go into NSCC's account at the depository; NSCC then instructs delivery from that account to members with long positions.
  - If a short member's quantity on deposit is insufficient, "a partial movement occurs". Open positions are recycled the next day and netted with new trades. An open long is the member's fail-to-receive; an open short is its fail-to-deliver. NSCC is contra to both.
  - All security movements are made "free"; money settlement is a separate function.
  - Day cycle is continual, with entries every few minutes as securities become available. Short members can hold back delivery with exemptions.
- 2019 filing (https://www.sec.gov/files/rules/sro/nscc/2019/34-87023.pdf): long positions "are allocated to Members as the securities are received by NSCC". Priority groups; members can request priority.
- 2025 order (https://www.sec.gov/files/rules/sro/nscc/2025/34-104270.pdf): "CNS can only allocate shares if a Member with a Short Position makes the delivery into CNS on the Settlement Date."
- Initial allocation order (2025 filing exhibit, https://www.sec.gov/files/rules/sro/nscc/2025/34-102077-ex5.pdf): priority groups, then for the day cycle age and random numbers.

### Money in CNS (READ, same 2018 exhibit, section F)
- Net CNS money settlement = Closing Money Balance (contract money for settling trades, dividends, etc.) minus Net Market Value of positions still open. So open (failed) positions are marked to current market value, and cash is not tied delivery by delivery.

### Short positions: may a CCP create one?
- A depository securities account may not go negative (PFMI KC 11.2; para 3.11.3 says crediting another participant from an overdraft "would effectively be creating securities"). READ.
- A CCP's obligation ledger does carry shorts and longs (CNS fail-to-deliver / fail-to-receive). Those are obligations, not securities. READ.
- That the depository ban applies to the CCP's own account there is my inference; I read no rule that exempts a CCP and none that addresses CCPs by name.
- So a shard's CCP sub-account may be negative only as an obligation or contra record, never as a securities holding.

### Cash liquidity (READ)
- PFMI Principle 7 key consideration 4: a CCP should hold liquid resources to settle securities-related payments on time, including on default of the participant with the largest payment obligation.

### Cover from somewhere else
- NSCC Stock Borrow Program: members lent positions to CNS to complete long allocations. Discontinued; SEC order dated January 31, 2014 (effective date left to a later notice).
  https://www.sec.gov/files/rules/sro/nscc/2014/34-71455.pdf (READ)
- Some other systems have central securities borrowing facilities; ASX's was discontinued when the lender withdrew (RBA, SUMMARY: https://www.rba.gov.au/payments-and-infrastructure/financial-market-infrastructure/clearing-and-settlement-facilities/consultations/review-practices/fails-regime.html).
- Cash on member default: NSCC completes end-of-day settlement with other members using liquidity resources, including a committed bank line of credit.
  https://www.sec.gov/files/rules/sro/nscc-an/2015/34-75730.pdf (SUMMARY)

### Money settlement
- NSCC money settlement is once a day, net across DTC and NSCC, through settling banks via the Fed's National Settlement Service (SUMMARY: https://www.dtcc.com/understanding-settlement/index.html).
- NSS posts credits only after all debits on the file have posted (SUMMARY: https://www.frbservices.org/financial-services/national-settlement-service and an archived FFIEC handbook page).

### Other clearing corporations (SUMMARY)
- NSE Clearing (India): pay-in, then shortage determination, then pay-out; shortages go to auction or close-out. https://www.nseindia.com/static/products-services/equity-market-shortages-handling
- HKSCC: collects shares from net short participants and allocates to net long participants. https://www.hkex.com.hk/Services/Clearing/Securities/Overview/Clearing-Services

### Precise statement
Deliveries out must be covered by deliveries in, either earlier, or in the same atomic batch that contains both sides (DTC's look-ahead testing of an offsetting delivery and CNS short cover together; SUMMARY from a set containing https://www.sec.gov/files/rules/sro/dtc/2022/34-94692.pdf and https://www.dtcc.com/-/media/Files/Downloads/legal/service-guides/Settlement.pdf, which one not confirmed). Independent per-shard settlement gives neither.

Nuance: in CNS a long member can receive securities before *it* pays (deliveries are free, money settles separately). That is the CCP extending credit to the buyer, not delivering before the seller delivered (inference from the rule text above).

## Q4. Published designs partitioning by participant or instrument

**I found no published CCP, CSD or securities settlement design that partitions clearing or settlement processing by member or by instrument.** The search was limited (see access limit).

Nearest things:
- FastPay, https://arxiv.org/pdf/2003.11506 (READ, section 4.2 and limitations). Authorities sharded by account; the sender's shard debits, the recipient's shard gets an asynchronous cross-shard update that cannot fail. Pre-funded gross payments only. The paper says it does not support delivery-versus-payment, which needs atomic operations across accounts of different users.
- exchange-core, https://github.com/exchange-core/exchange-core (READ: README and RiskEngine.java / MatchingEngineRouter.java). Risk/accounting shards by user ID hash, matching shards by symbol. An exchange's internal ledger with checks before the trade; no CCP delivery or fails.
- TigerBeetle, https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/concepts/performance.md (READ). Deliberately does not shard: hot accounts make shards bottlenecks.
- CNS nets and allocates per security, a logical per-instrument grouping, not a published processing partition.

## Q5. Default handling and default fund

Yes, it needs a view across all members.
- Sizing: cover-1 or cover-2 means finding the largest stressed exposure(s) over all participants including affiliates (PFMI Principle 4, SUMMARY: https://bis.org/pfmi/help/principleid.htm). EMIR variant: at least the larger of the largest exposure and the sum of the second and third (Armenti and Crépey, https://arxiv.org/pdf/1506.08595, READ excerpt).
- Allocation: defaulter's margin and fund contribution, then CCP equity and the mutualised fund; losses allocated pro rata to surviving members (Arnsdorf, https://arxiv.org/pdf/1205.1533, READ section 2). Order of layers varies by CCP.
- This is an aggregation step (sum, max, rank), not a per-trade cross-shard transaction. Affiliates may sit in different shards, so aggregate by member group.

## Changes the design needs

(My proposals, derived from the findings; not taken from a published design.)
1. Restate the claim: "netting and pay-in are local to a shard; pay-out is not."
2. Cycle: cut-off record -> each shard nets -> pay-in (net securities and net cash from members to CCP sub-account) -> each shard appends its pay-in results to the ordered log -> once all shards have reported, a deterministic allocation -> transfers between CCP sub-accounts only -> pay-out. Traffic grows with shards x instruments, not with trades. One slow or down shard delays every pay-out; define a deadline rule. Choose the shortfall rule: Model 3 (nothing becomes final unless every net debtor can cover, else unwind) or CNS-like (partial allocation and carry forward). Either needs results from all shards.
3. Invariants: CCP securities sub-accounts never negative; per instrument, paid out <= paid in (plus any modelled borrowing); everything conserved across shards.
4. Fails: partial allocation with a stated priority rule, carry forward, mark to market; say how the buyer's cash is tied to what was actually delivered.
5. Member cannot pay: sellers are still paid from a modelled liquidity resource; the CCP keeps the securities meant for that member.
6. Default fund: explicit global aggregation step.
7. To keep "no coordination": require pre-funding at trade acceptance so pay-in cannot fail, and describe it as an exchange internal ledger with contra accounts, not as CCP settlement.

## Caveat on search summaries

One summary said NSCC had proposed to decommission CNS. A later, more targeted search showed the 2025 filing retires two CNS features (Level 2 exemptions and fully-paid-for accounts), not CNS. Treat other SUMMARY items with the same caution.
