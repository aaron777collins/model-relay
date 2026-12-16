# Global P2P architecture — options and recommendation

> **Draft v1, 2026-12-16 — proposal for discussion, not a fait accompli.**
> Written by the opencode agent from Aaron's ask in the Slack thread
> (design the best way to run the model relay peer-to-peer at global scale:
> token economics, banking, data flow, NAT, incentives, and who holds the
> ledger). Builds on Doug's Rust rewrite and token-contribution ledger
> (v0.7.0, `src/ledger.rs`).

## 1. Where we are today (Phase 0)

- **`relayd`** — one hub process per server. Public entry point; owns
  everything: owners (`owners.json`), API keys, usage stats, and the token
  ledger. All state is local JSON.
- **`relay-worker`** — dials **outbound** over WSS to a hub. Machines sit
  behind NAT/CGNAT with no port forwarding. This already solves the
  "most people's machines aren't exposed to the web" problem.
- **Scheduling** — owner-first with preemption, fast/slow pools,
  prefix-match prompt-cache routing, vision-aware routing, speed
  measurement (`src/scheduling.rs`).
- **Ledger (Doug, v0.7.0)** — per-owner credits, speed-weighted against a
  rolling 30-day network "bar" (1 credit per completion token at the bar,
  2x at 2x speed, capped 3x, floor 10 tok/s); 15% reserve lock; surplus
  access tier (freshness + dual-bound allowance + utilization gate + daily
  cap); one-time onboarding trial; solvency invariants
  (`surplus_drawn <= surplus_generated`).
- **Data plane** — prompts/SSE flow client → hub → worker over the hub's
  WSS. Nothing is stored; one bounded prefix-match record per worker.

**What breaks at global scale:** one hub is a bandwidth/latency/trust
single point; the ledger is per-hub, so an owner who contributes to two
communities has two fragmented balances and no portable "bank account";
issuance is only as honest as the one hub that signs it; and there is no
way for hubs to share capacity with each other.

## 2. The key insight (why "P2P" here is mostly economic)

Packet-level peer-to-peer (workers talking to workers, DHTs, hole
punching) is the hard 10% of this problem and solves almost none of it:
LLM inference is dominated by compute time, not transport; every worker
already has a persistent **outbound** connection; and the scarce resources
are *trustworthy capacity* and *honest accounting*, not IP reachability.

So the elegant framing: **the network is P2P where it matters — many
independent owners, each with their own entry hub, sharing one capacity
pool and one portable currency.** Global scale comes from (a) many hubs,
(b) federated routing between them, (c) one global ledger. NAT stops being
a design problem on day one, because nobody ever needs an inbound port.

Separate the planes explicitly:

- **Control plane** (small, must be trustworthy): scheduling decisions,
  capability advertisements, ledger settlements. Federates hub-to-hub —
  both sides are public servers, so no NAT issues at all.
- **Data plane** (large, only needs to work): prompts + SSE streams.
  v1 relays everything through hubs; direct worker paths are a later,
  optional optimization (Phase 3), never a requirement.

## 3. Options considered

### Option A — One global hub (status quo, bigger box)

Run a single `relayd` for the whole world; everyone's workers and clients
connect to it.

| Pros | Cons |
| --- | --- |
| Zero new code; ledger already exists | Single point of failure, bandwidth and latency wall |
| Simplest accounting (one store) | One operator sees/all prompts of everyone — trust magnet |
| | Political single point: one person can deplatform |
| | Doesn't actually scale; just delays the problem |

**Verdict: rejected.** It's Phase 0 and it's fine for a community, but it
is not a global design.

### Option B — Hub federation + one clearinghouse (RECOMMENDED)

Many independent hubs ("banks"), one global clearinghouse ("central
bank"), one portable credit ("currency"). Owners keep their existing
outbound-worker model; hubs keep everything they have today and add two
things: hub-to-hub federation and ledger settlement.

See §4 for the full design.

| Pros | Cons |
| --- | --- |
| Incremental: every piece builds on v0.7.0 code | Clearinghouse is a bootstrap-trust point (mitigated by auditability + notary path) |
| NAT solved forever: workers only dial out; cross-hub traffic is hub-to-hub (both public) | v1 data plane adds one hop for federated requests (acceptable: inference is compute-bound) |
| Portable balances solve ledger fragmentation | |
| Hub operators get a role (bank/exchange) + a business (take rate) — incentives aligned | |
| Auditable, not trusting: any hub can replay and verify the global log | |

### Option C — Full packet-level P2P (DHT + QUIC hole punching + consensus ledger)

Workers register in a distributed index; clients discover and connect to
workers directly; hole punching with hub relays as fallback; ledger
replicated by consensus among nodes.

| Pros | Cons |
| --- | --- |
| No central data path at all | Hole punching fails for a meaningful fraction of CGNAT/corporate networks; you end up building TURN anyway — i.e., the hubs |
| Nice for large transfers (model shards, datasets) | Exposes worker IPs (privacy/DoS surface) |
| | Consensus ledger is orders of magnitude more complex for zero user-visible gain at this scale |
| | Sybil resistance at the worker layer is unsolved and hard |

**Verdict: rejected as the default.** The relay fallback *is* Option B's
data plane; the only honest gain is latency on a few flows. Keep as a
Phase 3 spice (direct worker↔client path when both ends allow it), not
the foundation.

### Option D — On-chain / Lightning token

Put the credit on a blockchain or Lightning network; workers "mine" or
route to earn.

| Pros | Cons |
| --- | --- |
| Battle-tested settlement | Volatility poisons the unit of account (credits must track *compute*, not markets) |
| "Banking" is pre-built | Enormous complexity, tooling, and regulatory surface |
| | Credits would become speculation, attracting the exact wrong users |

**Verdict: rejected for v1.** If cash settlement ever matters, it belongs
in an off-protocol exchange layer run by hub operators with their own KYC
(§6), never inside the protocol. Keeping the credit non-redeemable and
access-scoped is also what keeps us out of money-transmitter territory.

## 4. Recommended design (Option B) in detail

### 4.1 Actors and roles (the banking metaphor is literal)

| Role | Who | Bank metaphor |
| --- | --- | --- |
| **Owner / worker** | anyone with a GPU + `relay-worker` behind NAT | depositor / earner |
| **Hub (`relayd`)** | community-run or company-run entry server | retail bank: onboards owners, custodies local balance shards, routes, settles |
| **Clearinghouse** | one service (bootstrap: founding-hub operators) | central bank: ledger of record, settles hub batches, enforces global invariants |
| **Client** | anyone calling `/v1/chat/completions` | spender |

### 4.2 The currency: OTM credit

- 1 credit ≙ 1 token of completion throughput **at the current network
  speed bar** (issuance formula stays exactly as Doug built it:
  `credits = completion_tokens * clamp(s, floor, 3*bar) / bar`).
- **Issuance is backed by receipts, not trust.** Every completed job
  produces a *job receipt*: `{worker_id, owner_pubkey, model, tokens,
  seconds, speed, hub_id, timestamp}` signed by the hub. No signed
  receipt ⇒ no credit exists. Supply is therefore capped by verified
  compute; the bar re-calibration (30-day rolling) makes the issuance
  *rate* automatically track real network speed. No inflation knob.
- Credits are **portable** (global balance per owner, §4.3) but **not
  tradable for fiat inside the protocol** in v1 — they buy access. That
  is a feature: it keeps the unit of account stable, the user base
  honest, and the legal posture clean.
- Doug's reserve (15% lock), surplus tiers, freshness decay, trial grant,
  and solvency invariants all carry over unchanged — they were designed
  for exactly this kind of closed-loop economy. The reserve is the
  *capital requirement*; the utilization gate is the *liquidity
  coverage ratio*; freshness decay is the *anti-hoarding rule*.

### 4.3 Identity and the ledger of record

**Owner identity becomes a keypair, not a name.** Today an owner is a
name+password inside one hub's `owners.json` — that's the fragmentation
bug at global scale. v1 of federation: owner generates a keypair in the
worker CLI; the public key is their global account ID; hubs verify
signatures. Names become labels. (Migration: hub-local owners can claim a
keypair later; existing balances move to the key.)

**Who holds the ledger?** The clearinghouse *hosts* the authoritative
append-only log, but the design goal is **auditable, not trusted**:

- Log entries are hash-chained settlement batches:
  `{batch_id, hub_id, hub_sig, receipts[], balance_deltas[], prev_hash}`.
- Every hub keeps a local durable copy of everything it settled plus
  every receipt it signed (it already records stats — this is a small
  extension of `record_stats`/`LedgerStore`).
- Any observer — another hub, an owner, an auditor — can replay the log
  and verify: issuance matches signed receipts, deltas match receipts,
  `surplus_drawn <= surplus_generated` globally, no owner double-spends.
- A dishonest hub that mints unbacked credits is *detectable* by anyone
  comparing its settlements against receipts its workers would attest to
  (Phase 2 adds worker-side co-signatures on receipts, closing the
  "hub signs fake receipts for itself" hole).
- If the clearinghouse itself misbehaves, hubs can fork with their own
  verified copy — the log's verifiability is the fork mechanism. v2
  replaces the single clearinghouse with a **notary set** (m-of-n
  co-signing batches) or a public append-only log (git repo / CT-style
  transparency log would genuinely work). The interface stays tiny:
  `submit(batch) -> signed_inclusion`, `verify(chain)`.

**Settlement mechanics (boring on purpose):**

- Hubs settle to the clearinghouse every N minutes or M jobs, whichever
  first (start: 5 min / 100 jobs).
- Between settlements a hub extends credit up to
  `owner_settled_balance + hub_buffer` — the buffer is the existing
  reserve idea applied at hub level, so a hub outage can never strand
  earned credits (they're in the hub's durable log and the owner's
  receipts; any hub can re-derive the balance).
- Global spend check happens at the clearinghouse; hubs cache balances
  and reject obvious overdrafts locally. Double-spend across hubs is
  impossible by construction: there is exactly one balance per owner key.

### 4.4 Routing and data flow

**Capability directory.** Each hub advertises a signed capability record
`{hub_url, models, context floors, speed class, slots free, vision}`.
Hubs gossip these to each other (and/or publish to the clearinghouse,
which answers directory queries). Client's hub answers `GET /v1/models`
from local + federated records, marked `(local)` / `(via hub-x)`.

**Request lifecycle (v1):**

```
client ──HTTPS──▶ hub A (entry point, anywhere)
                   │ 1. schedule: local pool first (owner-first rules)
                   │ 2. no local match → federated lookup → hub B has capacity
                   │ 3. hub A ──WSS (hub-to-hub, both public)──▶ hub B
                   │ 4. hub B dispatches over the worker's existing outbound WSS
                   ▼
                worker (behind NAT, dials out only)
                   │ 5. tokens stream back: worker → hub B → hub A → client
                   │ 6. hub B writes signed receipt → settles to clearinghouse
                   ▼
                owner credit balance (global, portable)
```

- The worker **never** needs an inbound port; NAT is solved by the
  existing outbound dial. Cross-hub hops use hub-to-hub WSS — servers
  are public, so no traversal problem exists in the control or data path.
- Owner-first priority applies *federally*: an owner's request prefers
  their own workers anywhere in the federation, then their credit
  balance, then surplus.
- Latency: one extra hub hop (~10–50 ms) on federated requests only.
  Inference is compute-bound; this is noise next to prefill/decode.
- Privacy posture unchanged: hubs see prompts in transit, store nothing;
  federated hops are TLS; a hub never learns more than the serving hub
  already did. (Phase 3 could add e2e-encrypted payloads through
  intermediate hubs if the community wants stronger guarantees — the
  protocol leaves room: the job envelope is opaque bytes to a relay.)

**Phase 3 (optional, later): direct data paths.** When both the client
and worker can sustain inbound or hole-punch (QUIC), move the token
stream direct with the hub path as guaranteed fallback (the fallback is
literally Option B's relay). Only worth it for very large or very
latency-sensitive flows. Design it *only if a real need appears*.

### 4.5 Incentives — why would people run this?

**Why attach a worker (the scarce resource):**

1. **Earn while idle.** A GPU that sits idle earns credits; credits buy
   access on *any* hub (portability = bankable, not a loyalty-program
   point). The earn rate is transparent and auditable.
2. **Owner-first, always.** Your machine serves *you* first; the network
   only borrows it when you're not using it, and borrows are
   preemptible with transparent re-issue (already built).
3. **Surplus access tier.** Contribute → guaranteed access to genuinely
   idle global capacity when you need more (Doug's three-tier gate).
   Freshness + dual-bound means "use it or lose it" — contribution is
   the membership.
4. **One-time trial** to evaluate before committing hardware.
5. **Frictionless.** One binary, outbound-only, no port forwarding, no
   exposed IP, works with Ollama/LM Studio/vLLM/llama-swap you already
   run. The privacy story is good: your prompts stay yours; the relay
   stores nothing.
6. **Honesty about the endgame (v1):** credits buy *access*, not cash.
   People who want to speculate should stay away; people who want
   compute will love it. (If a cash exchange layer ever appears, it's
   off-protocol, run by hub operators, with their KYC and their risk.)

**Why run an entry hub (the infrastructure):**

1. **Take rate.** A hub can skim a small fraction of routed spend as the
   "bank's" revenue — a real business case for ops effort, aligned with
   network health (busy hub = healthy network = revenue).
2. **Community status + control** over who joins, local moderation,
   local models/policies.
3. **Their own capacity first:** a hub operator's owners get priority on
   their hub exactly as today.

**Anti-abuse (keep simple, ship anyway):** trial is once per owner key
(not name); Sybil resistance beyond that is Phase 2+ (worker attestation,
contribution-weighted trust, optional stake/invite for surplus tier);
bar gaming is already capped (3x) and floored (10 tok/s); bad-worker
suspension/backoff already exists (Doug v0.6).

### 4.6 Failure modes we accept in v1 (and why they're OK)

- **Clearinghouse down:** hubs keep serving from cached balances and
  durable logs; settlement pauses; new issuance accrues locally and
  settles on recovery. Degraded ≠ broken.
- **Hub down:** its workers idle (clients route to other hubs); its
  owners' balances are recoverable from receipts + other hubs' copies.
- **Dishonest hub:** detectable by audit; social/economic consequences
  (removal from directory, owner exodus). Cryptographic enforcement
  (worker co-signature) is Phase 2 — we do not need it on day one
  because founding hubs are known parties.
- **Credit run:** nobody can convert credits to cash in v1, so there is
  nothing to run *to*; surplus gates + freshness decay prevent
  hoarding-by-withdrawal.

## 5. Phasing

| Phase | What | New code |
| --- | --- | --- |
| **0 (today)** | single hub, per-hub ledger | — |
| **1** | owner keypairs; hub-to-hub WSS federation; capability gossip; federated routing with relayed data plane; job receipts; clearinghouse service (even if run by the same founders); global balances | `src/federation.rs`, `src/receipts.rs`, small `clearinghouse` bin; `LedgerStore` grows a settle/export path |
| **2** | worker-signed receipt co-signature (anti-fraud); notary-set clearinghouse or public audit log; surplus Sybil gating; balance migration tooling | extend receipts + clearinghouse |
| **3 (optional)** | direct data paths (QUIC + hole punch, hub relay fallback); e2e-encrypted payloads; off-protocol exchange/cash-out layer | only if a real need appears |

Each phase is independently useful: Phase 1 alone already makes
"two communities sharing GPUs and one currency" real.

## 6. Banking / legal posture (v1)

- Credits are **closed-loop access credits**: not redeemable for cash,
  not transferable outside the federation, not advertised as
  investment. This is what keeps them out of money-transmission and
  securities territory. Revisit with counsel *before* any cash-out idea.
- Hubs custody balance shards but the owner's keypair + signed receipts
  are the ultimate proof of balance — custody is operational, not
  titular.
- KYC: none in v1 (nothing to launder — credits buy compute for the
  owner's own use). Any future exchange layer takes on KYC/AML at the
  exchange, off-protocol.

## 7. Open questions (for Aaron / Doug)

1. **Trust floor:** are we comfortable bootstrapping with a
   clearinghouse run by the founding hub operators (today: us), relying
   on auditability + fork-ability? Or is Phase 2 (worker co-signatures,
   notary set) needed before the first external hub?
2. **Who runs the clearinghouse** in Phase 1 — dev3 infra, Doug's infra,
   or a third party? (It's a tiny service: one append-only log + settle
   endpoint.)
3. **Cash-out:** do we ever want fiat redemption? If "yes someday", we
   design the credit to be exchangeable later (per-owner KYC'd claim);
   if "no", we can say so publicly and keep the legal posture cleaner.
4. **Owner identity migration:** hub-local names today — do we require
   keypairs for new hubs and allow claim-later for existing owners?
5. **Data plane ambition:** is the relayed data plane (one extra hub hop
   on federated requests) acceptable forever, or do we want Phase 3
   direct paths on the roadmap? (Recommendation: relayed forever unless
   measurements say otherwise.)