# How Tokens Are Earned and Exchanged

A plain-language guide for OpenMyToken members. No engineering background needed.

## The one-minute version

OpenMyToken is an open network for sharing AI compute. Here is the whole deal in four steps:

1. **Contribute a machine.** Connect a node and keep it ready to serve. Every job your machine completes for another member earns you credits.
2. **Earn Credits.** **Earned Credits** is the one number that matters. They are permanent — they never expire. Using the network spends them, like a currency.
3. **Guaranteed priority when the network is busy.** If you have Earned Credits, you are never made to wait behind members who have none. A credit holder's request can even bump a general job that just started, so the credit holder goes ahead.
4. **Bonus access to idle capacity.** When nobody with credits is waiting, spare capacity is **Open Network Capacity**: anyone can use it, shared by how much each member contributes.

**Your own machines are always yours.** A node you connect is yours to use freely — no credits, no limits, no gate.

## The one number: Earned Credits

**Earned Credits** is a single number shown on your dashboard:

```text
Earned Credits = exchange balance + contribution credits
```

- **Exchange balance** — the work your machines supplied to the network, minus the work the network supplied to you.
- **Contribution credits** — credits from your contribution ledger (including any one-time onboarding trial grant).
- You do not need to think about the two parts. They are added together for you; the breakdown is available for audit. **Earned Credits never expire**, and using the network **spends** them.

A negative number is **not a debt**: nothing is ever collected, and it does not stop you using Open Network Capacity. It just means you have taken more than you gave so far.

**Serving yourself earns nothing:** if your own machine serves your own request, no credits move.

## When the network is busy: guaranteed priority

If you have **Earned Credits above zero**, you have **guaranteed priority**:

- **You are never queued behind a member without credits.** Under contention, credit holders are let in first.
- **A credit holder can bump one running general job.** If every slot is busy with general (non-credit) work and you arrive with credits, the network bumps the **most recently started** general job to make room for you. The bumped caller gets a retryable error (`503 preempted`) and can simply try again — no work is silently lost.
- **Among credit holders, access is proportional to balance.** If you hold 3× the credits of another waiting credit holder, you get roughly 3× the access; equal balances get equal shares (50/50). Credit holders never bump each other — they just take turns fairly.
- **Preemption has limits.** It never targets a credit holder, never targets a machine owner's own work, never bumps the same job twice, and is limited to one bump per machine per 30 seconds.

Guaranteed priority is **a place in line, not a fixed quota**. You still compete fairly with other credit holders, and you are still bounded by the per-request time limit (300 seconds).

**Your credits buy access to the whole network** (under these priority rules), not just your own machines. And they are spent as you use them — priority lasts as long as your balance does.

## When you have no credits: Open Network Capacity

**Open Network Capacity** is capacity that is idle right now. Anyone in good standing can use it. When more than one member wants it, it is shared by contribution:

- **Your share follows your availability score** — how reliably your machines have been ready to serve lately, over a rolling 7-day window. A member offering twice the contribution potential gets roughly twice the capacity of a member offering one. Equal contribution potential → equal share.
- **New members are not penalized for the time before they joined.** The score is normalized over the time since you joined (capped at 7 days): 30 minutes continuously online at a given speed counts the same as a 7-day veteran at that speed. The first minute ramps up from there.
- **Shares are not hard caps.** If another active requester cannot use all of theirs, you can use the rest. If you are the only one requesting, you get all the idle capacity — even with a negative balance.
- **Members who are not requesting hold nothing.** They reserve nothing.
- **Extra connections do not raise your share.** All of a member's nodes and requests count together.
- **Earlier use never penalizes you.** Shares are recomputed fresh at each request boundary, so using idle capacity today does not lower your share tomorrow.

## How credits are priced: the speed bar

Credits are priced against the network's current average speed — the **speed bar** (the trailing 30-day network average).

- A machine running **at the bar** earns **1 credit per completion token** (a completion token is one token of the answer your machine generates).
- **Twice the bar** earns **2×**. **Three times the bar** is the cap.
- Very slow machines (under 10 tokens per second) still earn, valued at a 10 tok/s floor.

### Different models are treated fairly

Machines serving a bigger model generate tokens more slowly, through no fault of the operator. So credit is **normalized per model**: serving a model that is slower than the XS baseline earns **more credits per token**, so that two operators at par for their own model earn the same.

```text
model ratio = average XS baseline speed ÷ average speed for your model
```

- The ratio is clamped between 0.25 and 4×, and needs at least 5 samples in the trailing 30-day window before it applies.
- Until a second model is actually serving jobs, the ratio is 1.0 (no change).
- Worked example: if the XS baseline averages 100 tok/s and the XL model averages 80 tok/s, XL jobs are credited at 100 ÷ 80 = 1.25× — an XL machine running at par for XL earns exactly what an XS machine at par for XS earns.

### Worked example

Suppose your node serves 1,000 completion tokens to another member at bar speed:

- At bar speed: **+1,000 credits**.
- At 2× bar speed: **+2,000**.
- At 3× bar or faster: still **+3,000** (the cap).

The other member's Earned Credits move the same amount negative. Every exchange is zero-sum: what one side earns, the other side spends.

## Your first day (the cold-start case)

### If you connect a node

You are in immediately:

- **You can use Open Network Capacity right away.** There is no waiting period.
- **Your availability score starts accruing as soon as the node is verified.** The first verified moment counts — no 7-day history requirement, no minimum.
- **Your machine starts earning Earned Credits** at the speed-bar rate above the moment it completes its first job for another member. Once your balance is above zero, you also get guaranteed priority.

### If you have no node and no credits

The access gate rejects requests for network capacity with:

```text
403 no_contribution_access
"Contribution required: connect a verified node or earn credits to use network capacity."
```

You stay rejected until one of these is true:

1. **You connect a verified node** (online within the disconnect grace period), or
2. **Your Earned Credits are above zero** — earned by supplying work, which in practice means from a connected node, or from a **one-time onboarding trial grant** (a fixed grant from the network trial pool, available once per account name).

Remember: your own machines are never gated. The gate only governs drawing on *other people's* capacity.

## Growing your balance

To grow your Earned Credits you must **supply work**: your machine has to generate tokens for other members. The rate is set by the speed bar, with per-model normalization as above:

- At bar speed, every token you supply is worth 1 credit.
- At 2× bar, 2 credits. At 3× bar or faster, still 3.
- Serving a slower model earns more per token (ratio above), so at par for your model you keep pace with faster models.

**Worked example:** a node sustaining 20 tokens per second supplies 72,000 tokens per hour. At bar speed that is **72,000 credits per hour** — and consuming is priced the same way, so it covers a lot of your own requests too.

Two things to know:

- **Earned Credits are permanent.** Both sides of every exchange — the + and the − — stay in your ledger forever; nothing expires. There is no deadline to spend what you earn.
- **Consumption counts against you.** Supply 10,000 and consume 4,000 overall, and your balance is +6,000.

Your **availability** is what keeps rolling: as long as your node stays verified and ready, your score keeps accruing, but it only looks back 7 days, so a long pause lowers your share of Open Network Capacity. Your Earned Credits are permanent; your availability reflects what you are offering right now.

## Where to see your own numbers

Your dashboard's **My stats** card shows a **single Earned Credits number** (hover or tap for the exchange/contribution breakdown), your live availability score, online status, and **uptime**: your total eligible time inside the rolling 7-day window, the possible time (time since you joined, capped at 7 days — time before you joined is never counted against you), and the resulting uptime percentage. The **Open Network Capacity** panel shows the share of the network's throughput that is free right now and how many nodes have a free slot, alongside your fair-share estimate (your availability share of the currently idle capacity). Admins also get a network-wide capacity panel (with live idle percentages) and a contribution table with one **Earned Credits** column per member (plus uptime %).

## FAQ / edge cases

**My balance is negative. Am I in debt?**
No. Negative just means you have consumed more than you supplied so far. Nothing is collected, Open Network Capacity is not blocked, and your availability share is untouched.

**My node dropped offline for a minute. Did I lose my standing?**
You still count as online for 5 minutes after your node's last active moment. Reconnect and counting resumes.

**I paused my machine because I wanted to use it myself.**
Paused time earns nothing — capacity reserved for private use does not count. Bring it back online and earning resumes.

**Can I take my machine back while it is serving someone?**
The owner can reclaim their own node, but only when no other slot in the network can back the running job. The rest of the network is always tried first. Owner recall uses the same retryable `503 preempted` shape as a credit bump — the caller can retry.

**How are newcomers treated when everyone is busy?**
If you have Earned Credits, you have priority from your first job onward. If not, new requesters get equal weight with everyone else when nobody has scores yet, and can use any share that active requesters are not using. Worst-case wait is bounded by the 300-second per-request limit — unless a credit holder bumps a general job first, in which case the bumped caller retries.

**Someone with credits bumped my request. What happened?**
You received a retryable `503 preempted`. A credit holder arrived when every slot was busy; the most recently started general job was bumped to make room. Retry and you will be served. Your job will not be bumped a second time.

**Is anyone automatically blocked for gaming the system?**
Nothing is auto-blocked. An abuse monitor only *flags* patterns — reciprocal traffic rings between accounts, disposable accounts, replayed completion records — for human review.

**Can I farm credits by having accounts exchange work with each other?**
Self-service (your machine serving your own requests) earns nothing, and reciprocal patterns get flagged. Either way, credits are spent when used and priority is shared proportionally among credit holders — a large balance does not let you push other credit holders aside.

**Are these numbers fixed?**
The defaults are: a 7-day rolling availability window, permanent Earned Credits, a 5-minute disconnect grace, a 30-second per-machine bump cooldown, and a 300-second per-request limit. Admins can tune the availability window and the grace period; this page describes the defaults.

## Defaults at a glance

| Setting | Default |
|---|---|
| Earned Credits | One number = exchange balance + contribution credits; permanent (never expire) |
| Credit-holder priority | Guaranteed: never queued behind members without credits; can bump one in-flight general job |
| Bump cooldown | 30 seconds per machine |
| Availability window | 7 days (rolling), normalized for time joined (capped at 7 days) |
| Open Network Capacity sharing | Proportional to contribution (availability score); unused shares redistributed |
| Credit valuation floor | 10 tokens/second |
| Credit valuation cap | 3× the network bar speed |
| Model normalization | Ratio = XS baseline speed ÷ model speed, clamped [0.25, 4], 5+ samples in 30 days |
| Speed bar window | 30 days |
| Per-request time limit | 300 seconds |

## Related docs

- [How to add a worker](/docs/HOW-TO-ADD-A-WORKER.md)
- [How to set up a server](/docs/HOW-TO-SETUP-A-SERVER.md)
- [Set up a Strata node](/docs/STRATA-NODE-SETUP-GUIDE.md)
- [Agent onboarding guide](/docs/AGENT-ONBOARDING.md)
