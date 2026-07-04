# Virtual Waiting Room — DynamoDB Design Document

---

## 1. Table Design & Key Schema

### The Problem We're Solving

When 10 million fans try to enter a virtual waiting room at the exact same moment, you need to write all of them into a database simultaneously and then serve them back in fair arrival order. The naive approach — one table with a single partition key like `event_id` — would route every single write to the same server. DynamoDB limits a single partition to 1,000 write operations per second. At our scale, that limit is exceeded 1,000 times over. The result would be massive throttling: most fans would fail to enter the queue at all.

The solution is to spread the writes across many smaller buckets, called shards, so no single server is overwhelmed.

### WaitingRoomQueue Table

This table holds every fan currently waiting in the queue. It is designed to be fast to write and easy to delete from, not to be queried by individual fans (that's what FanStatus is for).

**Partition key**: `shardKey` — a string in the format `SHARD#<number>`, for example `SHARD#0042`.

**Sort key**: `queuePosition` — a string in the format `<ISO8601-timestamp>#<deterministicNonce>#<fanId>`, for example `2026-07-04T12:00:02.341Z#3a9f2c1d#fan_001`.

**Other attributes**: `fanId` (so the dequeue process knows who to admit), and `ttl` (a Unix timestamp that tells DynamoDB to automatically delete the item after one hour, cleaning up fans who abandoned the queue).

**Why this design avoids a hot partition:**

We use 1,500 shards. A fan's shard is determined by `hash(fanId) % 1500`. This is a deterministic calculation — the same fan always maps to the same shard — which matters for deduplication (explained in Section 2).

Here is the math:

- 10 million fans arrive within a 10-second window
- That is 10,000,000 ÷ 10 = **1,000,000 writes per second** at peak
- DynamoDB allows a maximum of **1,000 WCU per partition per second**
- Minimum shards needed: 1,000,000 ÷ 1,000 = **1,000 shards**
- We use 1,500 shards, adding 50% headroom for uneven hash distribution
- Result: 1,000,000 ÷ 1,500 ≈ **667 WCU per shard** — safely under the 1,000 limit

The sort key starts with a timestamp, which means that within each shard, items are stored in chronological order. This is what allows the dequeue process to efficiently fetch the oldest fans first.

### FanStatus Table

This table holds the permanent record for each fan. It is the source of truth for a fan's current state in the admission process.

**Partition key**: `fanId` — a unique identifier for each fan.

**No sort key** — there is only one record per fan.

**Attributes**: `status` (WAITING, PENDING_ADMISSION, ADMITTED, or EXPIRED), `enqueuedAt`, `admittedAt`, `batchId` (which promotion batch admitted this fan), `positionEstimate`, `estimatedWaitSeconds`, and `ttl`.

Because every fan has a unique `fanId`, reads and writes to FanStatus are naturally distributed across many partitions. There is no hot partition risk here.

### Why Two Tables?

WaitingRoomQueue entries are deleted aggressively — as soon as a fan is admitted, their queue entry is removed. FanStatus records are kept for the lifetime of the event. Putting them in the same table would couple their lifecycles together, complicate the data model, and make the high-volume queue writes interfere with the fan status reads. Keeping them separate gives each table a single, clear job.

---

## 2. Fair Queue Position Assignment

### The Sort Key as a Queue Ticket

When a fan arrives, they get a queue ticket. That ticket is the sort key: `<timestamp>#<nonce>#<fanId>`. The timestamp comes first because DynamoDB stores items in sort key order within each partition, meaning the oldest fans naturally sit at the front of each shard's queue. The dequeue process simply reads from the top of each shard to find who arrived earliest.

### The Timestamp Is Set Server-Side

The timestamp is assigned by the server when it receives the enqueue request, not by the fan's browser or device. This matters because client clocks drift — a fan with a clock running five seconds fast could otherwise jump to the front of the queue. By using the server's clock, the system is resistant to time-based gaming.

### The Deterministic Nonce Solves Two Problems

The nonce is an 8-character hex string placed between the timestamp and the fanId. It serves two purposes.

**First**, it breaks ties. If two fans arrive at exactly the same millisecond, their timestamps are identical. Without a nonce, their sort keys would be ambiguous. The nonce adds enough randomness to make every sort key unique, even in simultaneous arrivals.

**Second, and more importantly**, the nonce is deterministic — it is computed as the first 8 characters of `HMAC-SHA256(sessionToken, fanId)`, not generated randomly. Here is why that matters:

In a real event, network problems are common. A fan's browser might send the enqueue request, the server processes it successfully, but the response gets lost. The browser retries. If the nonce were random, the retry would generate a different nonce, producing a different sort key. The fan would end up with two entries in the queue — two spots — even though they should only have one. On retry, they would unfairly take a slot away from another fan.

With a deterministic nonce derived from the fan's session token, the retry produces an identical sort key. When the second `PutItem` arrives with the same partition key and sort key, the `ConditionExpression: attribute_not_exists(shardKey)` check fails, DynamoDB rejects the duplicate silently, and the fan keeps only their original position. One fan, one spot, always.

---

## 3. Batch Promotion Strategy

### Why Batch Promotion Instead of Continuous Admission?

Fans are not admitted one at a time as they reach the front of the queue. Instead, a coordinator process runs every 5 seconds and admits a batch of N fans at once, where N equals the number of purchasing sessions currently available downstream. This prevents the ticket-purchasing system from being flooded. If N is capped at 1,000 per cycle, the downstream system receives at most 1,000 new users every 5 seconds — a controlled, predictable ramp.

### The Dequeue Fan-Out

Because the queue is spread across 1,500 shards, there is no single "front of the queue." To find the globally oldest N fans, the coordinator Lambda must:

1. Query the top K items from each of the 1,500 shards simultaneously (K = ⌈N/1500⌉ + 10, adding a buffer to handle uneven shard sizes)
2. Collect all results — roughly 16,500 items at N=1,000
3. Sort them all by `queuePosition` (the ISO 8601 timestamp prefix sorts chronologically as a plain string)
4. Select the oldest N

This fan-out approach — querying all shards in parallel and merging — is the trade-off that comes with write sharding. The query cost is low (about 300 RCU/second sustained) and manageable for a single Lambda.

### PENDING_ADMISSION: Closing the Race Condition

Without an intermediate state, there is a race condition. Between the moment a fan is selected for admission and the moment they are notified, another system could try to admit them again. The fix is to write the `PENDING_ADMISSION` status to FanStatus atomically, using a `ConditionExpression` that only allows the write if the current status is `WAITING`. This is like placing a reservation hold on a hotel room before charging the card — the room is taken off the market immediately, before the transaction is complete.

### The Ghost Entry Bug and the Always-Delete Fix

During design review, we identified a real crash-safety gap. Here is the scenario:

1. The coordinator Lambda writes `PENDING_ADMISSION` to FanStatus for fan_006. This succeeds.
2. The Lambda crashes before it can delete fan_006's entry from WaitingRoomQueue.
3. Five seconds later, the next dequeue cycle runs. Fan_006's queue entry is still there.
4. The Lambda selects fan_006 again and tries to set `PENDING_ADMISSION` on FanStatus.
5. DynamoDB rejects the write because the status is already `PENDING_ADMISSION`, not `WAITING`.

In the original design, the delete step was skipped if the status update failed. This meant fan_006's ghost entry would be re-selected every single dequeue cycle for up to an hour (until TTL expired), wasting one admission slot per cycle.

The fix is simple: **always delete the queue entry**, regardless of whether the status update succeeded or failed. The `ConditionExpression` on the FanStatus update is still the guard against double-admission — if it fails, the fan is already admitted and cannot be admitted again. The delete is purely a cleanup operation. It is safe whether the fan was just admitted or was admitted in a prior cycle. `DeleteItem` on a key that no longer exists is a silent no-op in DynamoDB.

---

## 4. Fan Status Query Design

### How Fans Check Their Status

When a fan wants to know where they are in the queue, their app calls `GetItem` on the FanStatus table with their `fanId` as the key. This is a direct lookup — no scan, no filter, no secondary index needed. Because every fan has a unique `fanId` and this is the partition key, DynamoDB routes the request to exactly one partition. The response is fast (single-digit milliseconds) and cheap (0.5 RCU with eventually consistent reads).

### Why Eventually Consistent Reads Are Fine Here

DynamoDB offers two read modes: strongly consistent (returns the latest data, costs 1 RCU) and eventually consistent (may return data up to a second old, costs 0.5 RCU). For fan status polling, we use eventually consistent reads. A fan seeing their status as `WAITING` for one or two seconds after being admitted to `PENDING_ADMISSION` is harmless — they will see the update on the next poll. Using eventually consistent reads halves the read cost and increases the throughput capacity available per partition.

### Position Estimate and Wait Time

At enqueue time, the enqueueing service performs one additional query: it counts how many items in the fan's shard have a `queuePosition` earlier than the fan's own. This gives the fan's rank within their shard. We then multiply that shard rank by 1,500 (the number of shards) to get an approximate global position:

```
positionEstimate = shardRank × 1500
estimatedWaitSeconds = floor(positionEstimate / 1000) × 5
```

This is not perfectly accurate — it assumes uniform distribution across shards — but it is accurate enough for a waiting room UI. Showing a fan "you're approximately 48,000th in line, estimated wait 4 minutes" is far better than showing nothing. The estimate is computed once at enqueue time (one COUNT query, ~1 RCU), not recalculated on every poll.

### The globalAdmittedCount Hot Read Problem

To show a fan their *current* estimated wait (not just their position at enqueue time), the API subtracts the total number of fans already admitted from the fan's stored `positionEstimate`:

```
currentPosition = max(0, positionEstimate - globalAdmittedCount)
```

The coordinator Lambda increments `globalAdmittedCount` after each dequeue cycle. The problem is that with 10 million fans polling every 2 seconds, this counter receives roughly 5,000,000 reads per second — all hitting the same item. A single DynamoDB partition handles at most 3,000 reads/second. This is a severe hot partition.

The mitigation is caching. The recommended approach is **Redis (ElastiCache)**:

- The coordinator Lambda writes the new `globalAdmittedCount` to Redis after each dequeue cycle (once every 5 seconds)
- The fan status API reads `globalAdmittedCount` from Redis, not DynamoDB
- Redis handles millions of reads per second on a single key with sub-millisecond latency
- The counter is never stale by more than one batch cycle (5 seconds), which is acceptable

An alternative is **DynamoDB DAX** (DynamoDB Accelerator), which caches DynamoDB reads transparently and handles hot keys well. DAX is simpler to operate if you are already committed to the DynamoDB ecosystem. Either approach solves the problem.

---

## 5. Scale, Limits & Cost Analysis

### Item Size Estimate

A `WaitingRoomQueue` item contains: `shardKey` (~12 bytes), `queuePosition` (~55 bytes), `fanId` (~12 bytes), `ttl` (8 bytes). Total: approximately **200 bytes per item**. Well within DynamoDB's 400KB item size limit.

A `FanStatus` item contains all of the above plus `status`, `enqueuedAt`, `admittedAt`, `batchId`, `positionEstimate`, `estimatedWaitSeconds`. Total: approximately **400 bytes per item**.

### Write Throughput at Peak

| Operation | Rate | WCU each | Total WCU/sec |
|---|---|---|---|
| Enqueue fans (burst) | 1,000,000/sec | 1 | 1,000,000 |
| Per shard (1,500 shards) | ~667/sec | 1 | 667 per shard ✅ |
| Dequeue deletes | ~200/sec | 1 | 200 |
| PENDING_ADMISSION updates | ~200/sec | 1 | 200 |

### Read Throughput (Sustained)

| Operation | Rate | RCU each | Total RCU/sec |
|---|---|---|---|
| Fan status polls | 50,000/sec | 0.5 | 25,000 |
| Dequeue fan-out queries | 300/sec | 0.5 | 150 |
| Shard rank COUNT (at enqueue) | 1,000,000 (burst) | 1 | burst only |

### Storage

At 10M fans × 200 bytes = ~2.8 GB for `WaitingRoomQueue` (peak, shrinks as fans are admitted). At 10M fans × 400 bytes = ~3.7 GB for `FanStatus`.

### Capacity Mode

Both tables use **on-demand (PAY_PER_REQUEST)** mode. The enqueue burst is extreme but short-lived. Provisioned capacity would require setting a limit high enough to handle 1M WCU/sec, which would be enormously expensive to maintain at idle. On-demand mode scales instantly and you only pay for what you use.

### Estimated Monthly Cost

The dominant cost is the enqueue burst. At 1M WCU/sec sustained (assuming the burst lasts the full event window), the monthly DynamoDB write cost is approximately $1.65M. In practice the burst lasts only a few seconds, so the real cost is a fraction of that figure. Fan status polling (50,000 RCU/sec) adds approximately $8,600/month. Storage adds under $5/month.

---

## 6. Trade-offs & What We'd Change

**Sharded writes vs. a single atomic counter**

We chose 1,500-shard write distribution over maintaining a single monotonically incrementing queue counter because a global counter becomes a hot partition at 1M writes/sec — it would serialize every enqueue request through one item. The trade-off is that reads (dequeue) become more complex: instead of reading a single ordered list, we must fan out to all 1,500 shards and merge results. We accepted this cost because the dequeue fan-out happens only once every 5 seconds and is cheap (about 300 RCU/sec), while the write problem happens continuously during the burst.

**Single-coordinator Lambda vs. distributed dequeue**

We chose a single Lambda for the dequeue fan-out because at our batch size (up to 1,000 fans per cycle), one Lambda can comfortably handle 1,500 parallel queries, merge 16,500 items, and process 1,000 status updates within the 5-second window. A distributed dequeue — where multiple workers each own a subset of shards — would add complexity: leader election, partial-batch coordination, and the risk of the same fan being selected by two workers simultaneously. We would revisit this decision if the batch size grew 10–50x, at which point a single Lambda would hit memory or timeout limits.

**Static position estimate vs. exact global position**

We chose a shard-rank approximation (shardRank × 1500) over computing the exact global position for each fan because exact position requires querying all 1,500 shards per fan — 1,500 × 10M = 15 billion queries just to initialize positions. The approximation costs one COUNT query per fan and is accurate within ±20% for uniform arrival distributions. For a waiting room UI, that accuracy is more than sufficient. If we needed exact position, we would maintain a global sequence number using a conditional increment pattern with DynamoDB transactions, but at 1M writes/sec the contention would be prohibitive.

**PENDING_ADMISSION state vs. transactional writes**

We chose an explicit intermediate state with a conditional UpdateItem over using DynamoDB TransactWriteItems (which would atomically update both tables in one operation) because transactions cost 2× WCU per item and add latency. The PENDING_ADMISSION ordering — write status first, then delete queue entry — provides the same correctness guarantee without transaction overhead. The always-delete fix we added closes the one gap in the original design (ghost entries after Lambda crashes). If we had stricter atomicity requirements across more than two operations, we would revisit transactions.
