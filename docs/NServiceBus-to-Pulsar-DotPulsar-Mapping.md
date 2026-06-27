# NServiceBus / RabbitMQ → Apache Pulsar (DotPulsar) Pattern Mapping

**Audience:** Internal engineering / architects
**Scope:** Migration lift assessment from NServiceBus-on-RabbitMQ to a StreamNative/Pulsar-native model using the official .NET client, [DotPulsar](https://github.com/apache/pulsar-dotpulsar).
**Date:** June 2026

---

## 1. Framing: what you are actually replacing

NServiceBus is not a transport. It is a **messaging framework** that sits on top of a transport (RabbitMQ, in your case) and supplies an opinionated programming model: handlers, sagas, recoverability (retries), the outbox, message routing conventions, serialization, headers, and an operational layer (ServicePulse / ServiceControl). RabbitMQ provides the wire: exchanges, queues, bindings, acks.

Pulsar collapses some of that stack. The broker natively owns concerns that in your world are split between RabbitMQ and the NServiceBus pipeline — durable subscriptions, delayed delivery, dead-letter routing, schema enforcement, and message replay are **broker features**, not library features. DotPulsar, by contrast, is a deliberately thin protocol client. It is much closer to the RabbitMQ.Client than it is to NServiceBus.

The practical consequence for the lift:

- **Transport-level concerns** (pub/sub, competing consumers, ordering, delayed delivery, DLQ, replay, schema) map cleanly and are mostly broker-native. This is the easy 70%.
- **Framework-level concerns** (handler dispatch, sagas, the transactional outbox, automatic recoverability policies, correlation/causation conventions, message-type → destination routing) have **no native equivalent** in DotPulsar. These become **your shared internal library** or are adopted from a higher-level framework (see §16). This is the hard 30% and the bulk of the engineering lift.

A blunt summary up front: you are trading a rich, batteries-included .NET framework for a fast, minimal client against a more capable broker. You gain operational power and lose application-layer conveniences that you will need to rebuild once, centrally.

---

## 2. Quick-reference mapping

| # | NServiceBus / RabbitMQ | Pulsar-native equivalent | Where it lives | Lift |
|---|------------------------|--------------------------|----------------|------|
| 1 | Command / Send (point-to-point) | Topic + single logical subscription | Broker + convention | Low |
| 2 | Publish / Subscribe events | Topic + N independent subscriptions | Broker-native | Low |
| 3 | Competing consumers | `Shared` (or `Key_Shared`) subscription | Broker-native | Low |
| 4 | Request / Reply | Reply topic + correlation property | App pattern | Medium |
| 5 | Immediate (first-level) retries | In-process retry (Polly) before ack | App / library | Low–Med |
| 6 | Delayed / second-level retries | `DeliverAt` + retry-letter topic | Broker + library | Medium |
| 7 | Error queue / dead-letter | Dead-letter topic (`DeadLetterPolicy`) | Broker + ext./library | Medium |
| 8 | SQL transport Outbox | Pulsar txn **or** DB-outbox relay | App pattern | **High** |
| 9 | Headers / correlation / causation / tracing | Message properties + OpenTelemetry | Convention + library | Low–Med |
| 10 | Message priority | No native equivalent — model with topics | Re-architecture | Medium |
| 11 | Schema / message versioning | Pulsar Schema Registry + compat policy | Broker-native | Low–Med |
| 12 | ServicePulse / ServiceControl ops | StreamNative Console + Pulsar admin/CLI | Platform + glue | Medium |
| 13 | NServiceBus.Transport.RabbitMQ | DotPulsar (+ thin internal abstraction) | Library choice | — |
| 14 | (framework conveniences) | Shared internal "messaging" library | **You build** | **High** |

---

## 3. Conventions used in the code samples

DotPulsar's built-in generic schemas are limited (primitives, `String`, `JSON`, `Protobuf`). For portability across the examples we serialize bodies ourselves with `System.Text.Json` over `Schema.ByteArray`, and treat **native schema enforcement separately in §13**. A shared envelope and (de)serialization helper would live in your internal library:

```csharp
using System.Text;
using System.Text.Json;
using DotPulsar;
using DotPulsar.Abstractions;
using DotPulsar.Extensions;

// Serialize any POCO body to bytes
static ReadOnlySequence<byte> ToBytes<T>(T body) =>
    new(JsonSerializer.SerializeToUtf8Bytes(body));

static T FromBytes<T>(IMessage<ReadOnlySequence<byte>> msg) =>
    JsonSerializer.Deserialize<T>(msg.Value().ToArray())!;

await using var client = PulsarClient.Builder()
    .ServiceUrl(new Uri("pulsar://localhost:6650"))   // or pulsar+ssl:// for StreamNative Cloud
    // .Authentication(AuthenticationFactory.Token(...))
    .Build();
```

---

## 4. Pattern 1 — Command routing / point-to-point

**NServiceBus:** `Send<T>()` routes a command to exactly one logical endpoint via routing configuration; one RabbitMQ queue, competing consumers behind it.

**Pulsar:** There is no "send to a queue" primitive — everything is a topic. Point-to-point is modeled as **one topic owned by the receiving service, consumed by a single named subscription**. Because all instances of that service share the subscription name (`Shared` type), the command is delivered to exactly one instance. "Routing" becomes a naming convention: `command` producers must know the destination topic. In NServiceBus the routing table is config; in Pulsar it is a topic-naming convention you encode in your library (e.g. `persistent://<tenant>/<service>/commands`).

```csharp
// Producer side (sender) — "Send" a command
await using var producer = client.NewProducer(Schema.ByteArray)
    .Topic("persistent://acme/billing/commands.charge-card")
    .Create();

await producer.NewMessage()
    .Property("messageType", "ChargeCard")
    .Property("correlationId", correlationId)
    .Send(ToBytes(new ChargeCard(orderId, amount)));
```

```csharp
// Receiver side — single subscription => one instance handles each command
await using var consumer = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/billing/commands.charge-card")
    .SubscriptionName("billing-svc")             // shared across all instances
    .SubscriptionType(SubscriptionType.Shared)
    .Create();

await foreach (var msg in consumer.Messages(ct))
{
    var cmd = FromBytes<ChargeCard>(msg);
    await Handle(cmd);
    await consumer.Acknowledge(msg);
}
```

**Note / gap:** NServiceBus message-type→destination routing is automatic. In Pulsar you supply the destination topic explicitly. Centralize the type→topic map in your library so callers do `bus.Send(cmd)` rather than hand-coding topic strings.

---

## 5. Pattern 2 — Publish / subscribe events

**NServiceBus:** `Publish<T>()` fans out to all subscribers via a RabbitMQ topic exchange; each subscriber endpoint has its own queue and binding.

**Pulsar:** This is Pulsar's home turf and the cleanest mapping in the whole exercise. One **topic per event type**; each consuming service attaches its **own independently-named subscription**. Each subscription gets its own copy of the stream with its own cursor, so adding/removing a subscriber never touches the publisher. Durable subscriptions mean a subscriber that is offline still receives events on return (unlike a fresh RabbitMQ binding).

```csharp
// Publisher
await using var producer = client.NewProducer(Schema.ByteArray)
    .Topic("persistent://acme/orders/events.order-placed")
    .Create();

await producer.NewMessage()
    .Property("messageType", "OrderPlaced")
    .Key(orderId)                       // enables per-order ordering downstream
    .Send(ToBytes(evt));
```

```csharp
// Subscriber A (shipping) — its own subscription name
var shipping = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/orders/events.order-placed")
    .SubscriptionName("shipping-svc")
    .SubscriptionType(SubscriptionType.Exclusive)
    .Create();

// Subscriber B (analytics) — independent cursor, independent backlog
var analytics = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/orders/events.order-placed")
    .SubscriptionName("analytics-svc")
    .SubscriptionType(SubscriptionType.Exclusive)
    .Create();
```

**Note:** The subscription *name* is what makes each subscriber independent; the subscription *type* governs how consumers **within one subscription** share its messages. For pure pub/sub — one logical subscriber per subscription — `Exclusive` is the idiomatic type (a single durable cursor per subscriber). Switch a given subscriber to `Shared` or `Key_Shared` only when *that* subscriber needs to scale out across multiple instances — which is Pattern 3 (competing consumers), composable per-subscription. Use a real topic per logical event, and `Key()` if downstream ordering per entity matters (see §6). Pulsar also supports multi-topic and regex subscriptions if you want one consumer to span many event topics.

---

## 6. Pattern 3 — Competing consumers (and ordered competing consumers)

**NServiceBus / RabbitMQ:** Multiple instances pull from one queue; the broker load-balances. Ordering is not guaranteed across consumers.

**Pulsar:** Two relevant subscription types:

- **`Shared`** — round-robin/load-balanced across consumers. Direct analogue of RabbitMQ competing consumers. No ordering guarantee. Best throughput.
- **`Key_Shared`** — messages are partitioned by key across consumers; **all messages with the same key go to the same consumer, in order**. This gives you competing consumers *and* per-entity ordering simultaneously — something RabbitMQ cannot do without one-queue-per-key gymnastics. This is frequently the better target for command/event handlers that need per-aggregate ordering.

```csharp
// Ordered competing consumers: scale out, keep per-key order
await using var consumer = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/orders/events.order-placed")
    .SubscriptionName("fulfilment-svc")
    .SubscriptionType(SubscriptionType.KeyShared)   // same key -> same consumer, in order
    .Create();
```

For raw throughput where order is irrelevant, use `SubscriptionType.Shared`. For strict global ordering (rare, and a scaling bottleneck) use `Exclusive` or `Failover` on a single-partition topic.

**Note:** `Failover` is the active/standby analogue (one active consumer, others standby) — useful for singleton processors. DotPulsar supports all four types (`Exclusive`, `Shared`, `Failover`, `Key_Shared`) and `AllowOutOfOrderDelivery` tuning on `Key_Shared`.

### 6.1 Choosing a subscription type (read this before copying any example)

The single most common modeling mistake is conflating the subscription **name** with the subscription **type**. They control different things:

- The **name** decides *how many copies of each message exist*. One name = one logical consumer group sharing a single cursor (point-to-point). N distinct names on the same topic = N independent copies (publish/subscribe). This is the Pattern 1 vs Pattern 2 axis.
- The **type** decides *how consumers attached to one subscription share its messages, and how many may attach at all*. This is the Pattern 3 axis, and it composes with any subscription.

A subtle but important consequence: a point-to-point command endpoint (Pattern 1) should use **`Shared`**, not `Exclusive` — even though a demo may show only one consumer. "Point-to-point" constrains the message to one logical destination, **not** to one physical consumer; a command-handling service normally scales out to multiple competing instances on that one subscription. `Exclusive` actively **rejects** any second consumer, so it would prevent scale-out and break the Pattern 1 + Pattern 3 composition. Reserve `Exclusive` for genuine single-reader cases (e.g. a requester's private reply subscription in §7). For a deliberate *singleton* processor, use `Failover` (hot standby), not `Exclusive` — `Exclusive` blocks the standby from connecting at all, so there is no failover.

| Subscription type | Consumers allowed on the subscription | Ordering | Use it for |
|-------------------|----------------------------------------|----------|------------|
| `Exclusive` | Exactly one (others rejected) | Total, single reader | Private reply consumer (§7); strict single-reader streams |
| `Failover` | Many connect, **one active** + standbys | Total, per active consumer | Singleton processors needing hot standby / HA |
| `Shared` | Many, round-robin load-balanced | None across consumers | Command endpoints (§4) and competing-consumer scale-out (§6) |
| `Key_Shared` | Many, partitioned by message key | Per-key, in order | Scale-out that must preserve per-entity order (§6) |

Rule of thumb: **default to `Shared`** for any work/command queue you expect to scale; use `Key_Shared` when per-key order matters; use `Failover` for singletons; use `Exclusive` only when you specifically want to forbid a second consumer. For publish/subscribe (§5), the *type within each subscriber's own subscription* follows the same rules — `Exclusive` for a single-instance subscriber, `Shared`/`Key_Shared` if that subscriber scales out.

---

## 7. Pattern 4 — Request / reply

**NServiceBus:** `Request`/`Reply` (or callbacks) with the framework correlating the response back to the caller automatically.

**Pulsar:** No built-in RPC. You build it: the requester sends with a `replyTo` topic and a `correlationId` property, then consumes the reply topic and matches on `correlationId`. Give each requester instance (or process) its own reply topic/subscription so it only sees its own replies.

```csharp
// Requester
var replyTopic = $"persistent://acme/billing/replies.{Environment.MachineName}-{Guid.NewGuid():N}";
var correlationId = Guid.NewGuid().ToString("N");

await using var replyConsumer = client.NewConsumer(Schema.ByteArray)
    .Topic(replyTopic)
    .SubscriptionName("requester")
    .SubscriptionType(SubscriptionType.Exclusive)
    .Create();

await requestProducer.NewMessage()
    .Property("correlationId", correlationId)
    .Property("replyTo", replyTopic)
    .Send(ToBytes(query));

// Await the matching reply (with a timeout you enforce)
await foreach (var msg in replyConsumer.Messages(ct))
{
    if (msg.Properties.TryGetValue("correlationId", out var cid) && cid == correlationId)
    {
        var reply = FromBytes<QueryResult>(msg);
        await replyConsumer.Acknowledge(msg);
        break;
    }
    await replyConsumer.Acknowledge(msg);
}
```

```csharp
// Responder
await foreach (var msg in requestConsumer.Messages(ct))
{
    var result = await Handle(FromBytes<Query>(msg));
    var replyTo = msg.Properties["replyTo"];
    await using var replyProducer = client.NewProducer(Schema.ByteArray).Topic(replyTo).Create();
    await replyProducer.NewMessage()
        .Property("correlationId", msg.Properties["correlationId"])
        .Send(ToBytes(result));
    await requestConsumer.Acknowledge(msg);
}
```

**Note / gap:** Timeout handling, reply-topic lifecycle/cleanup, and caller correlation are all your responsibility — wrap them in your library. Reconsider whether request/reply is even the right pattern; in an event-driven Pulsar model many NServiceBus request/reply flows are better expressed as fire-and-forget events plus a result event. Synchronous RPC over a streaming bus is an anti-pattern at scale.

---

## 8. Pattern 5 — Immediate (first-level) retries

**NServiceBus:** Recoverability retries the handler in-process N times immediately (`Immediate Retries`) before escalating.

**Pulsar:** No framework recoverability. Immediate retries are just an **in-process retry around your handler** before you acknowledge. [Polly](https://www.pollydocs.org/) is the idiomatic .NET choice. Critically: **do not acknowledge until the handler succeeds or you escalate**, so an unacked message can still be redelivered after a crash.

```csharp
var retry = Policy
    .Handle<TransientException>()
    .WaitAndRetryAsync(3, attempt => TimeSpan.FromMilliseconds(100 * attempt));

await foreach (var msg in consumer.Messages(ct))
{
    try
    {
        await retry.ExecuteAsync(() => Handle(FromBytes<ChargeCard>(msg)));
        await consumer.Acknowledge(msg);          // success -> ack
    }
    catch (Exception ex)
    {
        // exhausted immediate retries -> escalate to delayed retry / DLQ (see §9, §10)
        await EscalateAsync(msg, ex);
        await consumer.Acknowledge(msg);          // ack original; copy now lives on retry/DLQ topic
    }
}
```

**Gap — negative acknowledgement granularity:** DotPulsar's redelivery story is coarser than the Java client's. It exposes `RedeliverUnacknowledgedMessages` and relies on the subscription **ack-timeout** to redeliver un-acked messages; there is no rich per-message `negativeAcknowledge(delay)` like the Java client. In practice you drive immediate retries in-process (above) and drive *delayed* retries by republishing to a retry-letter topic (§9) rather than leaning on nack. Make this an explicit decision in your library.

---

## 9. Pattern 6 — Delayed retries / scheduled redelivery

**NServiceBus:** `Delayed Retries` (a.k.a. second-level retries) re-attempt after an increasing back-off (e.g. 10s, 30s, 60s), implemented in RabbitMQ via delay infrastructure.

**Pulsar:** Two native building blocks:

1. **Delayed delivery** — the producer can stamp a message to become visible only at/after a future time via `DeliverAt(DateTime)` / `DeliverAfter(TimeSpan)`. Works on `Shared` and `Key_Shared` subscriptions. This is the broker-native scheduled-redelivery primitive.
2. **Retry-letter topic** — the canonical pattern: on failure, **republish to a retry topic with an increasing `DeliverAfter` delay and a retry-count property**, and consume the retry topic alongside the main one. After max attempts, route to the dead-letter topic (§10).

```csharp
// Escalate a failed message onto a retry-letter topic with back-off
static TimeSpan BackOff(int attempt) => attempt switch
{
    1 => TimeSpan.FromSeconds(10),
    2 => TimeSpan.FromSeconds(30),
    _ => TimeSpan.FromSeconds(60)
};

async Task EscalateAsync(IMessage<ReadOnlySequence<byte>> original, Exception ex)
{
    var attempt = (original.Properties.TryGetValue("retryCount", out var r) ? int.Parse(r) : 0) + 1;
    if (attempt > 3) { await SendToDeadLetter(original, ex); return; }

    await retryProducer.NewMessage()
        .Property("retryCount", attempt.ToString())
        .Property("correlationId", original.Properties.GetValueOrDefault("correlationId", ""))
        .Property("exception", ex.GetType().Name)
        .DeliverAfter(BackOff(attempt))      // broker holds it until the delay elapses
        .Send(original.Value());
}
```

```csharp
// One consumer over BOTH the main topic and its retry-letter topic
await using var consumer = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/billing/commands.charge-card")
    .Topic("persistent://acme/billing/commands.charge-card-RETRY")
    .SubscriptionName("billing-svc")
    .SubscriptionType(SubscriptionType.Shared)
    .Create();
```

**Library option:** `DotPulsar.Extensions.Resiliency` (a community extension, **not** core DotPulsar) wraps this with a `DeadLetterPolicy` + `ReconsumeLater()` plus Polly integration, but you still wire up and run the retry-topic consumer yourself. Whether you adopt it or implement equivalently in your internal library, the back-off ladder and max-attempt policy are application concerns to standardize. ([extension](https://www.nuget.org/packages/DotPulsar.Extensions.Resiliency/), [Pulsar retry/DLQ concepts](https://pulsar.apache.org/docs/next/concepts-messaging/))

---

## 10. Pattern 7 — Error queues / dead-letter topics

**NServiceBus:** Exhausted messages land in a centralized `error` queue; ServiceControl ingests it for inspection and replay.

**Pulsar:** Native **dead-letter topic** support. In the Java client, `DeadLetterPolicy(maxRedeliverCount, deadLetterTopic, retryLetterTopic)` is wired directly into the consumer and the broker moves messages automatically after N negative-acks. **This automatic wiring is the single most important DotPulsar gap to call out:** core DotPulsar does not implement the `DeadLetterPolicy`/`reconsumeLater` consumer feature, so you either (a) use `DotPulsar.Extensions.Resiliency`, or (b) implement DLQ routing yourself (the `SendToDeadLetter` referenced in §9).

```csharp
await using var deadLetterProducer = client.NewProducer(Schema.ByteArray)
    .Topic("persistent://acme/billing/commands.charge-card-DLQ")
    .Create();

async Task SendToDeadLetter(IMessage<ReadOnlySequence<byte>> msg, Exception ex)
{
    await deadLetterProducer.NewMessage()
        .Property("originalTopic", "commands.charge-card")
        .Property("correlationId", msg.Properties.GetValueOrDefault("correlationId", ""))
        .Property("failedAtUtc", DateTime.UtcNow.ToString("O"))
        .Property("exceptionType", ex.GetType().FullName ?? "")
        .Property("exceptionMessage", ex.Message)
        // preserve the original messageId for traceability
        .Property("originalMessageId", msg.MessageId.ToString())
        .Send(msg.Value());
}
```

**Replay** (the ServiceControl "retry" button) is implemented by **consuming the DLQ topic and republishing onto the original topic** — easy to expose as an internal ops tool/endpoint. Because DLQ topics are durable Pulsar topics, you also get free inspection via the admin API and StreamNative Console (§12). ([PIP-22 Dead Letter Topic](https://github.com/apache/pulsar/wiki/PIP-22:-Pulsar-Dead-Letter-Topic))

---

## 11. Pattern 8 — SQL Outbox equivalent

This is the highest-risk item in the migration. The NServiceBus Outbox gives you **exactly-once-ish processing**: the dedup store + outbox table ensure that a handler's database writes and its outgoing messages commit atomically (consistency between your state change and the messages it produces), with idempotent replay on redelivery. Losing this silently reintroduces double-charges and duplicate side-effects.

Pulsar gives you two viable strategies; pick per service:

**(a) Pulsar transactions** — Pulsar supports transactions (broker config `transactionCoordinatorEnabled=true`) that make *produce + consume-ack atomic across topics*. DotPulsar exposes transaction support (transaction-related exceptions and producer/consumer participation are in the client). This covers the **message-to-message** atomicity (consume input, produce outputs, ack input — all or nothing) but **does not** transactionally include your SQL database write. Useful for pure stream-processing handlers.

```csharp
await using var txn = await client.NewTransaction().Create();
try
{
    await outputProducer.NewMessage(txn).Send(ToBytes(resultEvent));
    await consumer.Acknowledge(inputMsg, txn);   // ack + produce commit together
    await txn.Commit();
}
catch
{
    await txn.Abort();
    throw;
}
```

> Treat DotPulsar transaction support as maturing — validate the exact API/version against your target broker and load-test before relying on it. ([DotPulsar changelog](https://github.com/apache/pulsar-dotpulsar/blob/master/CHANGELOG.md))

**(b) Transactional (DB) outbox + relay** — the pattern that actually matches NServiceBus semantics when a SQL write is involved. Within one DB transaction, write business state **and** insert outbound messages into an `outbox` table. A relay (a background worker, or Debezium/CDC) reads committed outbox rows and publishes to Pulsar, marking them sent. Combine with an **inbox / dedup table** keyed by incoming `messageId` for idempotent consumption. This is broker-agnostic and gives you the strongest guarantees, at the cost of code you own.

```csharp
// Consume side: idempotency (inbox) check before handling
if (await inbox.AlreadyProcessed(msg.MessageId.ToString())) { await consumer.Acknowledge(msg); continue; }

using var dbTxn = await db.BeginTransactionAsync();
await Handle(FromBytes<ChargeCard>(msg));            // business writes
await outbox.Enqueue(producedMessages);             // outbound rows, same DB txn
await inbox.MarkProcessed(msg.MessageId.ToString());
await dbTxn.CommitAsync();
await consumer.Acknowledge(msg);                    // safe: redelivery is now idempotent
```

**Recommendation:** Standardize the inbox/outbox + relay in your shared library; it is the only approach that preserves NServiceBus-grade consistency across a SQL store and the bus. Reserve Pulsar-native transactions for pure message-in/message-out processors with no external DB write. **Budget this as the largest single work item.**

---

## 12. Pattern 9 — Headers, correlation IDs, causation IDs, tracing

**NServiceBus:** Rich, automatically-populated headers — `NServiceBus.MessageId`, `CorrelationId`, `ConversationId` (causation chain), `OriginatingEndpoint`, plus full diagnostic headers; conversation/causation tracking is automatic.

**Pulsar:** Every message carries an arbitrary **`Properties` string→string map** plus first-class `Key`, `EventTime`, `SequenceId`, and broker-assigned `MessageId` and `PublishTime`. There is no automatic correlation/causation population — it is a **convention you encode in your library** (mirror the NServiceBus header names so logs and tooling stay familiar).

```csharp
await producer.NewMessage()
    .Property("messageId", Guid.NewGuid().ToString())     // your logical id (MessageId is broker-assigned)
    .Property("correlationId", correlationId)             // stable across the whole flow
    .Property("causationId", incoming.Properties["messageId"]) // the message that caused this one
    .Property("conversationId", conversationId)
    .Property("originatingService", "billing-svc")
    .EventTime((ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
    .Send(ToBytes(evt));

// Reading them back
var correlationId = msg.Properties.GetValueOrDefault("correlationId");
```

**Tracing:** DotPulsar ships **native OpenTelemetry** tracing and metrics. Propagate W3C `traceparent` through a message property and continue the span on the consumer side and you get end-to-end distributed traces (Jaeger/Tempo/etc.) — arguably better than ServiceInsight because it is standards-based and spans non-messaging hops too. ([DotPulsar tracing](https://github.com/apache/pulsar-dotpulsar/wiki/Tracing))

**Library work:** a context object that auto-stamps these properties on `Send`/`Publish` and auto-extracts them on receive (flowing causation = incoming `messageId`), so handlers never touch the property bag by hand.

---

## 13. Pattern 10 — Message priority

**NServiceBus / RabbitMQ:** RabbitMQ priority queues let higher-priority messages jump ahead within a queue.

**Pulsar:** **No equivalent, and do not try to emulate one in-stream.** Pulsar's consumer `priorityLevel` controls *which consumer* the broker prefers when distributing across multiple consumers on a `Shared`/`Failover` subscription — it is **not** message-level priority and will not reorder a backlog. The Pulsar-idiomatic model is **separate topics per priority tier** with weighted consumption:

```csharp
// Consume high-priority topic preferentially, fall back to normal
await using var high = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/billing/commands.charge-card-HIGH")
    .SubscriptionName("billing-svc").SubscriptionType(SubscriptionType.Shared).Create();

await using var normal = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://acme/billing/commands.charge-card")
    .SubscriptionName("billing-svc").SubscriptionType(SubscriptionType.Shared).Create();

// Drain HIGH first; only pull NORMAL when HIGH is briefly empty (weighted scheduler in your lib)
```

**Note:** This is a genuine re-architecture point, not a drop-in. If priority is used heavily today, inventory those flows early. In many cases priority is a workaround for head-of-line blocking that `Key_Shared` partitioning or separate topics solve more cleanly.

---

## 14. Pattern 11 — Schema transformation / versioning

**NServiceBus:** Versioning is a serialization concern — tolerant reader, message-type polymorphism, custom serializers; no central registry enforces compatibility.

**Pulsar:** A **built-in Schema Registry** is a broker feature and a real upgrade. Schemas (Avro, JSON, Protobuf) are registered per topic and the broker **enforces compatibility** on the producer side per a configurable policy (`BACKWARD`, `FORWARD`, `FULL`, `*_TRANSITIVE`, etc.). A producer attempting an incompatible schema is rejected at connect time — versioning bugs become deploy-time failures instead of 3am poison messages.

DotPulsar's native schema coverage is narrower than the Java client: primitives, `String`, `JSON`, and `Protobuf` are first-class; **Avro support is comparatively recent/limited** (`ISpecificRecord`-based). Plan accordingly:

```csharp
// Native JSON schema (broker registers + enforces compatibility for this topic)
await using var producer = client.NewProducer(Schema.Json<OrderPlaced>())
    .Topic("persistent://acme/orders/events.order-placed")
    .Create();
await producer.Send(new OrderPlaced(orderId, amount));   // typed, schema-validated
```

**Recommendations:**
- Set topic-level schema compatibility to `BACKWARD` (or `FULL_TRANSITIVE` for stricter shops) so old consumers keep reading new producers.
- Prefer **Protobuf or Avro** for evolution discipline; if you stay on `JSON` schema, keep readers tolerant (additive-only changes, no field removal/retyping).
- If you need Avro and DotPulsar's support is insufficient for your types, that is a concrete library/contribution task — flag it.
- A central `.proto`/schema package shared across services replaces NServiceBus message-contract assemblies. ([schema concepts](https://pulsar.apache.org/docs/next/schema-understand/), [StreamNative schema guide](https://streamnative.io/blog/pulsar-newbie-guide-for-kafka-engineers-part-6-schema-management-in-pulsar))

---

## 15. Pattern 12 — Operational visibility (inspect / replay / retry / dashboards)

**NServiceBus:** ServiceControl ingests the error/audit queues; ServicePulse shows failed messages and offers one-click retry; ServiceInsight shows message flow.

**Pulsar / StreamNative:** The capability exists but is **assembled from platform + a little glue**, not a single failed-message UI:

- **Inspection** — DLQ and retry topics are ordinary durable topics. Browse them with the **Pulsar admin REST API**, `pulsar-admin topics peek-messages`, or the **StreamNative Cloud Console**, which surfaces topics, subscriptions, **backlog**, and consumer lag dashboards. Backlog on a subscription is your "stuck messages" signal.
- **Replay / retry** — two native mechanisms: **`Seek`** rewinds a subscription's cursor to a message-id or publish-time to reprocess a window (DotPulsar supports `Seek` on consumers/readers), and **DLQ→origin republication** (§10) is the per-message "retry" button. Both are easy to expose as internal ops endpoints.
- **Dashboards / alerting** — Pulsar exposes Prometheus metrics; StreamNative Cloud provides managed dashboards and alerting (backlog, rate, storage). DotPulsar's own OpenTelemetry metrics give you client-side throughput/latency.

```csharp
// Replay a subscription from a point in time (e.g., reprocess the last hour)
await consumer.Seek((ulong)DateTimeOffset.UtcNow.AddHours(-1).ToUnixTimeMilliseconds());
```

**Gap vs ServicePulse:** there is no out-of-the-box "grouped failed-message dashboard with a retry button" tuned to your message model. Expect to build a thin internal ops tool: list DLQ topics, show properties (correlation/causation/exception), one-click republish, bulk replay-by-time. This is modest (days, not months) because the broker primitives are all there.

---

## 16. Pattern 13 — Recommended .NET client / library approach

**Client: DotPulsar** is the right and only first-party choice — it is the official Apache .NET client, fully async, fast, actively maintained. Use it.

But DotPulsar is intentionally low-level. Putting it directly in business code would scatter topic strings, property bags, retry loops, and serialization across every service — exactly what NServiceBus abstracted away. You need *something* between DotPulsar and your handlers that provides: an `IBus.Send/Publish` surface with type→topic resolution, handler dispatch with the immediate/delayed-retry→DLQ pipeline, auto-stamped correlation/causation headers + OpenTelemetry, inbox/outbox helpers (§11), sagas, and schema/topic conventions.

The original draft of this section recommended **building that library in-house**. After evaluating the off-the-shelf .NET options, that recommendation is now **conditional** — because one framework already provides essentially all of it on Pulsar natively.

### 16.1 Off-the-shelf frameworks: Wolverine vs MassTransit

| | **Wolverine** (JasperFx) | **MassTransit** |
|---|--------------------------|------------------|
| Apache Pulsar transport | **Yes — first-class** (`WolverineFx.Pulsar`, since Wolverine 3.0), actively enhanced: shared subscriptions with **DLQ + retry-letter**, **JSON + Avro schema with broker-side registration**, producer dedup, bounded-replay reader, partitioned messaging | **None, and no plans** (maintainer cites low Pulsar adoption; not even a "rider") |
| Handlers / mediator | Yes | Yes |
| Sagas / process managers | Yes (persistence-backed) | Yes |
| Transactional inbox/outbox | Yes (durability via Marten or EF Core; transport-agnostic, so works over Pulsar) | Yes (but moot here — no Pulsar transport) |
| Scheduled messages / timeouts | Yes | Yes |
| Licensing | **Open-core, core is MIT and free** (incl. the Pulsar transport); only optional add-ons — CritterWatch ops dashboard, AI Skills, support contracts — are paid | **Commercial from v9** (Apr 2025): ~$400/mo minimum; free tier only *may* apply under $1M revenue. v8 stays Apache-2.0 but **loses support end of 2026** |
| Net fit for "NServiceBus-on-Pulsar" | **Strong** — closes most of the framework-shaped 30% out of the box | **Poor** — you'd still have to build a Pulsar transport *and* pay for the framework |

The comparison is lopsided once Pulsar is the broker: **MassTransit has no Pulsar transport at all**, so choosing it means building the transport yourself (the Appendix-A-style effort) on top of a now-commercial framework. **Wolverine ships a real, maintained Pulsar transport** plus the sagas, transactional outbox/inbox, scheduling, and handler model that are precisely the high-lift items in §17 — and its core (including that transport) is free and MIT-licensed.

### 16.2 Revised recommendation

- **Default: adopt Wolverine with its Pulsar transport.** It removes most of the need for a custom internal library — handlers, retries→DLQ, sagas, outbox, scheduling, and schema registration come built in. Budget a spike to confirm its Pulsar transport meets your throughput/ordering and operational needs, and to confirm the open-source core covers you without the paid add-ons.
- **A thin internal wrapper over DotPulsar is the fallback,** justified when you must avoid a framework dependency, need behavior Wolverine's transport doesn't cover, or want to keep the surface minimal for a small set of services. You then own the §17 list.
- **MassTransit is not recommended for Pulsar** — no transport and now commercial. Only revisit if you move to a MassTransit-supported broker (RabbitMQ/ASB/SQS) for unrelated reasons.
- **DotPulsar remains the client underneath either way** — Wolverine's transport is built on it; your wrapper would be too.

In short: the existence of a native Wolverine Pulsar transport meaningfully shrinks this project. The build-vs-buy decision now favors *buy* (adopt Wolverine) for most estates, with the in-house wrapper reserved for teams that specifically want to avoid a framework.

### 16.3 .NET runtime support — important if the target runtime is fixed

The three options do **not** support the same set of .NET runtimes. If the customer is pinned to a specific version, this can rule an option in or out:

| Approach | .NET 8 | .NET 9 | .NET 10 | Constraint |
|----------|:------:|:------:|:-------:|------------|
| **DotPulsar** (build-your-own) | ✅ | ✅ | ✅ | DotPulsar 5.3.x targets net8.0/net9.0/net10.0 (+ netstandard2.0/2.1). Broadest reach. |
| **Wolverine** (framework) | ❌ | ✅ | ✅ | **`WolverineFx.Pulsar` 6.x targets .NET 9 and 10 only — no .NET 8.** |
| **Extend NServiceBus** (custom transport) | ✅ | ✅ | ✅ | NServiceBus 9 targets .NET 8 (no .NET Framework / .NET Standard) and runs on .NET 8 or higher. |

**The decision-relevant caveat:** if the customer must stay on **.NET 8**, the Wolverine option (otherwise the top recommendation) is **off the table** unless they move the runtime to .NET 9/10 — its Pulsar transport package does not target net8.0. The DotPulsar and NServiceBus-transport paths both run on .NET 8/9/10.

For maximum compatibility in the example code, the DotPulsar examples target the lowest common denominator (**net8.0**) with `RollForward=Major`, so a single build runs natively on .NET 8 and rolls forward onto the .NET 9 and .NET 10 runtimes. The Wolverine sample necessarily targets net9.0 (rolling forward to net10).

---

## 17. Pattern 14 — Gaps requiring application code / shared internal libraries

Consolidated list of what is **not** in DotPulsar/Pulsar out of the box and must be owned by you. This is the real lift.

| Gap | Why it exists | Effort | Owner |
|-----|---------------|--------|-------|
| Type→topic routing / `Send`/`Publish` API | DotPulsar is topic-string level | M | Internal lib |
| Handler dispatch (`IHandleMessages<T>`) | No framework dispatch | M | Internal lib / framework |
| Recoverability pipeline (immediate→delayed→DLQ) | Core DotPulsar has no `DeadLetterPolicy`/`reconsumeLater` | M–H | **`DotPulsar.Extensions.Resiliency`** (`ReconsumeLater`), or Wolverine, or internal lib |
| Negative-ack with delay granularity | Coarser than Java client; **tracked upstream** (dotpulsar #45/#46, PR in review) | M | Retry-letter workaround today; native nack pending. See Appendix B |
| Transactional outbox + inbox/dedup | No DB-coupled outbox; Pulsar txns also **not yet in DotPulsar** (Appendix B) | **H** | Wolverine durability, or internal lib |
| Correlation/causation/conversation auto-stamping | Properties are raw map | L–M | Wolverine, or internal lib |
| Request/reply correlation + timeouts | No native RPC | M | Wolverine, or internal lib |
| Message priority | No native equivalent | M | Re-architecture (topics) |
| Sagas / process managers | **No native equivalent at all** | **H** | Wolverine (native), or internal lib |
| Failed-message ops UI (inspect/replay/retry) | No ServicePulse analogue | M | Internal ops tool / CritterWatch (Wolverine) |
| ~~Avro schema~~ | **Resolved** in DotPulsar 4.2.0 (Avro `ISpecificRecord`/`GenericRecord`); JSON+Protobuf in 5.2.0 | — | Built in — use native `Schema.*` |
| Scheduling/timeouts (saga timeouts, `RequestTimeout`) | No timeout manager | M | Native delayed delivery; Wolverine; or internal lib |

**Reality check on this table (June 2026):** two rows have closed since the first draft. **Avro/schema is no longer a gap** — native Avro, JSON, and Protobuf schemas with broker-side registration are in core DotPulsar. The **recoverability/DLQ** row is now satisfiable with the `DotPulsar.Extensions.Resiliency` package rather than hand-rolled code. And critically, the **Owner** column has shifted: most remaining rows are covered by **Wolverine's Pulsar transport** out of the box (see §16.1), so "Internal lib" is now the *fallback* owner, not the default. See **Appendix B** for the full DotPulsar gap audit.

**Sagas.** NServiceBus sagas (stateful, long-running process managers with correlation and timeouts) have no Pulsar-native equivalent, but **Wolverine provides sagas natively** over its Pulsar transport. Build-your-own (saga state + correlation + timeout on delayed delivery + a state store) is the fallback. Inventory saga usage explicitly during planning — it's the second-largest lift after the outbox if you don't adopt a framework.

---

## 18. Bottom line for the lift estimate

- **Low lift (broker-native, days each):** pub/sub, competing consumers (incl. ordered via `Key_Shared`), headers/properties, schema registry, basic delayed delivery, tracing.
- **Medium lift (pattern + glue, 1–3 weeks each):** request/reply, retry→DLQ pipeline, priority re-modeling, replay/ops tooling, the thin DotPulsar wrapper.
- **High lift (own it carefully, the bulk of the project):** transactional outbox/inbox for SQL-coupled handlers, sagas/process managers, and the decision-and-build of the shared messaging library (or framework adoption).

The transport-shaped 70% is genuinely easy and in several places (durable subscriptions, native DLQ topics, schema enforcement, replay-by-seek, OpenTelemetry) the Pulsar model is **better** than what you have. The framework-shaped 30% — outbox consistency, sagas, recoverability policy, and the developer-facing bus API — is where the engineering investment concentrates and where you should decide early between *building a thin internal library over DotPulsar* and *adopting a higher-level .NET messaging framework with a Pulsar transport*.

---

## Appendix A — Building an NServiceBus transport for Pulsar

Everything above assumes you are migrating *off* NServiceBus to a Pulsar-native model. The inverse question — **keep NServiceBus and teach it to speak Pulsar** — is also viable, and notably more viable for Pulsar than for Kafka. This appendix covers what that would take.

### A.1 Is it even a good idea? (Pulsar vs the Kafka objection)

Particular Software deliberately does **not** provide a Kafka transport: many of the features customers value in NServiceBus are hard to achieve on an event-streaming log, because Kafka lacks per-message acknowledgement, competing-consumer queues, native dead-letter handling, and arbitrary delayed delivery. **That reasoning largely does not apply to Pulsar.** Pulsar exposes true queue semantics alongside streaming: `Shared` subscriptions (competing consumers), individual per-message ack and negative-ack, native dead-letter topics, and native delayed delivery. Those are precisely the primitives a queue-oriented framework like NServiceBus needs. Pulsar sits much closer to RabbitMQ / Azure Service Bus than to Kafka — which is why a Pulsar transport is a bounded engineering project rather than a fight against the broker model.

Particular's own position (paraphrased from their forum): they have no near-term plans to support Pulsar themselves due to low demand, but a Particular engineer confirmed you **can** implement your own transport, recommended starting from the **RabbitMQ transport as a template**, and offered guidance plus the conformance test suites if the result is open-sourced.

### A.2 The transport seam — what you implement (NServiceBus core 10)

NServiceBus isolates transport concerns behind a small, documented seam. A Pulsar transport implements these on top of DotPulsar:

| Seam type | Responsibility | Pulsar implementation |
|-----------|----------------|------------------------|
| `TransportDefinition` | Entry point; declares supported transaction modes, native pub/sub, native delayed delivery | Advertise `ReceiveOnly` (+ optionally `SendsAtomicWithReceive`), native pub/sub, native delayed delivery |
| `TransportInfrastructure` | Owns dispatcher + receivers; address translation; shutdown | Endpoint name → topic name mapping; manage DotPulsar `IPulsarClient` lifecycle |
| `IMessageReceiver` | The message pump: receive, push to `OnMessage`/`OnError`, concurrency, ack | `Shared` subscription on the endpoint topic; ack on success, leave-unacked / nack on failure |
| `IMessageDispatcher` | `Send` + `Publish` | Map `TransportOperations` to DotPulsar producers; NServiceBus headers → message `Properties`; body → payload |
| `ISubscriptionManager` | Native pub/sub subscribe/unsubscribe per event type | Attach/detach a subscription to the event's topic |
| Queue/topic provisioning | Create input/error/audit destinations at startup | Create topics + subscriptions; idempotent |

### A.3 Mechanical mappings (the easy part)

| NServiceBus expects | Pulsar mechanism |
|---------------------|------------------|
| Endpoint "input queue" + competing consumers | Topic + `Shared` subscription |
| Send to a destination address | Produce to that endpoint's topic |
| Native publish/subscribe | Topic-per-event + subscription-per-subscriber |
| Message headers (`Dictionary<string,string>`) | Message `Properties` map (1:1) |
| Error queue / audit queue | Ordinary topics |
| Native delayed delivery (`DoNotDeliverBefore` / delayed retries) | Native `DeliverAt` / `DeliverAfter` |
| Recoverability (immediate + delayed retries) | Core owns the policy; transport only needs redelivery + delayed delivery |

### A.4 The hard part — transaction mode

The available `TransportTransactionMode` drives the consistency story. NServiceBus defines four; pick your target deliberately:

- **Receive Only** — the realistic MVP, and exactly what the **RabbitMQ transport supports (and only that)**. The message is not removed until a processing attempt succeeds; consistency with the database comes from the **NServiceBus Outbox** (persistence side), not the transport. Well-trodden ground.
- **Sends Atomic With Receive** — a potential Pulsar *advantage* over RabbitMQ: Pulsar transactions can make consume-ack + produce atomic across topics. Treat as a v2 enhancement, gated on validating DotPulsar transaction maturity under load.
- **Transaction Scope (distributed / MSDTC)** — not applicable; skip (RabbitMQ doesn't support it either).
- **Unreliable (None)** — trivial, for message-loss-tolerant cases only.

Pragmatic posture mirrors RabbitMQ exactly: **ship Receive Only, recommend the Outbox for exactly-once**, add `SendsAtomicWithReceive` later via Pulsar transactions if warranted.

### A.5 Proving correctness, and effort

Particular publishes two suites you run against your transport: **TransportTests** (low-level transport contract) and the **AcceptanceTests** (end-to-end NServiceBus behavior). When both pass you have high confidence the transport behaves as NServiceBus expects. Start by cloning `NServiceBus.RabbitMQ` and replacing the broker layer with DotPulsar.

Realistic effort: a **multi-month** project for a robust, test-passing transport, plus ongoing maintenance to track NServiceBus major versions (the seam was reworked across v6→v8). DotPulsar-specific friction you'll absorb in transport code: coarser negative-ack granularity and no built-in `DeadLetterPolicy` in the core client — both lower-impact here because NServiceBus owns recoverability itself. Licensing: NServiceBus endpoints are commercial regardless; a transport you author can be open source, but Particular will not formally support it.

### A.6 Decision — three paths

1. **Write a Pulsar transport (this appendix)** — best if you are committed to *both* the NServiceBus programming model (handlers, sagas, recoverability, Outbox) *and* Pulsar as the broker, and want them unified. Feasible and bounded, but an OSS project you own and maintain.
2. **Integrate at the edges** (Particular's suggested pattern for streaming brokers) — keep NServiceBus on a supported transport and bridge to Pulsar via a Pulsar consumer that hands off to a send-only NServiceBus endpoint (and vice versa). Much less effort, nothing to maintain, but no NServiceBus semantics *over* Pulsar.
3. **Go Pulsar-native and drop NServiceBus** — the body of this document (DotPulsar + a thin library or MassTransit/Wolverine). Lower framework-maintenance burden than (1), at the cost of rebuilding application-layer conveniences.

If the goal is "one unified messaging platform on Pulsar" and you value the NServiceBus model, option 1 is genuinely on the table for Pulsar in a way it is not for Kafka. If the goal is simply "use Pulsar," options 2 or 3 are far cheaper — and within option 3, adopting **Wolverine's native Pulsar transport** (§16) is usually cheaper than a custom library.

---

## Appendix B — DotPulsar client gap audit (June 2026)

The DotPulsar-specific gaps cited in the body, re-checked against core DotPulsar 5.3.1 and the community resiliency extension. Two have closed since the first draft.

| Gap (as originally stated) | Verified status | What to do |
|----------------------------|-----------------|------------|
| DLQ / retry-letter auto-wiring (no `DeadLetterPolicy`/`reconsumeLater` in core) | Still absent in core, but **covered by `DotPulsar.Extensions.Resiliency` 0.6.0** (`DeadLetterPolicy` + `ReconsumeLater` + Polly resilient producers) | Use the extension, or Wolverine's transport (built-in retry-letter). Code: see the gap report |
| Negative-ack with delay + ack-timeout redelivery | **Still missing in core**; tracked in open issues **#45** (`NegativeAcknowledge`) and **#46** (ack timeout), PR under review | Upvote/comment the existing issues; workaround today is the retry-letter topic (`ReconsumeLater`) |
| Avro schema "limited" | **Resolved in core 4.2.0** — Avro `ISpecificRecord` + `GenericRecord`; plus native JSON (5.2.0) and Protobuf (5.2.0), `Schema.Json<T>()` fix in 5.2.2 | Use native `Schema.Avro<T>()` / `Schema.Json<T>()` / `Schema.Protobuf<T>()` |
| Transactions "maturing" | **Largely unimplemented** — only the four transaction *exception* types exist (since 0.10.0); no `NewTransaction` / transactional `Send` / transactional `Acknowledge` | File a feature issue (draft prepared); until then, use the DB-outbox pattern (§11), not Pulsar txns, for atomicity |

Practical upshot: the recoverability/DLQ and Avro items are no longer "build it yourself." The negative-ack item is in progress upstream. Only **transactions** is a genuinely open, untracked client gap — which is also why `SendsAtomicWithReceive` (Appendix A.4) is not yet achievable on DotPulsar and the outbox remains mandatory for cross-store atomicity. A companion gap report and ready-to-file GitHub issue drafts accompany this document.

---

### Sources
- DotPulsar (official .NET client), README & supported features — https://github.com/apache/pulsar-dotpulsar
- DotPulsar changelog (transactions, schema, DeliverAt) — https://github.com/apache/pulsar-dotpulsar/blob/master/CHANGELOG.md
- DotPulsar tracing (OpenTelemetry) — https://github.com/apache/pulsar-dotpulsar/wiki/Tracing
- DotPulsar.Extensions.Resiliency (DLQ/retry extension) — https://www.nuget.org/packages/DotPulsar.Extensions.Resiliency/
- Pulsar messaging concepts (subscriptions, DLQ, retry, delayed delivery) — https://pulsar.apache.org/docs/next/concepts-messaging/
- PIP-22: Pulsar Dead Letter Topic — https://github.com/apache/pulsar/wiki/PIP-22:-Pulsar-Dead-Letter-Topic
- Pulsar schema concepts — https://pulsar.apache.org/docs/next/schema-understand/
- StreamNative: Schema management & Key_Shared subscriptions — https://streamnative.io/blog/pulsar-newbie-guide-for-kafka-engineers-part-6-schema-management-in-pulsar
- NServiceBus transport seam / transports overview — https://docs.particular.net/transports/
- NServiceBus transport transactions (core 10) — https://docs.particular.net/transports/transactions?version=core_10
- Particular forum: implementing a Pulsar transport (Daniel Marbach guidance) — https://discuss.particular.net/t/how-to-go-about-implementing-transport-layer-for-pulsar/2951
- Particular: "Let's talk about Kafka" (stance on streaming brokers) — https://particular.net/blog/lets-talk-about-kafka
- NServiceBus.RabbitMQ transport (recommended starting template) — https://github.com/Particular/NServiceBus.RabbitMQ
- DotPulsar.Extensions.Resiliency source (DeadLetterPolicy/ReconsumeLater/Polly) — https://github.com/smbecker/dotpulsar-extensions
- DotPulsar issue #45 — Consumer.NegativeAcknowledge — https://github.com/apache/pulsar-dotpulsar/issues/45
- Wolverine — Apache Pulsar transport — https://wolverinefx.net/guide/messaging/transports/pulsar
- Wolverine + Pulsar (Jeremy Miller) — https://jeremydmiller.com/2024/11/05/messaging-with-wolverine-using-apache-pulsar/
- MassTransit — Apache Pulsar support discussion (no plans) — https://github.com/MassTransit/MassTransit/discussions/2923
- MassTransit v9 commercial licensing announcement — https://masstransit.io/introduction/v9-announcement
- JasperFx / Critter Stack products & licensing (Wolverine open-core) — https://jasperfx.net/our-products/
