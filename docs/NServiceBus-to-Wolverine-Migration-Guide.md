# NServiceBus → Wolverine (on Apache Pulsar) — code migration guide

**Audience:** Internal engineering / architects
**Companion to:** *NServiceBus → Pulsar (DotPulsar) Pattern Mapping*
**Premise:** Rather than rebuild NServiceBus conveniences by hand on DotPulsar, adopt **Wolverine** with its native **Apache Pulsar transport** (`Wolverine.Pulsar` — [Using Pulsar docs](https://wolverinefx.net/guide/messaging/transports/pulsar.html#using-pulsar)). This guide maps your existing NServiceBus code to the Wolverine equivalent, pattern by pattern, as "this becomes that."
**Versions:** NServiceBus 8/9/10 · Wolverine 6.x (`WolverineFx` + `WolverineFx.Pulsar` 6.15.0) · DotPulsar underneath.

> **Runtime requirement (read before committing):** `WolverineFx.Pulsar` 6.x targets **.NET 9 and .NET 10 only — it does not support .NET 8.** If your services are pinned to .NET 8, you must move the runtime to .NET 9/10 to use this path, or choose the DotPulsar approach (which targets net8.0/9.0/10.0). See §16.3 of the companion mapping doc for the full per-option runtime matrix.

---

## 0. The mental-model shift (read first)

NServiceBus and Wolverine solve the same problem with different idioms. Most of the migration is mechanical once these equivalences are clear:

| NServiceBus concept | Wolverine equivalent |
|---------------------|----------------------|
| Endpoint (named input queue) + `UseTransport(...)` | A Wolverine app (`UseWolverine`) + `UsePulsar` + `ListenToPulsarTopic` |
| `IHandleMessages<T>.Handle(msg, context)` | A `Handle`/`Consume` method that takes the message |
| `context.Send` / `context.Publish` / `context.Reply` | Return a **cascaded** message, or `IMessageBus.SendAsync` / `PublishAsync` / `InvokeAsync<T>` |
| Routing config (`RouteToEndpoint`) | `PublishMessage<T>().ToPulsarTopic(...)` |
| `Recoverability().Immediate/Delayed` | `OnException<T>().RetryWithCooldown / ScheduleRetry / Requeue / MoveToErrorQueue` |
| Error queue + ServiceControl | Pulsar DLQ (`DeadLetterQueueing`) + retry-letter (`RetryLetterQueueing`) + CritterWatch |
| `EnableOutbox()` + persistence | `IntegrateWithWolverine()` (Marten/EF) + `AutoApplyTransactions()` |
| `Saga<TData>` + `IHandleTimeouts` + `RequestTimeout` | `Saga` class + `TimeoutMessage` |
| Message headers / `Headers.CorrelationId` | `Envelope` + automatic correlation/causation |

The biggest practical wins: handlers become plain methods (no interface, no `IMessageHandlerContext` plumbing), recoverability + dead-lettering collapse into a few fluent calls that drive **native Pulsar DLQ/retry topics**, and sagas/outbox come built in.

> Throughout, `IMessageBus bus` is Wolverine's injected entry point (the analogue of `IMessageSession`/`IMessageHandlerContext`).

---

## 1. Endpoint & transport setup

**NServiceBus — this:**

```csharp
var endpointConfiguration = new EndpointConfiguration("Billing");

var routing = endpointConfiguration.UseTransport(
    new RabbitMQTransport(RoutingTopology.Conventional(QueueType.Quorum), connectionString));

// type -> destination endpoint routing for commands
routing.RouteToEndpoint(typeof(ChargeCard), "Billing");

endpointConfiguration.SendFailedMessagesTo("error");
endpointConfiguration.AuditProcessedMessagesTo("audit");

var endpoint = await Endpoint.Start(endpointConfiguration);
```

**Wolverine — becomes that:**

```csharp
using Wolverine;
using Wolverine.Pulsar;
using DotPulsar;

var builder = Host.CreateApplicationBuilder(args);

builder.UseWolverine(opts =>
{
    opts.UsePulsar(c => c.ServiceUrl(new Uri("pulsar://localhost:6650")));

    // type -> Pulsar topic routing for outgoing messages (replaces RouteToEndpoint)
    opts.PublishMessage<ChargeCard>()
        .ToPulsarTopic("persistent://public/default/billing.commands.charge-card");

    // this service's input (replaces the named endpoint "queue")
    opts.ListenToPulsarTopic("persistent://public/default/billing.commands.charge-card")
        .SubscriptionName("billing-svc")
        .SubscriptionType(SubscriptionType.Exclusive); // or shared — see §5
});

using var host = builder.Build();
await host.RunAsync();
```

Wolverine is a hosted service: configuration lives in `UseWolverine`, and handlers are discovered automatically by assembly scanning (no per-message registration). The error/audit "queues" become Pulsar DLQ/retry topics configured per listener (§9).

---

## 2. Message handlers

**NServiceBus — this:**

```csharp
public class ChargeCardHandler : IHandleMessages<ChargeCard>
{
    readonly IPaymentGateway _gateway;
    public ChargeCardHandler(IPaymentGateway gateway) => _gateway = gateway;

    public async Task Handle(ChargeCard message, IMessageHandlerContext context)
    {
        await _gateway.Charge(message.OrderId, message.Amount);
        await context.Publish(new CardCharged(message.OrderId));
    }
}
```

**Wolverine — becomes that:**

```csharp
public class ChargeCardHandler
{
    // Dependencies can be constructor- or method-injected.
    public async Task<CardCharged> Handle(ChargeCard message, IPaymentGateway gateway)
    {
        await gateway.Charge(message.OrderId, message.Amount);
        return new CardCharged(message.OrderId); // cascaded == published with routing
    }
}
```

No marker interface and no `IMessageHandlerContext`. The handler is a plain method named `Handle` (or `Consume`/`HandleAsync`). **Returning** a message "cascades" it — Wolverine sends it through the bus with the same routing rules, inside the same transaction. Return a tuple/`IEnumerable`/`OutgoingMessages` to emit several.

---

## 3. Command routing / point-to-point (`Send`)

**NServiceBus — this:**

```csharp
// from a handler
await context.Send(new ChargeCard(orderId, amount));
// or from outside, with explicit routing already configured
await messageSession.Send(new ChargeCard(orderId, amount));
```

**Wolverine — becomes that:**

```csharp
// cascade from a handler (preferred): just return it
return new ChargeCard(orderId, amount);

// or imperatively, anywhere you have IMessageBus
await bus.SendAsync(new ChargeCard(orderId, amount));
```

`SendAsync` asserts there is exactly one configured subscriber (point-to-point) and throws if none — the closest analogue to `Send`. Routing comes from the `PublishMessage<ChargeCard>().ToPulsarTopic(...)` rule (§1).

---

## 4. Publish / subscribe events

**NServiceBus — this:**

```csharp
await context.Publish(new OrderPlaced(orderId, amount));
```

**Wolverine — becomes that:**

```csharp
// cascade from a handler
return new OrderPlaced(orderId, amount);

// or imperatively
await bus.PublishAsync(new OrderPlaced(orderId, amount));
```

`PublishAsync` succeeds even with zero subscribers (true pub/sub). Each subscribing service simply listens to the event's topic with **its own subscription name** — that independence is what makes it pub/sub (see §5 and the subscription-type guidance in the companion doc):

```csharp
// shipping-svc app
opts.ListenToPulsarTopic("persistent://public/default/orders.events.order-placed")
    .SubscriptionName("shipping-svc")
    .SubscriptionType(SubscriptionType.Exclusive);

// analytics-svc app (separate deployable, independent cursor)
opts.ListenToPulsarTopic("persistent://public/default/orders.events.order-placed")
    .SubscriptionName("analytics-svc")
    .SubscriptionType(SubscriptionType.Exclusive);
```

---

## 5. Competing consumers / concurrency

**NServiceBus — this:** run multiple instances of the endpoint (they compete on the shared input queue), and tune in-process concurrency:

```csharp
endpointConfiguration.LimitMessageProcessingConcurrencyTo(20);
```

**Wolverine — becomes that:** use a **shared** Pulsar subscription so instances compete, and tune Wolverine's local parallelism:

```csharp
opts.ListenToPulsarTopic("persistent://public/default/billing.commands.charge-card")
    .SubscriptionName("billing-svc")
    .WithSharedSubscriptionType()        // competing consumers across instances
    .MaximumParallelMessages(20);        // in-process concurrency (was LimitMessageProcessingConcurrencyTo)

// For strict per-listener ordering instead, use .Sequential()
```

For *ordered* competing consumers (per-entity order while scaling), use Pulsar's `Key_Shared` on the subscription and key your messages — see the companion doc §6.

---

## 6. Request / reply

**NServiceBus — this:**

```csharp
// requester (callbacks/Request feature)
var response = await messageSession.Request<QuoteResult>(new GetQuote("PULSAR"));

// responder
public class QuoteHandler : IHandleMessages<GetQuote>
{
    public Task Handle(GetQuote message, IMessageHandlerContext context)
        => context.Reply(new QuoteResult(message.Symbol, 199.95m));
}
```

**Wolverine — becomes that:**

```csharp
// requester — InvokeAsync hides local-vs-remote and awaits the reply (5s default timeout)
var response = await bus.InvokeAsync<QuoteResult>(new GetQuote("PULSAR"));

// responder — just return the response type
public class QuoteHandler
{
    public QuoteResult Handle(GetQuote message)
        => new QuoteResult(message.Symbol, 199.95m);
}
```

Wolverine handles the reply-topic + correlation plumbing you would otherwise build by hand on raw DotPulsar. Override the timeout via `DeliveryOptions`, and target a specific endpoint with `bus.EndpointFor("name").InvokeAsync<QuoteResult>(...)`. (As in NServiceBus, prefer events over synchronous request/reply at scale.)

---

## 7. Immediate (first-level) retries

**NServiceBus — this:**

```csharp
var recoverability = endpointConfiguration.Recoverability();
recoverability.Immediate(i => i.NumberOfRetries(3));
```

**Wolverine — becomes that:**

```csharp
// global, or scope per message type / per endpoint
opts.OnException<TransientException>()
    .RetryTimes(3);

// or with back-off (inline waits, throttling a distressed dependency):
opts.OnException<TransientException>()
    .RetryWithCooldown(50.Milliseconds(), 100.Milliseconds(), 250.Milliseconds());
```

`RetryTimes`/`RetryWithCooldown` retry in-process before escalating, exactly like NServiceBus immediate retries. Policies are chainable (retry inline → then schedule → then dead-letter).

---

## 8. Delayed (second-level) retries

**NServiceBus — this:**

```csharp
recoverability.Delayed(d => d
    .NumberOfRetries(3)
    .TimeIncrease(TimeSpan.FromSeconds(10)));
```

**Wolverine — becomes that, two ways:**

```csharp
// (a) Wolverine policy: move the message out and retry later (frees the listener)
opts.OnException<TransientException>()
    .ScheduleRetry(10.Seconds(), 30.Seconds(), 60.Seconds());
```

```csharp
// (b) Push it onto Pulsar's native RETRY topic ladder, configured on the listener:
opts.ListenToPulsarTopic("persistent://public/default/billing.commands.charge-card")
    .WithSharedSubscriptionType()
    .RetryLetterQueueing(new RetryLetterTopic(
        [TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(60)]));
```

Option (b) is the broker-native version of NServiceBus delayed retries — the back-off ladder lives in Pulsar's retry-letter topic, and exhausted messages flow to the DLQ (§9). `ScheduleRetry` supports additive jitter.

---

## 9. Error queue / dead-letter + replay

**NServiceBus — this:** failed messages go to the `error` queue; ServiceControl ingests it; ServicePulse offers retry.

```csharp
endpointConfiguration.SendFailedMessagesTo("error");
recoverability.Failed(f => f.MoveToErrorQueue("error"));
```

**Wolverine — becomes that:** native Pulsar **dead-letter topic**, configured in one call, plus a policy to send there:

```csharp
opts.ListenToPulsarTopic("persistent://public/default/billing.commands.charge-card")
    .WithSharedSubscriptionType()
    .DeadLetterQueueing(new DeadLetterTopic(DeadLetterTopicMode.Native))   // -> Pulsar DLQ topic
    .RetryLetterQueueing(new RetryLetterTopic(
        [TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30)]));

// and the escalation policy:
opts.OnException<PermanentException>().MoveToErrorQueue();
```

This is the single biggest ergonomic win over hand-rolled DotPulsar: NServiceBus recoverability + error queue collapse into `RetryLetterQueueing(...)` + `DeadLetterQueueing(...)`, backed by real Pulsar topics. **Replay** (the ServicePulse "retry" button): inspect/replay DLQ messages with **CritterWatch** (JasperFx's ops dashboard; read-only free, admin actions licensed) or `pulsar-admin`, mirroring ServiceControl/ServicePulse.

---

## 10. Transactional outbox (exactly-once)

**NServiceBus — this:**

```csharp
endpointConfiguration.EnableOutbox();
var persistence = endpointConfiguration.UsePersistence<SqlPersistence>();
persistence.SqlDialect<SqlDialect.MsSqlServer>();
persistence.ConnectionBuilder(() => new SqlConnection(connectionString));
```

**Wolverine — becomes that:** Wolverine's durability gives you the same transactional inbox/outbox semantics, wired to your DB.

```csharp
// Marten (PostgreSQL):
builder.Services.AddMarten(connectionString)
    .IntegrateWithWolverine();   // registers inbox/outbox tables, durability agent, saga storage

// or EF Core:
builder.Services.AddDbContextWithWolverineIntegration<AppDbContext>(
    o => o.UseSqlServer(connectionString));

builder.UseWolverine(opts =>
{
    opts.Policies.AutoApplyTransactions();  // no need to annotate every handler
    // ...transport config...
});
```

With `AutoApplyTransactions()` (or `[Transactional]` per handler), each handler's DB writes and its cascaded messages commit atomically; outgoing messages dispatch only after the DB transaction succeeds, and the inbox deduplicates redeliveries. This is the direct replacement for the NServiceBus Outbox — and unlike raw DotPulsar (which has **no** transaction API today), you don't have to build it. Saga state uses the same store automatically.

---

## 11. Headers, correlation, causation, tracing

**NServiceBus — this:**

```csharp
// read
var correlationId = context.MessageHeaders[Headers.CorrelationId];
// write
var options = new SendOptions();
options.SetHeader("tenant-id", tenantId);
await context.Send(new ChargeCard(orderId, amount), options);
```

**Wolverine — becomes that:**

```csharp
// read — inject the Envelope (Wolverine sets CorrelationId/causation automatically)
public Task Handle(ChargeCard message, Envelope envelope)
{
    var correlationId = envelope.CorrelationId;
    var causationId   = envelope.ParentId;     // id of the message that caused this one
    var tenant        = envelope.Headers["tenant-id"];
    return Task.CompletedTask;
}

// write — DeliveryOptions carry custom headers
await bus.SendAsync(new ChargeCard(orderId, amount),
    new DeliveryOptions().WithHeader("tenant-id", tenantId));
```

Wolverine populates and **flows correlation and causation automatically** across a message chain (the manual convention you would otherwise encode), maps them onto Pulsar message properties, and emits **OpenTelemetry** spans out of the box — the ServiceInsight analogue, standards-based.

---

## 12. Message priority

No native message priority in Pulsar (unchanged from the companion doc §13). The NServiceBus modeling — separate priority tiers — maps to **separate topics/listeners** in Wolverine with weighted consumption:

```csharp
opts.ListenToPulsarTopic("persistent://public/default/jobs.HIGH").SubscriptionName("jobs-svc");
opts.ListenToPulsarTopic("persistent://public/default/jobs.NORMAL").SubscriptionName("jobs-svc");
// drain HIGH preferentially in your scheduling/consumption strategy
```

This is a re-architecture point, not a code-for-code swap — true whether you use Wolverine or raw DotPulsar.

---

## 13. Schema / message versioning

**NServiceBus — this:** versioning is a serializer concern (tolerant reader, polymorphic message types); no central enforcement.

**Wolverine — becomes that:** Wolverine's Pulsar transport supports **broker-registered JSON and Avro schemas**, so the schema registry enforces compatibility per topic (turning incompatible changes into deploy-time failures). Keep contracts in a shared package and evolve additively (or use Avro/Protobuf for stricter discipline), then set the namespace compatibility policy:

```bash
pulsar-admin namespaces set-schema-compatibility-strategy public/default --compatibility BACKWARD
```

Tolerant-reader discipline (additive-only fields; optional new fields default to null) still applies on the consumer side, exactly as it did in NServiceBus.

---

## 14. Sagas / process managers

This is where Wolverine most clearly beats building on raw DotPulsar — sagas are first-class.

**NServiceBus — this:**

```csharp
public class OrderSaga : Saga<OrderSagaData>,
    IAmStartedByMessages<StartOrder>,
    IHandleMessages<CompleteOrder>,
    IHandleTimeouts<OrderTimeout>
{
    protected override void ConfigureHowToFindSaga(SagaPropertyMapper<OrderSagaData> mapper)
        => mapper.MapSaga(s => s.OrderId)
                 .ToMessage<StartOrder>(m => m.OrderId)
                 .ToMessage<CompleteOrder>(m => m.Id);

    public Task Handle(StartOrder message, IMessageHandlerContext context)
    {
        Data.OrderId = message.OrderId;
        return RequestTimeout<OrderTimeout>(context, TimeSpan.FromMinutes(1));
    }

    public Task Handle(CompleteOrder message, IMessageHandlerContext context)
    {
        MarkAsComplete();
        return Task.CompletedTask;
    }

    public Task Timeout(OrderTimeout state, IMessageHandlerContext context)
    {
        MarkAsComplete(); // timed out
        return Task.CompletedTask;
    }
}
```

**Wolverine — becomes that:**

```csharp
// A timeout message that is automatically scheduled for delivery after a delay
public record OrderTimeout(string Id) : TimeoutMessage(1.Minutes());

public class Order : Saga
{
    public string? Id { get; set; }

    // Start the saga; returning the OrderTimeout schedules it automatically
    public static (Order, OrderTimeout) Start(StartOrder order)
        => (new Order { Id = order.OrderId }, new OrderTimeout(order.OrderId));

    public void Handle(CompleteOrder complete) => MarkCompleted();

    public void Handle(OrderTimeout timeout) => MarkCompleted(); // enforce timeout

    // Optional: what to do if no saga matches an incoming message
    public static void NotFound(CompleteOrder complete, ILogger<Order> logger)
        => logger.LogInformation("No order {Id} found", complete.Id);
}
```

Correlation by id is convention-driven (the saga's `Id`); `RequestTimeout<T>` becomes a returned `TimeoutMessage`; `MarkAsComplete()` becomes `MarkCompleted()`. Saga persistence is whatever you wired in §10 (Marten/EF via `IntegrateWithWolverine`). No timeout manager to configure — `TimeoutMessage` rides Pulsar's native delayed delivery.

---

## 15. Scheduling / delayed messages

**NServiceBus — this:**

```csharp
var options = new SendOptions();
options.DelayDeliveryWith(TimeSpan.FromHours(1));
await context.Send(new ReminderDue(orderId), options);
```

**Wolverine — becomes that:**

```csharp
await bus.ScheduleAsync(new ReminderDue(orderId), 1.Hours());

// or cascade a scheduled message from a handler:
return new ReminderDue(orderId).DelayedFor(1.Hours());
```

Both ride Pulsar's native delayed delivery. The saga `TimeoutMessage` base class (§14) is the idiomatic form for saga timeouts.

---

## 16. Operational visibility

**NServiceBus:** ServiceControl ingests error/audit; ServicePulse shows failed messages + retry; ServiceInsight shows flow.

**Wolverine + Pulsar:**
- **Failed-message inspection & replay** — **CritterWatch** (JasperFx) is the ServicePulse analogue: DLQ inspection and replay, listener/node control. Read-only mode is free; administrative actions are licensed. Plus `pulsar-admin`/StreamNative Console for raw topic/backlog inspection.
- **Tracing & metrics** — Wolverine emits OpenTelemetry traces and metrics (the ServiceInsight analogue), on top of DotPulsar's own client metrics and Pulsar's Prometheus metrics.

---

## 17. Migration checklist & caveats

What carries over almost verbatim:

- Message contracts (your `record`/`class` DTOs) — unchanged; keep them in a shared package.
- Handler bodies — the logic inside `Handle` is the same; you drop the interface and `IMessageHandlerContext`.
- Sagas — same state-machine shape; rename `MarkAsComplete`→`MarkCompleted`, timeouts→`TimeoutMessage`.

What needs deliberate attention:

- **Topology** — translate each endpoint's input queue to a Pulsar topic + subscription, and each `RouteToEndpoint` to a `PublishMessage<T>().ToPulsarTopic(...)`. Decide `Exclusive` vs `Shared`/`Key_Shared` per listener (companion doc §6.1).
- **Recoverability** — re-express `Immediate`/`Delayed`/`error` as `RetryTimes`/`RetryWithCooldown`/`ScheduleRetry` + `RetryLetterQueueing`/`DeadLetterQueueing`.
- **Outbox/persistence** — swap NServiceBus persistence for `IntegrateWithWolverine()` (Marten or EF) and turn on `AutoApplyTransactions()`.
- **Licensing** — Wolverine core (incl. the Pulsar transport) is free MIT; budget for CritterWatch/support only if you want the ops dashboard's admin features.
- **Validate the Pulsar transport for your needs** — it is comparatively young. Spike the items most likely to matter: `Key_Shared` ordered consumers, the retry-letter/DLQ flow end-to-end, schema registration, and saga timeout volume. The DotPulsar pattern repo is useful here to confirm broker-level behavior independently of Wolverine.

The net: most handler and saga code ports with light edits, the transport/recoverability/outbox wiring is rewritten once at the edges, and you delete the hand-rolled retry/DLQ/outbox/correlation code that a raw-DotPulsar approach would have required you to own.

---

### Sources
- Wolverine — Apache Pulsar transport (config, shared subscription, DLQ/retry) — https://wolverinefx.net/guide/messaging/transports/pulsar.html#using-pulsar
- Wolverine Pulsar transport documentation samples (source) — https://github.com/JasperFx/wolverine/blob/main/src/Transports/Pulsar/Wolverine.Pulsar.Tests/DocumentationSamples.cs
- Wolverine — message handlers & cascading messages — https://wolverinefx.net/guide/handlers/ , https://wolverinefx.net/guide/handlers/cascading.html
- Wolverine — sending messages / request-reply (`InvokeAsync`) — https://wolverinefx.net/guide/messaging/message-bus
- Wolverine — error handling policies — https://wolverinefx.net/guide/handlers/error-handling.html
- Wolverine — sagas (Saga, TimeoutMessage) + OrderSaga sample — https://wolverinefx.net/guide/durability/sagas.html , https://github.com/JasperFx/wolverine/blob/main/src/Samples/OrderSagaSample/OrderSaga.cs
- Wolverine — durability / transactional inbox-outbox (Marten & EF Core) — https://wolverinefx.net/guide/durability/
- NServiceBus — transports, recoverability, sagas, outbox — https://docs.particular.net/
