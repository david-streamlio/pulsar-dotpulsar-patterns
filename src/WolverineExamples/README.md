# Wolverine on Pulsar — examples

Companion to the native-DotPulsar examples in `../PulsarPatterns`. These show the **same
patterns** expressed with [Wolverine](https://wolverinefx.net) and its native Apache Pulsar
transport ([`WolverineFx.Pulsar`](https://wolverinefx.net/guide/messaging/transports/pulsar.html#using-pulsar)), i.e. the framework-based path (Option 1 in the migration
options doc). See `../../docs/NServiceBus-to-Wolverine-Migration-Guide.md` for the full
pattern-by-pattern "this becomes that" mapping.

## "Hosted" means in-process — and self-hosted

Wolverine is a **library**, not a service you buy or a server you stand up. It runs inside the
.NET Generic Host (`Host.CreateApplicationBuilder` / `IHost`) *in your own application process*
as a background message-processing runtime. There is no "Wolverine cloud" — it is always
self-hosted. The broker is Pulsar; Wolverine is a client of it, exactly like the DotPulsar
examples (it is built on DotPulsar under the hood).

## Requirements

- **.NET 9 SDK** (WolverineFx.Pulsar 6.x targets net9.0/net10.0 — it does **not** support .NET 8)
- A running Pulsar broker — reuse the repo's `docker compose up -d`

## Run

```bash
docker compose up -d                       # from the repo root — starts Pulsar
dotnet run --project src/WolverineExamples  # builds + runs the hosted worker
```

You'll see the `DemoPublisher` send an `OrderPlaced` event and a `ChargeCard` command, which
round-trip through Pulsar and are picked up by the `FulfilmentHandlers` / `BillingHandlers`.
Point at another broker with `PULSAR_SERVICE_URL=pulsar+ssl://host:6651`.

## What each file shows

| File | Patterns |
|------|----------|
| `Program.cs` | Host + transport config, command routing (1), pub/sub (2), competing consumers (3), retry-letter + DLQ (6/7), recoverability policies (5/8) |
| `Handlers.cs` | Plain `Handle` methods (vs NServiceBus `IHandleMessages<T>`) |
| `OrderSaga.cs` | Saga / process manager (14) — reference; needs a saga store to run |
| `Messages.cs` | Contracts + `TimeoutMessage` (saga timeouts / scheduling) |

## Enabling the saga + transactional outbox

The saga and the transactional outbox/inbox need a persistence store. Add Marten (Postgres) or
EF Core, then uncomment the saga wiring in `Program.cs`:

```csharp
builder.Services.AddMarten(connectionString).IntegrateWithWolverine();
// then in UseWolverine:
opts.Policies.AutoApplyTransactions();
```

`IntegrateWithWolverine()` registers the inbox/outbox tables, the durability agent, and makes
Marten the saga store. This is the direct replacement for NServiceBus `EnableOutbox()` + persistence.

## Where this runs in a StreamNative BYOC deployment

With BYOC, the Pulsar **data plane** (brokers/bookies) runs in *your* cloud account/VPC, while
StreamNative's **control plane** manages it remotely as SaaS — your message data never leaves
your account. This Wolverine app is just one of **your application workloads**: deploy it in the
**application tier** of that same account/VPC/region (k8s pods, ECS tasks, VMs, …), connecting to
the BYOC broker service URL over `pulsar+ssl://` with token/OAuth. It is **not** deployed into the
Pulsar cluster or the control plane — it sits alongside as a client. Co-locating it with the
brokers keeps latency low and traffic in-VPC. If you enable the transactional outbox, that
database also lives in your account, so saga/outbox state stays with your app and data plane.
