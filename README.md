# Pulsar / DotPulsar Pattern Examples

Runnable .NET 8 examples (run on .NET 8, 9, or 10 via roll-forward) that implement each NServiceBus/RabbitMQ pattern natively on Apache Pulsar
using the official [DotPulsar](https://github.com/apache/pulsar-dotpulsar) client (v5.3.0). Companion
to the *NServiceBus → Pulsar (DotPulsar) Pattern Mapping* reference doc.

Each pattern is a small, self-contained program that **produces and consumes against a live broker
and prints what happens**, so you can read the code, run it, and watch the behavior.

<p align="center">
  <img src="docs/run-output.png" alt="Output of ./run.sh all — all 12 patterns producing and consuming against a live Pulsar broker" width="760">
</p>

> Output of `./run.sh all` — every pattern running against a live standalone broker.

---

## Option A — Docker only (recommended; no .NET install needed)

You do **not** need .NET installed, and there is **no license to buy** — the .NET SDK is free
and open source, and Microsoft publishes free official SDK images. All you need is Docker
(Docker Desktop on macOS works on both Apple Silicon and Intel).

```bash
# 1. Start the broker
docker compose up -d
docker compose ps            # wait until 'pulsar' is healthy (≈20-40s first boot)

# 2. Build + run a pattern in a container (first run builds the image)
docker compose run --rm app list
docker compose run --rm app 02
docker compose run --rm app all
```

The `app` container shares the broker's network namespace, so it just works against the
standalone broker with no extra wiring.

## Option B — Local .NET SDK

If you'd rather run on the host, install the free SDK (`brew install dotnet` or
[dotnet.microsoft.com/download](https://dotnet.microsoft.com/download)), then:

```bash
docker compose up -d                                   # broker only
dotnet run --project src/PulsarPatterns -- 06          # or:  ./run.sh 06
```

## Pointing at another broker (e.g. StreamNative Cloud)

```bash
PULSAR_SERVICE_URL=pulsar+ssl://your-cluster:6651 dotnet run --project src/PulsarPatterns -- 01
```

(For token auth, uncomment the `.Authentication(...)` line in `Program.cs`.)

---

## The patterns

| Id | Pattern | NServiceBus analogue | Key Pulsar mechanism |
|----|---------|----------------------|----------------------|
| 01 | Command routing / point-to-point | `Send<T>()` | Topic + single shared subscription |
| 02 | Publish / subscribe | `Publish<T>()` | Topic + N independent subscriptions |
| 03 | Competing consumers | Scaled-out endpoint | `Shared` / `Key_Shared` subscription |
| 04 | Request / reply | `Request`/`Reply` | Reply topic + `correlationId` |
| 05 | Immediate retries | First-level retries | In-process retry before ack |
| 06 | Delayed retries | Second-level retries | `DeliverAt` + retry-letter topic |
| 07 | Dead-letter | Error queue | DLQ topic + inspect + replay |
| 08 | Transactional outbox | Outbox | DB outbox + relay + inbox dedup |
| 09 | Headers / correlation / causation | Message headers | `Properties` map + OTel `traceparent` |
| 10 | Message priority | Priority | Separate topics + weighted consumption |
| 11 | Schema / versioning | Tolerant serializers | Schema Registry + tolerant reader |
| 12 | Operational replay | ServiceControl replay | `Seek` + DLQ→origin republish |
| 14 | Native schema (bonus) | Tolerant serializers | Broker-registered `Schema.Json<T>()` / Avro / Protobuf |

Each run uses **fresh topics** (suffixed with a per-process timestamp), so repeated runs never
replay a previous run's backlog.

---

## Notes, caveats, and the real lift

These examples are intentionally dependency-light (DotPulsar only) so they compile and run with no
extra setup. A few deliberate simplifications correspond to the genuine engineering work in a real
migration:

- **Immediate retries (05)** use a hand-rolled loop; in production use **Polly**.
- **Delayed retries / DLQ (06, 07)** implement the retry-letter + dead-letter routing **by hand**,
  because *core* DotPulsar does not auto-wire the Java client's `DeadLetterPolicy`/`reconsumeLater`.
  The community package **`DotPulsar.Extensions.Resiliency`** wraps this if you prefer (see the
  commented `PackageReference` in the `.csproj`).
- **Outbox (08)** uses an in-memory stand-in for your SQL store. The pattern (business write +
  outbox insert in one DB transaction → relay → inbox dedup on consume) is what preserves
  NServiceBus-grade consistency. **Pulsar transactions** are the alternative for *pure*
  message-in/message-out processors with no SQL write — they make produce+ack atomic across topics
  but do **not** span your database. Enable them with broker config
  `transactionCoordinatorEnabled=true` and `client.NewTransaction()`.
- **Schema (11)** demonstrates the application-level tolerant reader. The broker-level half is
  Pulsar's **Schema Registry** with an enforced compatibility policy — see the header comment in
  `P11Schema.cs` for native `Schema.Json<T>()` usage and the `pulsar-admin` compatibility command.
- **Sagas / process managers** are **not** included: there is no Pulsar-native equivalent. Plan to
  build them on delayed delivery + a state store, or adopt a framework (e.g. MassTransit) that
  provides them. This is one of the larger lifts and is called out in the reference doc.

## Inspecting topics with pulsar-admin

```bash
# what got created during a run
docker exec pulsar-standalone bin/pulsar-admin topics list public/default

# peek at messages on a DLQ topic
docker exec pulsar-standalone bin/pulsar-admin topics peek-messages \
  persistent://public/default/<topic>-DLQ-<run> -s dlq-inspector -n 5

# backlog / subscription stats (your "stuck messages" signal)
docker exec pulsar-standalone bin/pulsar-admin topics stats persistent://public/default/<topic>
```

## Documentation

In-depth reference docs live in [`docs/`](docs/):

- **[NServiceBus → Pulsar (DotPulsar) pattern mapping](docs/NServiceBus-to-Pulsar-DotPulsar-Mapping.md)** — the 14-pattern reference these examples implement (includes a DotPulsar client gap analysis in Appendix B).
- **[NServiceBus → Wolverine migration guide](docs/NServiceBus-to-Wolverine-Migration-Guide.md)** — code-level “this becomes that” mapping for adopting Wolverine’s native Pulsar transport.

Two example sets live under `src/`: **`PulsarPatterns/`** (native DotPulsar) and **`WolverineExamples/`** (the same patterns on [Wolverine](https://wolverinefx.net)'s native Pulsar transport).

See also [`examples/resiliency-extension.md`](examples/resiliency-extension.md) for DLQ/retry via `DotPulsar.Extensions.Resiliency`.

## Project layout

```
pulsar-dotpulsar-patterns/
├── docker-compose.yml            # standalone Pulsar + containerized .NET runner
├── Dockerfile                    # builds the examples on the official .NET 8 SDK image
├── run.sh
└── src/PulsarPatterns/
    ├── PulsarPatterns.csproj      # DotPulsar 5.3.0, net8.0 (runs on 8/9/10)
    ├── Program.cs                 # CLI dispatcher
    ├── Contracts/Messages.cs      # message/event POCOs
    ├── Infrastructure/Infra.cs    # topic naming, JSON, consume helper, header keys
    └── Patterns/
        ├── IPattern.cs
        ├── P01CommandRouting.cs   ... P12OpsReplay.cs
```

## Cleanup

```bash
docker compose down -v
```
