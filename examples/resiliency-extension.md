# Using `DotPulsar.Extensions.Resiliency` for DLQ / retry-letter + Polly

The core patterns repo implements dead-letter and retry-letter routing by hand (see `P06`/`P07`)
to stay dependency-light. If you'd rather not own that code, the community package
[`DotPulsar.Extensions.Resiliency`](https://github.com/smbecker/dotpulsar-extensions) provides it.

This example lives outside the compiled project on purpose: the package is pre-1.0 (0.6.0), so we
don't want it on the main project's required build path. To try it, add the package and drop the
snippet into a pattern class.

```bash
dotnet add src/PulsarPatterns package DotPulsar.Extensions.Resiliency
```

(Requires DotPulsar ≥ 5.2.2 and Polly ≥ 8.6.6 — both satisfied by this repo.)

## Dead-letter + retry-letter

```csharp
using DotPulsar.Extensions.Resiliency;

// The policy owns the DLQ + RETRY producers (pass builders; it creates them internally).
await using var dlq = new DeadLetterPolicy(
    client.NewProducer().Topic("persistent://public/default/orders.fulfil-DLQ"),
    client.NewProducer().Topic("persistent://public/default/orders.fulfil-RETRY"));

await using var consumer = client.NewConsumer(Schema.ByteArray)
    .Topic("persistent://public/default/orders.fulfil")
    .SubscriptionName("fulfil-svc")
    .SubscriptionType(SubscriptionType.Shared)
    .InitialPosition(SubscriptionInitialPosition.Earliest)
    .Create();

await foreach (var message in consumer.Messages(ct))
{
    try
    {
        // ... your handler ...
        await consumer.Acknowledge(message);
    }
    catch (Exception)
    {
        // Push to the RETRY topic; promoted to the DLQ once attempts are exhausted.
        await dlq.ReconsumeLater(message);
        await consumer.Acknowledge(message);
    }
}
```

You still run a consumer over the `-RETRY` topic and re-submit failures to the same
`DeadLetterPolicy`. This replaces the hand-rolled escalation in `P06DelayedRetries.cs` /
`P07DeadLetter.cs`.

## Polly resilient producer (transient send retries)

```csharp
using DotPulsar.Extensions.Resiliency;

await using var producer = client.NewProducer(Schema.String)
    .Topic("persistent://public/default/orders.fulfil")
    .CreateResilient(pipeline =>
    {
        pipeline.AddResilientProducerDefaults(configureRetry: options =>
        {
            options.MaxRetryAttempts = 3;
        });
    });
```

## Why it's optional here

`ReconsumeLater` is also the current practical substitute for the not-yet-released core
`NegativeAcknowledge(delay)` (tracked in dotpulsar issues #45/#46): instead of holding a negatively
acked message in a client-side tracker, it pushes the message to a retry/DLQ topic. Different
mechanism, same goal. See **Appendix B** of [`../docs/NServiceBus-to-Pulsar-DotPulsar-Mapping.md`](../docs/NServiceBus-to-Pulsar-DotPulsar-Mapping.md) for the full gap analysis.
