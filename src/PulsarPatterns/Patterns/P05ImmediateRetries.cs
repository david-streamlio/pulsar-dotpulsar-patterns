namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 5 — Immediate (first-level) retries.
/// No framework recoverability: retry the handler in-process before acknowledging. Here we use a
/// tiny hand-rolled back-off loop; in production prefer Polly. Critically: do NOT ack until the
/// handler succeeds or you escalate, so a crash mid-processing still allows redelivery.
/// </summary>
public sealed class P05ImmediateRetries : IPattern
{
    public string Id => "05";
    public string Title => "Immediate (first-level) retries";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("payments.commands");

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();
        await producer.Send(Json.Bytes(new ChargeCard("flaky-order", 50m)), ct);
        Console.WriteLine("  Sent 1 command that fails twice then succeeds.");

        await using var consumer = client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("payments-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        var attemptsSeen = 0;

        await Consume.TakeAsync(consumer, 1, TimeSpan.FromSeconds(15), async msg =>
        {
            var cmd = Json.Obj<ChargeCard>(msg);
            const int maxImmediate = 3;
            for (var attempt = 1; attempt <= maxImmediate; attempt++)
            {
                try
                {
                    attemptsSeen = attempt;
                    Handle(cmd, attempt);                 // throws on attempts 1 and 2
                    await consumer.Acknowledge(msg);      // success -> ack
                    Console.WriteLine($"  Succeeded on in-process attempt {attempt}; acked.");
                    return true;
                }
                catch (Exception ex) when (attempt < maxImmediate)
                {
                    Console.WriteLine($"  attempt {attempt} failed ({ex.Message}); retrying...");
                    await Task.Delay(TimeSpan.FromMilliseconds(150 * attempt), ct);
                }
            }
            // Exhausted immediate retries -> escalate (see Pattern 06/07) then ack the original.
            Console.WriteLine("  Immediate retries exhausted -> would escalate to delayed retry / DLQ.");
            await consumer.Acknowledge(msg);
            return true;
        }, ct);

        Console.WriteLine($"  (handler was invoked {attemptsSeen} time(s))");
    }

    private static void Handle(ChargeCard cmd, int attempt)
    {
        if (attempt < 3) throw new InvalidOperationException("transient downstream error");
        // success path
    }
}
