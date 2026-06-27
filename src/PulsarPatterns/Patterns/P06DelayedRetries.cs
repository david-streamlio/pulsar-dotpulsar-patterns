namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 6 — Delayed retries / scheduled redelivery (NServiceBus second-level retries).
/// On failure, republish to a RETRY topic with an increasing DeliverAt back-off and a retryCount.
/// We consume the main topic AND the retry topic (here: two consumers polled in a loop) and, after
/// max attempts, route to the dead-letter topic (Pattern 07). The broker holds delayed messages
/// until their scheduled time, so the retry consumer simply won't see them until then.
/// </summary>
public sealed class P06DelayedRetries : IPattern
{
    public string Id => "06";
    public string Title => "Delayed retries / scheduled redelivery";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var main = Topics.Of("orders.commands.fulfil");
        var retry = main + "-RETRY";
        var dlq = main + "-DLQ";

        await using var mainProducer = client.NewProducer(Schema.ByteArray).Topic(main).Create();
        await using var retryProducer = client.NewProducer(Schema.ByteArray).Topic(retry).Create();
        await using var dlqProducer = client.NewProducer(Schema.ByteArray).Topic(dlq).Create();

        await mainProducer.Send(Json.Bytes(new ChargeCard("retry-order", 25m)), ct);
        Console.WriteLine("  Sent 1 command that always fails (to show the back-off ladder).");

        IConsumer<byte[]> Sub(string topic) => client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("fulfil-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await using var mainConsumer = Sub(main);
        await using var retryConsumer = Sub(retry);

        const int maxAttempts = 3;
        var deadline = DateTime.UtcNow.AddSeconds(25);

        async Task<bool> ProcessOne(IConsumer<byte[]> consumer)
        {
            using var poll = CancellationTokenSource.CreateLinkedTokenSource(ct);
            poll.CancelAfter(TimeSpan.FromMilliseconds(500));
            try
            {
                await foreach (var msg in consumer.Messages(poll.Token))
                {
                    var attempt = int.TryParse(Headers.Get(msg, Headers.RetryCount), out var n) ? n : 0;
                    var next = attempt + 1;
                    Console.WriteLine($"  [{DateTime.UtcNow:HH:mm:ss}] processing attempt {next}... fails");

                    if (next >= maxAttempts)
                    {
                        await dlqProducer.NewMessage()
                            .Property("originalTopic", main)
                            .Property("exception", "PermanentError")
                            .Send(msg.Value(), ct);
                        Console.WriteLine("  Max attempts reached -> routed to DLQ.");
                        await consumer.Acknowledge(msg);
                        return true; // signal completion
                    }

                    var delay = next switch
                    {
                        1 => TimeSpan.FromSeconds(2),
                        2 => TimeSpan.FromSeconds(4),
                        _ => TimeSpan.FromSeconds(8)
                    };
                    await retryProducer.NewMessage()
                        .Property(Headers.RetryCount, next.ToString())
                        // Absolute Unix-ms timestamp: the broker delivers this only after the delay.
                        .DeliverAt(DateTimeOffset.UtcNow.Add(delay).ToUnixTimeMilliseconds())
                        .Send(msg.Value(), ct);
                    Console.WriteLine($"  Scheduled retry #{next} in {delay.TotalSeconds}s.");
                    await consumer.Acknowledge(msg);
                    return false;
                }
            }
            catch (OperationCanceledException) { }
            return false;
        }

        var done = false;
        while (!done && DateTime.UtcNow < deadline && !ct.IsCancellationRequested)
        {
            done = await ProcessOne(mainConsumer);
            if (done) break;
            done = await ProcessOne(retryConsumer);
        }

        Console.WriteLine(done
            ? "  Flow complete (immediate -> delayed retries -> DLQ)."
            : "  Timed out before reaching DLQ.");
    }
}
