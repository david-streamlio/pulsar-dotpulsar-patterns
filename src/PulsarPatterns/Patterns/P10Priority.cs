namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 10 — Message priority.
/// Pulsar has NO message-level priority (consumer priorityLevel is about which consumer the broker
/// prefers, not backlog reordering). The idiomatic model is separate topics per priority tier with
/// weighted consumption: drain HIGH first, fall back to NORMAL only when HIGH is briefly empty.
/// </summary>
public sealed class P10Priority : IPattern
{
    public string Id => "10";
    public string Title => "Message priority (modeled with topics)";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var high = Topics.Of("jobs.HIGH");
        var normal = Topics.Of("jobs.NORMAL");

        await using var hp = client.NewProducer(Schema.ByteArray).Topic(high).Create();
        await using var np = client.NewProducer(Schema.ByteArray).Topic(normal).Create();

        // Interleave: 3 normal jobs, then 2 high jobs arrive afterward.
        for (var i = 1; i <= 3; i++) await np.Send(Json.Bytes(new TextMsg($"normal-{i}")), ct);
        for (var i = 1; i <= 2; i++) await hp.Send(Json.Bytes(new TextMsg($"HIGH-{i}")), ct);
        Console.WriteLine("  Produced 3 normal + 2 high jobs.");

        await using var hc = client.NewConsumer(Schema.ByteArray)
            .Topic(high).SubscriptionName("jobs-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();
        await using var nc = client.NewConsumer(Schema.ByteArray)
            .Topic(normal).SubscriptionName("jobs-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        // Weighted scheduler: always try HIGH first; only pull NORMAL when HIGH yields nothing.
        var processed = 0;
        var deadline = DateTime.UtcNow.AddSeconds(12);
        while (processed < 5 && DateTime.UtcNow < deadline && !ct.IsCancellationRequested)
        {
            if (await TryOne(hc, "HIGH ", ct)) { processed++; continue; }   // prefer high
            if (await TryOne(nc, "normal", ct)) { processed++; continue; }
            await Task.Delay(100, ct);
        }
        Console.WriteLine("  Observe: HIGH jobs are drained before normal ones.");
    }

    private static async Task<bool> TryOne(IConsumer<byte[]> consumer, string tier, CancellationToken ct)
    {
        using var poll = CancellationTokenSource.CreateLinkedTokenSource(ct);
        poll.CancelAfter(TimeSpan.FromMilliseconds(400));
        try
        {
            await foreach (var msg in consumer.Messages(poll.Token))
            {
                Console.WriteLine($"  [{tier}] {Json.Obj<TextMsg>(msg).Text}");
                await consumer.Acknowledge(msg);
                return true;
            }
        }
        catch (OperationCanceledException) { }
        return false;
    }
}
