namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 3 — Competing consumers.
/// Multiple consumers share ONE subscription name. Shared = round-robin load balancing
/// (no ordering). Switch the type to Key_Shared for ordered-per-key competing consumers:
/// all messages with the same key go to the same consumer, in order.
/// </summary>
public sealed class P03CompetingConsumers : IPattern
{
    public string Id => "03";
    public string Title => "Competing consumers (Shared / Key_Shared)";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("work.tasks");
        const int total = 6;

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();
        for (var i = 1; i <= total; i++)
            await producer.NewMessage().Key($"k{i % 3}")
                .Send(Json.Bytes(new TextMsg($"task-{i}")), ct);
        Console.WriteLine($"  Produced {total} tasks.");

        // Two workers on the SAME subscription => they compete for messages.
        IConsumer<byte[]> Make() => client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("workers")
            .SubscriptionType(SubscriptionType.Shared)              // try SubscriptionType.KeyShared
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await using var a = Make();
        await using var b = Make();

        var received = 0;
        var gate = new object();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stop.CancelAfter(TimeSpan.FromSeconds(10));

        async Task Worker(string name, IConsumer<byte[]> con)
        {
            try
            {
                await foreach (var m in con.Messages(stop.Token))
                {
                    await con.Acknowledge(m);
                    Console.WriteLine($"  {name} <- {Json.Obj<TextMsg>(m).Text}");
                    lock (gate) { if (++received >= total) stop.Cancel(); }
                }
            }
            catch (OperationCanceledException) { }
        }

        await Task.WhenAll(Worker("worker-A", a), Worker("worker-B", b));
        Console.WriteLine("  Note: load is split across the two competing workers.");
    }
}
