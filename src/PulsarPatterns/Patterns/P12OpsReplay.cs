namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 12 — Operational visibility: replay.
/// The ServiceControl "replay" capability maps to two native mechanisms: Seek (rewind a
/// subscription cursor to a message-id or publish-time) and DLQ->origin republication (Pattern 07).
/// Here we consume a stream, then Seek back to the earliest message and reprocess the whole window.
/// Inspection/dashboards come from pulsar-admin + StreamNative Console (backlog, lag, peek).
/// </summary>
public sealed class P12OpsReplay : IPattern
{
    public string Id => "12";
    public string Title => "Operational visibility: replay via Seek";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("audit.events");

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();
        for (var i = 1; i <= 4; i++)
            await producer.Send(Json.Bytes(new TextMsg($"event-{i}")), ct);
        Console.WriteLine("  Produced 4 events.");

        await using var consumer = client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("audit-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        Console.WriteLine("  First pass:");
        await Consume.TakeAsync(consumer, 4, TimeSpan.FromSeconds(10), async msg =>
        {
            Console.WriteLine($"     <- {Json.Obj<TextMsg>(msg).Text}");
            await consumer.Acknowledge(msg);
            return true;
        }, ct);

        // Replay: rewind the subscription cursor to the start and reprocess.
        await consumer.Seek(MessageId.Earliest);
        Console.WriteLine("  Seek(MessageId.Earliest) -> replaying the same window:");
        await Consume.TakeAsync(consumer, 4, TimeSpan.FromSeconds(10), async msg =>
        {
            Console.WriteLine($"     (replay) <- {Json.Obj<TextMsg>(msg).Text}");
            await consumer.Acknowledge(msg);
            return true;
        }, ct);

        Console.WriteLine("  You can also Seek(publishTimestamp) to replay from a point in time, e.g.:");
        Console.WriteLine("     await consumer.Seek((ulong)DateTimeOffset.UtcNow.AddHours(-1).ToUnixTimeMilliseconds());");
    }
}
