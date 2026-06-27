namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 7 — Error queues / dead-letter topics (NServiceBus error queue + ServiceControl).
/// Core DotPulsar does NOT auto-wire the Java client's DeadLetterPolicy, so we route to a DLQ
/// topic by hand, preserving diagnostic headers. DLQ topics are ordinary durable topics: inspect
/// them via pulsar-admin / StreamNative Console, and "replay" by republishing onto the origin.
/// </summary>
public sealed class P07DeadLetter : IPattern
{
    public string Id => "07";
    public string Title => "Dead-letter topic (inspect + replay)";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var main = Topics.Of("notifications.send");
        var dlq = main + "-DLQ";

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(main).Create();
        await using var dlqProducer = client.NewProducer(Schema.ByteArray).Topic(dlq).Create();

        await producer.NewMessage()
            .Property(Headers.CorrelationId, "corr-123")
            .Send(Json.Bytes(new TextMsg("poison")), ct);
        Console.WriteLine("  Sent 1 poison message.");

        await using var consumer = client.NewConsumer(Schema.ByteArray)
            .Topic(main).SubscriptionName("notifications-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        // Process -> fails -> route to DLQ with diagnostics.
        await Consume.TakeAsync(consumer, 1, TimeSpan.FromSeconds(10), async msg =>
        {
            try
            {
                throw new InvalidOperationException("cannot render template");
            }
            catch (Exception ex)
            {
                await dlqProducer.NewMessage()
                    .Property("originalTopic", main)
                    .Property(Headers.CorrelationId, Headers.Get(msg, Headers.CorrelationId))
                    .Property("failedAtUtc", DateTime.UtcNow.ToString("O"))
                    .Property("exceptionType", ex.GetType().FullName ?? "")
                    .Property("exceptionMessage", ex.Message)
                    .Property("originalMessageId", msg.MessageId.ToString())
                    .Send(msg.Value(), ct);
                await consumer.Acknowledge(msg);
                Console.WriteLine("  Routed to DLQ with diagnostic headers.");
                return true;
            }
        }, ct);

        // Inspect the DLQ (this is what an internal ops tool / StreamNative Console would show).
        await using var dlqConsumer = client.NewConsumer(Schema.ByteArray)
            .Topic(dlq).SubscriptionName("dlq-inspector")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await Consume.TakeAsync(dlqConsumer, 1, TimeSpan.FromSeconds(10), async msg =>
        {
            Console.WriteLine("  DLQ entry:");
            Console.WriteLine($"     correlationId = {Headers.Get(msg, Headers.CorrelationId)}");
            Console.WriteLine($"     exception     = {Headers.Get(msg, "exceptionMessage")}");
            Console.WriteLine($"     body          = {Json.Obj<TextMsg>(msg).Text}");

            // "Retry" button == republish to the original topic.
            await producer.Send(msg.Value(), ct);
            Console.WriteLine("  Replayed DLQ message back onto the origin topic.");
            await dlqConsumer.Acknowledge(msg);
            return true;
        }, ct);
    }
}
