namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 1 — Command routing / point-to-point (NServiceBus Send()).
/// One topic owned by the receiving service; a single named subscription means each
/// command is handled by exactly one consumer instance. "Routing" = topic-naming convention.
/// </summary>
public sealed class P01CommandRouting : IPattern
{
    public string Id => "01";
    public string Title => "Command routing / point-to-point";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("billing.commands.charge-card");

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();

        // "Send" three commands to the billing service.
        for (var i = 1; i <= 3; i++)
        {
            await producer.NewMessage()
                .Property(Headers.MessageType, nameof(ChargeCard))
                .Property(Headers.CorrelationId, Guid.NewGuid().ToString("N"))
                .Send(Json.Bytes(new ChargeCard($"order-{i}", 10m * i)), ct);
        }
        Console.WriteLine("  Sent 3 ChargeCard commands.");

        // The receiving service: ONE shared subscription => point-to-point delivery.
        await using var consumer = client.NewConsumer(Schema.ByteArray)
            .Topic(topic)
            .SubscriptionName("billing-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest)
            .Create();

        await Consume.TakeAsync(consumer, 3, TimeSpan.FromSeconds(10), async msg =>
        {
            var cmd = Json.Obj<ChargeCard>(msg);
            Console.WriteLine($"  billing-svc handled ChargeCard {cmd.OrderId} (${cmd.Amount})");
            await consumer.Acknowledge(msg);
            return true;
        }, ct);
    }
}
