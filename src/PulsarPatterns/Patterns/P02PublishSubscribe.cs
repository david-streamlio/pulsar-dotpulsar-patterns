namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 2 — Publish/Subscribe events (NServiceBus Publish()).
/// One topic, several INDEPENDENT subscriptions. Every subscriber gets its own copy of the
/// stream with its own cursor. Adding/removing a subscriber never touches the publisher.
/// </summary>
public sealed class P02PublishSubscribe : IPattern
{
    public string Id => "02";
    public string Title => "Publish / subscribe events";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("orders.events.order-placed");

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();

        // Two distinct services subscribe with DIFFERENT subscription names. The subscription
        // NAME makes each subscriber independent; Exclusive is the idiomatic TYPE for pub/sub
        // (one durable cursor per subscriber). A subscriber only switches to Shared/Key_Shared
        // when IT needs to scale across instances -> that's Pattern 3 (competing consumers).
        await using var shipping = client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("shipping-svc")
            .SubscriptionType(SubscriptionType.Exclusive)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await using var analytics = client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("analytics-svc")
            .SubscriptionType(SubscriptionType.Exclusive)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        for (var i = 1; i <= 2; i++)
        {
            await producer.NewMessage()
                .Property(Headers.MessageType, nameof(OrderPlaced))
                .Key($"order-{i}")
                .Send(Json.Bytes(new OrderPlaced($"order-{i}", 42m)), ct);
        }
        Console.WriteLine("  Published 2 OrderPlaced events.");

        // BOTH subscribers receive ALL events independently.
        var s = Consume.TakeAsync(shipping, 2, TimeSpan.FromSeconds(10), async m =>
        {
            Console.WriteLine($"  shipping-svc  <- {Json.Obj<OrderPlaced>(m).OrderId}");
            await shipping.Acknowledge(m); return true;
        }, ct);

        var a = Consume.TakeAsync(analytics, 2, TimeSpan.FromSeconds(10), async m =>
        {
            Console.WriteLine($"  analytics-svc <- {Json.Obj<OrderPlaced>(m).OrderId}");
            await analytics.Acknowledge(m); return true;
        }, ct);

        await Task.WhenAll(s, a);
    }
}
