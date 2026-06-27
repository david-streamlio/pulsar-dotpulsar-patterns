namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 11 — Schema transformation / versioning.
/// This demo shows a tolerant reader: a V2 producer adds an optional field; a V1 consumer ignores
/// it, and a V2 consumer tolerates its absence in older messages. That is the application-level
/// half of versioning.
///
/// The BROKER half is Pulsar's built-in Schema Registry: register a typed schema per topic and the
/// broker ENFORCES a compatibility policy (BACKWARD/FORWARD/FULL/..) at producer connect time, so
/// incompatible changes fail at deploy instead of at 3am. DotPulsar exposes native JSON/Protobuf
/// schemas (Avro support is newer/limited). Native usage looks like:
///
///     using var producer = client.NewProducer(Schema.Json&lt;OrderPlacedV2&gt;()).Topic(t).Create();
///     await producer.Send(new OrderPlacedV2("o-1", 10m, "USD"));
///
/// Configure compatibility per topic with pulsar-admin:
///     pulsar-admin namespaces set-schema-compatibility-strategy public/default --compatibility BACKWARD
/// </summary>
public sealed class P11Schema : IPattern
{
    public string Id => "11";
    public string Title => "Schema / message versioning (tolerant reader)";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("catalog.events.order-placed");

        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();

        // A V1 producer and a V2 producer (V2 adds an optional Currency) write to the same topic.
        await producer.NewMessage().Property("schemaVersion", "1")
            .Send(Json.Bytes(new OrderPlacedV1("order-v1", 10m)), ct);
        await producer.NewMessage().Property("schemaVersion", "2")
            .Send(Json.Bytes(new OrderPlacedV2("order-v2", 20m, "USD")), ct);
        Console.WriteLine("  Produced one V1 and one V2 message.");

        // A V2 consumer reads BOTH: V1 messages simply have Currency == null.
        await using var consumer = client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("catalog-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await Consume.TakeAsync(consumer, 2, TimeSpan.FromSeconds(10), async msg =>
        {
            var v2 = Json.Obj<OrderPlacedV2>(msg); // tolerant reader handles both shapes
            Console.WriteLine($"  read v{Headers.Get(msg, "schemaVersion")}: {v2.OrderId} " +
                              $"amount={v2.Amount} currency={v2.Currency ?? "(absent)"}");
            await consumer.Acknowledge(msg);
            return true;
        }, ct);
    }
}
