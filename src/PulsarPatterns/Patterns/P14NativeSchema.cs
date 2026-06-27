namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 14 (bonus) — Native schema registry, NOT manual JSON-over-bytes.
///
/// The other patterns serialize with System.Text.Json over Schema.ByteArray for portability. Core
/// DotPulsar also has first-class, broker-registered schemas (which CLOSES the "Avro limited" gap):
///   - JSON      since 5.2.0 (System.Text.Json); empty-schema bug fixed in 5.2.2
///   - Protobuf  since 5.2.0 (Google.Protobuf)
///   - Avro      since 4.2.0 (Apache.Avro: ISpecificRecord and GenericRecord)
///
/// With a typed schema the BROKER registers it for the topic and enforces the compatibility policy
/// (BACKWARD/FORWARD/FULL/..) at producer connect time. Configure it with pulsar-admin, e.g.:
///   pulsar-admin namespaces set-schema-compatibility-strategy public/default --compatibility BACKWARD
///
/// For Avro instead of JSON: client.NewProducer(Schema.Avro&lt;MyRecord&gt;()) with an Avro
/// ISpecificRecord (or Avro.Generic.GenericRecord for code-gen-free evolution).
/// </summary>
public sealed class P14NativeSchema : IPattern
{
    public string Id => "14";
    public string Title => "Native schema registry (JSON/Avro/Protobuf)";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("catalog.events.order-placed-typed");

        // Typed producer: the OrderPlacedV2 schema is registered with the broker for this topic.
        await using var producer = client.NewProducer(Schema.Json<OrderPlacedV2>())
            .Topic(topic).Create();

        await producer.Send(new OrderPlacedV2("order-1", 10m, "USD"), ct);
        await producer.Send(new OrderPlacedV2("order-2", 20m), ct); // Currency omitted -> null
        Console.WriteLine("  Produced 2 schema-validated OrderPlacedV2 messages.");

        // Typed consumer: yields IMessage<OrderPlacedV2>, so message.Value() returns the POCO.
        await using var consumer = client.NewConsumer(Schema.Json<OrderPlacedV2>())
            .Topic(topic).SubscriptionName("catalog-svc")
            .SubscriptionType(SubscriptionType.Exclusive)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        // A typed-schema consumer can't use the byte[]-typed Consume.TakeAsync helper that the
        // other patterns share (Infra.cs), so it uses its own bounded, time-limited loop.
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        var seen = 0;
        try
        {
            await foreach (var msg in consumer.Messages(cts.Token))
            {
                OrderPlacedV2 evt = msg.Value(); // strongly typed; no manual deserialization
                Console.WriteLine($"  typed read: {evt.OrderId} amount={evt.Amount} currency={evt.Currency ?? "(none)"}");
                await consumer.Acknowledge(msg);
                if (++seen >= 2) break;
            }
        }
        catch (OperationCanceledException) { }

        Console.WriteLine("  A producer attempting an INCOMPATIBLE schema would be rejected at connect time.");
    }
}
