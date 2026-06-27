namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 9 — Headers, correlation, causation, tracing.
/// Pulsar messages carry an arbitrary string->string Properties map plus first-class Key/EventTime
/// and broker-assigned MessageId/PublishTime. Correlation/causation/conversation are conventions
/// you stamp yourself. Causation of an outgoing message = the messageId that caused it.
/// Tracing: propagate W3C 'traceparent' to continue spans across services (DotPulsar emits OTel).
/// </summary>
public sealed class P09Headers : IPattern
{
    public string Id => "09";
    public string Title => "Headers / correlation / causation / tracing";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var hop1 = Topics.Of("flow.order-placed");
        var hop2 = Topics.Of("flow.invoice-requested");

        var conversationId = Guid.NewGuid().ToString("N");
        var rootMessageId = Guid.NewGuid().ToString("N");

        await using var p1 = client.NewProducer(Schema.ByteArray).Topic(hop1).Create();
        await p1.NewMessage()
            .Property(Headers.MessageId, rootMessageId)
            .Property(Headers.CorrelationId, conversationId)
            .Property(Headers.ConversationId, conversationId)
            .Property(Headers.OriginatingService, "orders-svc")
            .Property(Headers.TraceParent, $"00-{conversationId}-{rootMessageId[..16]}-01")
            .EventTime((ulong)DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
            .Send(Json.Bytes(new OrderPlaced("order-777", 30m)), ct);
        Console.WriteLine($"  Hop 1 published OrderPlaced (messageId={rootMessageId[..8]}).");

        // Service B consumes hop 1 and emits hop 2, flowing causation = the incoming messageId.
        await using var c1 = client.NewConsumer(Schema.ByteArray)
            .Topic(hop1).SubscriptionName("billing-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();
        await using var p2 = client.NewProducer(Schema.ByteArray).Topic(hop2).Create();

        await Consume.TakeAsync(c1, 1, TimeSpan.FromSeconds(10), async msg =>
        {
            Console.WriteLine($"  Hop 2 received: correlationId={Headers.Get(msg, Headers.CorrelationId)[..8]} " +
                              $"traceparent={Headers.Get(msg, Headers.TraceParent)}");
            var newId = Guid.NewGuid().ToString("N");
            await p2.NewMessage()
                .Property(Headers.MessageId, newId)
                .Property(Headers.CorrelationId, Headers.Get(msg, Headers.CorrelationId))   // preserved
                .Property(Headers.CausationId, Headers.Get(msg, Headers.MessageId))          // what caused this
                .Property(Headers.ConversationId, Headers.Get(msg, Headers.ConversationId))
                .Property(Headers.OriginatingService, "billing-svc")
                .Send(Json.Bytes(new TextMsg("InvoiceRequested")), ct);
            await c1.Acknowledge(msg);
            Console.WriteLine($"  Emitted InvoiceRequested (messageId={newId[..8]}, causationId={Headers.Get(msg, Headers.MessageId)[..8]}).");
            return true;
        }, ct);

        // Inspect the resulting causation chain.
        await using var c2 = client.NewConsumer(Schema.ByteArray)
            .Topic(hop2).SubscriptionName("audit")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await Consume.TakeAsync(c2, 1, TimeSpan.FromSeconds(10), async msg =>
        {
            Console.WriteLine("  Audit view of hop-2 message:");
            Console.WriteLine($"     conversationId = {Headers.Get(msg, Headers.ConversationId)[..8]}");
            Console.WriteLine($"     causationId    = {Headers.Get(msg, Headers.CausationId)[..8]} (== hop-1 messageId)");
            await c2.Acknowledge(msg);
            return true;
        }, ct);
    }
}
