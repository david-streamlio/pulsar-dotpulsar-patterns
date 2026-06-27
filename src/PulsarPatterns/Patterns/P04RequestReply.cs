namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 4 — Request/Reply.
/// Pulsar has no built-in RPC. The requester sends a 'replyTo' topic + correlationId; the
/// responder publishes the answer there; the requester matches on correlationId. The requester
/// owns timeout + reply-topic lifecycle. (Often better re-modeled as events at scale.)
/// </summary>
public sealed class P04RequestReply : IPattern
{
    public string Id => "04";
    public string Title => "Request / reply";

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var requestTopic = Topics.Of("pricing.requests");
        var replyTopic = Topics.Of($"pricing.replies.{Guid.NewGuid():N}");
        var correlationId = Guid.NewGuid().ToString("N");

        // Responder side.
        await using var requests = client.NewConsumer(Schema.ByteArray)
            .Topic(requestTopic).SubscriptionName("pricing-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        var responder = Task.Run(async () =>
        {
            await Consume.TakeAsync(requests, 1, TimeSpan.FromSeconds(10), async msg =>
            {
                var query = Json.Obj<GetQuote>(msg);
                var replyTo = Headers.Get(msg, Headers.ReplyTo);
                await using var rp = client.NewProducer(Schema.ByteArray).Topic(replyTo).Create();
                await rp.NewMessage()
                    .Property(Headers.CorrelationId, Headers.Get(msg, Headers.CorrelationId))
                    .Send(Json.Bytes(new QuoteResult(query.Symbol, 199.95m)), ct);
                await requests.Acknowledge(msg);
                Console.WriteLine($"  pricing-svc answered {query.Symbol}");
                return true;
            }, ct);
        }, ct);

        // Requester side.
        await using var replies = client.NewConsumer(Schema.ByteArray)
            .Topic(replyTopic).SubscriptionName("requester")
            .SubscriptionType(SubscriptionType.Exclusive)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        await using var reqProducer = client.NewProducer(Schema.ByteArray).Topic(requestTopic).Create();
        await reqProducer.NewMessage()
            .Property(Headers.CorrelationId, correlationId)
            .Property(Headers.ReplyTo, replyTopic)
            .Send(Json.Bytes(new GetQuote("PULSAR")), ct);
        Console.WriteLine("  requester sent GetQuote(PULSAR) and is awaiting reply...");

        await Consume.TakeAsync(replies, 1, TimeSpan.FromSeconds(10), async msg =>
        {
            if (Headers.Get(msg, Headers.CorrelationId) != correlationId)
            {
                await replies.Acknowledge(msg);
                return false; // not ours; keep waiting
            }
            var result = Json.Obj<QuoteResult>(msg);
            Console.WriteLine($"  requester got reply: {result.Symbol} = ${result.Price}");
            await replies.Acknowledge(msg);
            return true;
        }, ct);

        await responder;
    }
}
