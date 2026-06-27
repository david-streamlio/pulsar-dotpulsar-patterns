using System.Collections.Concurrent;

namespace PulsarPatterns.Patterns;

/// <summary>
/// Pattern 8 — Transactional outbox + inbox (NServiceBus Outbox).
/// The pattern that preserves NServiceBus-grade consistency when a SQL write is involved:
///   (1) In ONE DB transaction, write business state AND insert outbound rows into an outbox table.
///   (2) A relay publishes committed outbox rows to Pulsar and marks them sent.
///   (3) Consumers dedupe on an inbox table keyed by incoming messageId (idempotent redelivery).
/// Here the "DB" is in-memory so the demo runs without extra infra. Pulsar transactions are an
/// alternative for pure message-in/message-out processors (no SQL write) — see README.
/// </summary>
public sealed class P08Outbox : IPattern
{
    public string Id => "08";
    public string Title => "Transactional outbox + inbox dedup";

    // Stand-ins for your SQL store.
    private readonly List<string> _businessState = new();
    private readonly ConcurrentQueue<(string id, byte[] body)> _outbox = new();
    private readonly HashSet<string> _inbox = new();

    public async Task RunAsync(IPulsarClient client, CancellationToken ct)
    {
        var topic = Topics.Of("orders.outbox");

        // --- (1) Handler: business write + outbox insert in one logical DB transaction ---
        BeginDbTransaction(() =>
        {
            _businessState.Add("order-555 placed");
            var msgId = Guid.NewGuid().ToString("N");
            _outbox.Enqueue((msgId, Json.Bytes(new OrderPlaced("order-555", 99m))));
        });
        Console.WriteLine($"  DB committed: state + 1 outbox row (state count={_businessState.Count}).");

        // --- (2) Relay: drain committed outbox rows to Pulsar ---
        await using var producer = client.NewProducer(Schema.ByteArray).Topic(topic).Create();
        while (_outbox.TryDequeue(out var row))
        {
            await producer.NewMessage().Property(Headers.MessageId, row.id).Send(row.body, ct);
            Console.WriteLine($"  Relay published outbox row {row.id[..8]} and marked it sent.");
        }

        // --- (3) Consumer with inbox dedup: deliver the SAME message twice to prove idempotency ---
        await using var consumer = client.NewConsumer(Schema.ByteArray)
            .Topic(topic).SubscriptionName("projection-svc")
            .SubscriptionType(SubscriptionType.Shared)
            .InitialPosition(SubscriptionInitialPosition.Earliest).Create();

        var handled = 0;
        await Consume.TakeAsync(consumer, 1, TimeSpan.FromSeconds(10), async msg =>
        {
            var id = Headers.Get(msg, Headers.MessageId);
            if (!_inbox.Add(id))
            {
                Console.WriteLine($"  Duplicate {id[..8]} -> skipped by inbox dedup.");
                await consumer.Acknowledge(msg);
                return true;
            }
            handled++;
            Console.WriteLine($"  Projected {Json.Obj<OrderPlaced>(msg).OrderId} (inbox now has {_inbox.Count}).");
            await consumer.Acknowledge(msg);
            return true;
        }, ct);

        // Simulate a redelivery of an already-processed messageId.
        var dupId = _inbox.First();
        Console.WriteLine("  Simulating redelivery of an already-processed message...");
        if (!_inbox.Add(dupId)) Console.WriteLine($"  Duplicate {dupId[..8]} -> skipped (idempotent). handled={handled}");
    }

    private static void BeginDbTransaction(Action work) => work(); // commit-or-throw stand-in
}
