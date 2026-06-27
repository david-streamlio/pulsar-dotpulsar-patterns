using System.Text.Json;

namespace PulsarPatterns.Infrastructure;

/// <summary>
/// Builds fully-qualified topic names under public/default and suffixes them with a
/// per-process run id, so every execution uses fresh topics and you never replay a
/// previous run's backlog. (In a real system topics are long-lived and named by domain.)
/// </summary>
public static class Topics
{
    public static readonly string Run = DateTime.UtcNow.ToString("HHmmssfff");

    public static string Of(string name) => $"persistent://public/default/{name}-{Run}";
}

/// <summary>JSON body (de)serialization over Schema.ByteArray. See Pattern 11 for native schemas.</summary>
public static class Json
{
    private static readonly JsonSerializerOptions Opts = new(JsonSerializerDefaults.Web)
    {
        // Tolerant reader: ignore unknown members so a V1 consumer can read a V2 message.
        PropertyNameCaseInsensitive = true
    };

    public static byte[] Bytes<T>(T value) => JsonSerializer.SerializeToUtf8Bytes(value, Opts);

    public static T Obj<T>(IMessage<byte[]> msg) => JsonSerializer.Deserialize<T>(msg.Value(), Opts)!;

    public static T Obj<T>(byte[] data) => JsonSerializer.Deserialize<T>(data, Opts)!;
}

/// <summary>Helpers for consuming a bounded number of messages with a wall-clock timeout.</summary>
public static class Consume
{
    /// <summary>
    /// Consume up to <paramref name="count"/> messages or until <paramref name="timeout"/> elapses.
    /// The handler decides what to do (ack, retry, etc.) and returns true if the message should
    /// count toward the target.
    /// </summary>
    public static async Task<int> TakeAsync(
        IConsumer<byte[]> consumer,
        int count,
        TimeSpan timeout,
        Func<IMessage<byte[]>, Task<bool>> handle,
        CancellationToken outer = default)
    {
        var got = 0;
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(outer);
        cts.CancelAfter(timeout);
        try
        {
            await foreach (var msg in consumer.Messages(cts.Token))
            {
                if (await handle(msg)) got++;
                if (got >= count) break;
            }
        }
        catch (OperationCanceledException) { /* timeout or shutdown */ }
        return got;
    }
}

/// <summary>
/// Standard message metadata, mirroring familiar NServiceBus header names. In your shared
/// internal library this would be stamped automatically on Send/Publish and extracted on receive.
/// </summary>
public static class Headers
{
    public const string MessageId = "messageId";
    public const string CorrelationId = "correlationId";
    public const string CausationId = "causationId";
    public const string ConversationId = "conversationId";
    public const string MessageType = "messageType";
    public const string OriginatingService = "originatingService";
    public const string ReplyTo = "replyTo";
    public const string RetryCount = "retryCount";
    public const string TraceParent = "traceparent"; // W3C trace context

    public static string Get(IMessage<byte[]> msg, string key) =>
        msg.Properties.TryGetValue(key, out var v) ? v : string.Empty;
}
