namespace PulsarPatterns.Contracts;

// --- Commands (point-to-point) ---
public record ChargeCard(string OrderId, decimal Amount);

// --- Events (pub/sub) ---
public record OrderPlaced(string OrderId, decimal Amount);

// Versioned event for the schema/versioning demo (Pattern 11).
// V2 adds an optional field; a tolerant reader of V1 ignores it, and a V2 reader
// tolerates its absence in V1 messages.
public record OrderPlacedV1(string OrderId, decimal Amount);
public record OrderPlacedV2(string OrderId, decimal Amount, string? Currency = null);

// --- Request/Reply (Pattern 04) ---
public record GetQuote(string Symbol);
public record QuoteResult(string Symbol, decimal Price);

// --- Generic text payload used by several demos ---
public record TextMsg(string Text);
