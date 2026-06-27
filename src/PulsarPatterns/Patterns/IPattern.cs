namespace PulsarPatterns.Patterns;

/// <summary>A self-contained, runnable demonstration of one messaging pattern.</summary>
public interface IPattern
{
    /// <summary>Two-digit id, e.g. "01".</summary>
    string Id { get; }

    /// <summary>Human-readable title.</summary>
    string Title { get; }

    /// <summary>Produce + consume against the live broker and print what happens.</summary>
    Task RunAsync(IPulsarClient client, CancellationToken ct);
}
