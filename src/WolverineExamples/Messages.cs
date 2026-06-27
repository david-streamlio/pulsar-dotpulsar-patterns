using JasperFx.Core;   // .Minutes(), .Seconds() helpers
using Wolverine;       // TimeoutMessage

namespace WolverineExamples;

// Contracts — identical in spirit to the DotPulsar examples' Contracts/Messages.cs.
public record ChargeCard(string OrderId, decimal Amount);
public record OrderPlaced(string OrderId, decimal Amount);

// Saga messages
public record StartOrder(string OrderId);
public record CompleteOrder(string OrderId);

// A timeout message is auto-scheduled for delivery after the given delay (rides
// Pulsar's native delayed delivery). Replaces NServiceBus RequestTimeout/IHandleTimeouts.
public record OrderTimeout(string OrderId) : TimeoutMessage(1.Minutes());

// Demo exception types to drive the recoverability policies.
public class TransientException(string message) : Exception(message);
public class PermanentException(string message) : Exception(message);
