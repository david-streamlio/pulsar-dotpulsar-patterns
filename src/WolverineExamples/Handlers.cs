using Microsoft.Extensions.Logging;

namespace WolverineExamples;

// Wolverine handlers are plain methods named Handle/Consume. No marker interface,
// no IMessageHandlerContext. Dependencies are constructor- or method-injected.
// (Compare to the NServiceBus IHandleMessages<T>.Handle(msg, context) shape.)

public class BillingHandler
{
    // Pattern 1 — command routing / point-to-point.
    public void Handle(ChargeCard cmd, ILogger<BillingHandler> logger)
        => logger.LogInformation("billing-svc charged order {Order} for ${Amount}", cmd.OrderId, cmd.Amount);
}

public class FulfilmentHandler
{
    // Pattern 2 — a pub/sub subscriber (its own subscription, see Program.cs).
    public void Handle(OrderPlaced evt, ILogger<FulfilmentHandler> logger)
        => logger.LogInformation("fulfilment-svc received OrderPlaced {Order} (${Amount})", evt.OrderId, evt.Amount);
}
