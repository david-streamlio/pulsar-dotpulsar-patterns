using Microsoft.Extensions.Logging;
using Wolverine;

namespace WolverineExamples;

// Pattern 14 — Saga / process manager. Mirrors NServiceBus Saga<TData> + IHandleTimeouts,
// but as a plain class. Requires a saga store (Marten/EF) configured to actually run —
// see README. Shown here as the direct replacement for an NServiceBus saga.
public class Order : Saga
{
    public string? Id { get; set; }

    // Started when a StartOrder arrives; returning the OrderTimeout schedules it automatically.
    public static (Order, OrderTimeout) Start(StartOrder order, ILogger<Order> logger)
    {
        logger.LogInformation("Saga started for order {Id}", order.OrderId);
        return (new Order { Id = order.OrderId }, new OrderTimeout(order.OrderId));
    }

    public void Handle(CompleteOrder complete, ILogger<Order> logger)
    {
        logger.LogInformation("Order {Id} completed", complete.OrderId);
        MarkCompleted();   // NServiceBus: MarkAsComplete()
    }

    public void Handle(OrderTimeout timeout, ILogger<Order> logger)
    {
        logger.LogInformation("Order {Id} timed out", timeout.OrderId);
        MarkCompleted();
    }

    // Optional: what to do when no saga matches an incoming correlated message.
    public static void NotFound(CompleteOrder complete, ILogger<Order> logger)
        => logger.LogInformation("No saga found for order {Id}", complete.OrderId);
}
