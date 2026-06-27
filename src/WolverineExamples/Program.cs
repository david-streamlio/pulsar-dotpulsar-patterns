using JasperFx.Core;                 // .Seconds(), .Minutes()
using Microsoft.Extensions.DependencyInjection;  // AddHostedService
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.ErrorHandling;       // opts.OnException<T>()
using Wolverine.Pulsar;
using DotPulsar;
using WolverineExamples;

// Wolverine is "hosted" only in the .NET Generic Host sense: it runs IN-PROCESS inside
// YOUR application (here a console worker). It is self-hosted — there is no Wolverine SaaS.
// Deploy this app wherever your services run (k8s/ECS/VMs), in the same VPC/region as your
// Pulsar brokers. With StreamNative BYOC, the brokers live in your own cloud account; this
// app is an ordinary workload that connects to them as a client. See README.

var builder = Host.CreateApplicationBuilder(args);

builder.UseWolverine(opts =>
{
    var pulsarUri = new Uri(Environment.GetEnvironmentVariable("PULSAR_SERVICE_URL")
                            ?? "pulsar://localhost:6650");
    opts.UsePulsar(c => c.ServiceUrl(pulsarUri));
    // For StreamNative Cloud/BYOC: pulsar+ssl:// + token/OAuth via the DotPulsar client config.

    // ---- Outgoing routing (replaces NServiceBus RouteToEndpoint / Publish topology) ----
    opts.PublishMessage<ChargeCard>()
        .ToPulsarTopic("persistent://public/default/billing.commands.charge-card");
    opts.PublishMessage<OrderPlaced>()
        .ToPulsarTopic("persistent://public/default/orders.events.order-placed");

    // ---- Pattern 1 + 3: command endpoint, competing consumers (shared subscription),
    //      with NATIVE Pulsar retry-letter + dead-letter topics (replaces NSB recoverability) ----
    opts.ListenToPulsarTopic("persistent://public/default/billing.commands.charge-card")
        .SubscriptionName("billing-svc")
        .WithSharedSubscriptionType()
        // Chain order is enforced by the fluent API: DeadLetterQueueing(...) first
        // (returns the retry-letter config), then RetryLetterQueueing(...).
        .DeadLetterQueueing(new DeadLetterTopic(DeadLetterTopicMode.Native))
        .RetryLetterQueueing(new RetryLetterTopic([TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5)]));

    // ---- Pattern 2: pub/sub subscriber — its own subscription name, single cursor ----
    opts.ListenToPulsarTopic("persistent://public/default/orders.events.order-placed")
        .SubscriptionName("fulfilment-svc")
        .SubscriptionType(SubscriptionType.Exclusive);

    // ---- Patterns 5/7/8: recoverability policies (replace NSB Immediate/Delayed/error) ----
    // Inline retries with back-off; dead-letters when exhausted:
    opts.OnException<TransientException>()
        .RetryWithCooldown(1.Seconds(), 5.Seconds(), 10.Seconds());
    // (Alternative: .ScheduleRetry(10.Seconds(), 30.Seconds()) moves the message out and retries later.)
    opts.OnException<PermanentException>()
        .MoveToErrorQueue();

    // ---- Pattern 14: saga — uncomment after adding a saga store (Marten/EF). See README. ----
    // opts.ListenToPulsarTopic("persistent://public/default/orders.saga")
    //     .SubscriptionName("order-saga")
    //     .SubscriptionType(SubscriptionType.Exclusive);
    // opts.PublishMessage<StartOrder>().ToPulsarTopic("persistent://public/default/orders.saga");
});

// Small demo publisher so you can see messages round-trip through Pulsar on startup.
builder.Services.AddHostedService<DemoPublisher>();

using var host = builder.Build();
await host.RunAsync();

// ---------------------------------------------------------------------------

public sealed class DemoPublisher(IMessageBus bus, ILogger<DemoPublisher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken); // let listeners connect

        logger.LogInformation("Publishing demo messages through Pulsar...");

        // Pattern 2 — publish an event (fan-out; succeeds even with zero subscribers)
        await bus.PublishAsync(new OrderPlaced("order-1", 42m));

        // Pattern 1 — send a command (point-to-point; asserts a subscriber exists)
        await bus.SendAsync(new ChargeCard("order-1", 42m));
    }
}
