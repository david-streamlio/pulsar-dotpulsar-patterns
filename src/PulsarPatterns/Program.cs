// Entry point. Dispatches to one (or all) pattern demos against a running Pulsar broker.
//
//   dotnet run -- list          # show all patterns
//   dotnet run -- 02            # run pattern 02 (publish/subscribe)
//   dotnet run -- all           # run every pattern in order
//
// Override the broker with:  PULSAR_SERVICE_URL=pulsar://host:6650 dotnet run -- 01

var serviceUrl = Environment.GetEnvironmentVariable("PULSAR_SERVICE_URL") ?? "pulsar://localhost:6650";

var patterns = new IPattern[]
{
    new P01CommandRouting(),
    new P02PublishSubscribe(),
    new P03CompetingConsumers(),
    new P04RequestReply(),
    new P05ImmediateRetries(),
    new P06DelayedRetries(),
    new P07DeadLetter(),
    new P08Outbox(),
    new P09Headers(),
    new P10Priority(),
    new P11Schema(),
    new P12OpsReplay(),
    new P14NativeSchema(),
};

if (args.Length == 0 || args[0] is "list" or "--help" or "-h" or "help")
{
    Console.WriteLine("Pulsar / DotPulsar pattern examples");
    Console.WriteLine($"Broker: {serviceUrl}\n");
    Console.WriteLine("Usage: dotnet run -- <patternId | all | list>\n");
    foreach (var p in patterns) Console.WriteLine($"  {p.Id}  {p.Title}");
    return;
}

await using var client = PulsarClient.Builder()
    .ServiceUrl(new Uri(serviceUrl))
    // For StreamNative Cloud use pulsar+ssl:// and add token auth, e.g.:
    // .Authentication(AuthenticationFactory.Token("<jwt>"))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

IEnumerable<IPattern> toRun = args[0].Equals("all", StringComparison.OrdinalIgnoreCase)
    ? patterns
    : patterns.Where(p => p.Id == args[0].PadLeft(2, '0'));

if (!toRun.Any())
{
    Console.WriteLine($"No pattern matches '{args[0]}'. Run 'dotnet run -- list'.");
    return;
}

foreach (var p in toRun)
{
    Console.WriteLine($"\n========== [{p.Id}] {p.Title} ==========");
    try
    {
        await p.RunAsync(client, cts.Token);
    }
    catch (OperationCanceledException)
    {
        Console.WriteLine("  (cancelled)");
        break;
    }
    catch (Exception ex)
    {
        Console.WriteLine($"  ! {ex.GetType().Name}: {ex.Message}");
    }
}

Console.WriteLine("\nDone.");
