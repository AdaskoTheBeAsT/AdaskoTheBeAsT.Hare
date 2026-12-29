using System;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Opens a new client with a consumer for every check, and looks for leftovers after closing it.</summary>
internal sealed class CheckRunner(
    StabilityClient client,
    BrokerContainer broker)
{
    private static readonly TimeSpan DrainLimit = TimeSpan.FromSeconds(2);

    public async Task<StabilityResult> RunAsync(
        IStabilityCheck check,
        int cycle)
    {
        var result = await RunCoreAsync(check, cycle);

        // Here nothing of the check is in use any more, so growth from cycle to cycle is a leak of the client.
        return result with
        {
            HeapBytes = GC.GetTotalMemory(forceFullCollection: true),
        };
    }

    private static async Task CloseAsync(
        IMessagingScenario scenario,
        bool isSubscribed)
    {
        try
        {
            if (isSubscribed)
            {
                await scenario.StopConsumingAsync();
            }
        }
        finally
        {
            await scenario.DisposeAsync();
        }
    }

    private static async Task DrainAsync(FaultProxy proxy)
    {
        var start = Stopwatch.GetTimestamp();
        while (proxy.OpenConnections != 0
               && Stopwatch.GetElapsedTime(start) < DrainLimit)
        {
            await Task.Delay(10);
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure is a part of the result.")]
    private static async Task<string?> CatchAsync(
        Func<string> getPhase,
        Func<Task> action)
    {
        try
        {
            await action();
            return null;
        }
        catch (Exception exception)
        {
            await Console.Error.WriteLineAsync(exception.ToString());
            return $"{getPhase()}: {exception.GetType().Name} {exception.Message}";
        }
    }

    private async Task<StabilityResult> RunCoreAsync(
        IStabilityCheck check,
        int cycle)
    {
        await using var proxy = FaultProxy.Start(client.GetEndpoint(broker));
        var scenario = client.CreateScenario();
        var deliveries = new DeliveryCheck(cycle, check.MessageCount);
        var context = new CheckContext(client, scenario, broker, proxy, deliveries);
        var start = Stopwatch.GetTimestamp();
        var error = await CatchAsync(
            () => context.Phase,
            async () =>
            {
                await scenario.OpenAsync(proxy.Endpoint).WaitAsync(CheckContext.Limit);
                context.Phase = "subscribe";
                await scenario.StartConsumerAsync(new Countdown(check.MessageCount), deliveries.Inspect)
                    .WaitAsync(CheckContext.Limit);
                await check.RunAsync(context);
            });
        var closing = Stopwatch.GetTimestamp();
        var closeError = await CatchAsync(
            static () => "close",
            () => Task.Run(() => CloseAsync(scenario, error is null)).WaitAsync(CheckContext.Limit));
        var closed = Stopwatch.GetElapsedTime(closing);
        await DrainAsync(proxy);
        return new StabilityResult(
            client.Name,
            check.Name,
            cycle,
            deliveries.Expected,
            context.AllConfirmed,
            context.FailedPublishes,
            deliveries.Missing,
            deliveries.Duplicates,
            check.AllowsDuplicates,
            deliveries.Invalid,
            proxy.OpenConnections,
            Stopwatch.GetElapsedTime(start).TotalMilliseconds,
            context.Recovery?.TotalMilliseconds,
            closeError is null ? closed.TotalMilliseconds : null,
            HeapBytes: 0,
            error is null || closeError is null ? error ?? closeError : $"{error}; {closeError}");
    }
}
