using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Runs all checks. Every client gets its own process and its own broker, so no client affects another one.</summary>
internal static class StabilityRun
{
    private const int MaxCycles = 10_000;
    private static readonly TimeSpan StartLimit = TimeSpan.FromMinutes(2);

    /// <summary>Reads <c>--stability cycles [client]</c>. Without a client it starts one process for each.</summary>
    public static async Task<int> RunAsync(string[] args)
    {
        if (args.Length is 2 or 3
            && int.TryParse(args[1], CultureInfo.InvariantCulture, out var cycles)
            && cycles is >= 1 and <= MaxCycles)
        {
            if (args.Length == 2)
            {
                return await RunAllAsync(cycles) ? 0 : 1;
            }

            var client = StabilityClients.All.FirstOrDefault(client => string.Equals(
                client.Name,
                args[2],
                StringComparison.Ordinal));
            if (client is not null)
            {
                return await RunOneAsync(client, cycles) ? 0 : 1;
            }
        }

        await Console.Error.WriteLineAsync(
            $"Usage: --stability <cycles from 1 to {MaxCycles}> [{string.Join('|', StabilityClients.All.Select(client => client.Name))}]");
        return 2;
    }

    [SuppressMessage(
        "Security",
        "SCS0001:Potential Command Injection vulnerability",
        Justification = "It starts itself with a checked number and a name from the list.")]
    [SuppressMessage(
        "Security",
        "SEC0031:Command Injection Process.Start",
        Justification = "It starts itself with a checked number and a name from the list.")]
    private static async Task<bool> RunAllAsync(int cycles)
    {
        var program = Environment.ProcessPath
                      ?? throw new InvalidOperationException("The path of this program is unknown.");
        var hasPassed = true;
        foreach (var client in StabilityClients.All)
        {
            using var process = Process.Start(
                program,
                ["--stability", cycles.ToString(CultureInfo.InvariantCulture), client.Name]);
            await process.WaitForExitAsync();
            hasPassed &= process.ExitCode == 0;
        }

        return hasPassed;
    }

    private static async Task<bool> RunOneAsync(
        StabilityClient client,
        int cycles)
    {
        await using var broker = new BrokerContainer(isLoopbackOnly: true);
        using var startup = new CancellationTokenSource(StartLimit);
        await broker.StartAsync(startup.Token);
        var runner = new CheckRunner(client, broker);
        IEnumerable<IStabilityCheck> checks =
        [
            .. Enumerable.Repeat(new LifecycleCheck(), cycles),
            new RecoveryCheck(),
            new BrokerRestartCheck(),
            new KillsUnderLoadCheck(),
        ];
        foreach (var (index, check) in checks.Index())
        {
            var result = await runner.RunAsync(check, index + 1);
            Console.WriteLine(JsonSerializer.Serialize(result));
            if (!result.Passed)
            {
                // A failed close can leave messages behind. Do not use the queue or stream again.
                return false;
            }
        }

        return true;
    }
}
