using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.PerformanceTests.Stability;
using BenchmarkDotNet.Running;

namespace AdaskoTheBeAsT.Hare.PerformanceTests;

public static class Program
{
    /// <summary>
    /// Runs the comparison with <c>dotnet run -c Release -- --filter *</c>. It measures time. The option
    /// <c>--allocations</c> measures allocations instead, and <c>--quick</c> does fewer iterations.
    /// Use <c>--stability 10</c> for ten lifecycle checks and three faults per client, or <c>--stability 10 name</c> for
    /// one client.
    /// </summary>
    [SuppressMessage(
        "Naming",
        "CC0061:Asynchronous method can be terminated with the 'Async' keyword.",
        Justification = "C# requires this name.")]
    public static async Task<int> Main(string[] args)
    {
        if (args is ["--stability", ..])
        {
            return await StabilityRun.RunAsync(args);
        }

        List<string> arguments = [.. args];
        var suite = arguments.Remove("--allocations") ? BenchmarkSuite.Allocations : BenchmarkSuite.Performance;
        var config = new BrokerBenchmarkConfig(suite, isQuick: arguments.Remove("--quick"));
        var summaries = (await BenchmarkSwitcher
            .FromAssembly(typeof(Program).Assembly)
            .RunAsync([.. arguments], config)).ToArray();
        var isSuccess = summaries.All(static summary =>
            !summary.HasCriticalValidationErrors && summary.Reports.All(static report => report.Success));
        return isSuccess ? 0 : 1;
    }
}
