using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using AdaskoTheBeAsT.Hare.PerformanceTests.Scenarios;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>
/// Publishes every message until the broker confirms it. All connections are reset each time another sixth is confirmed,
/// so every reset hits a client that works again.
/// </summary>
internal sealed class InterruptedLoad(
    IMessagingScenario scenario,
    FaultProxy proxy,
    DeliveryCheck messages)
{
    private const int Callers = 32;
    private const int Parts = 6;
    private static readonly TimeSpan AttemptLimit = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(50);

    private int _next = -1;
    private int _confirmed;
    private int _failed;

    public int FailedPublishes => Volatile.Read(ref _failed);

    public Task RunAsync() => Task.WhenAll(Enumerable.Range(0, Callers).Select(_ => Task.Run(PublishAsync)));

    private async Task PublishAsync()
    {
        while (true)
        {
            var id = Interlocked.Increment(ref _next);
            if (id >= messages.Expected)
            {
                return;
            }

            while (!await TryPublishAsync(messages[id]))
            {
                await Task.Delay(RetryDelay);
            }

            var confirmed = Interlocked.Increment(ref _confirmed);
            if (confirmed < messages.Expected
                && confirmed % (messages.Expected / Parts) == 0)
            {
                proxy.KillConnections();
            }
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every client reports a lost connection with other exceptions. All of them mean: try again.")]
    private async Task<bool> TryPublishAsync(byte[] body)
    {
        try
        {
            await scenario.PublishOneByOneAsync(1, body).WaitAsync(AttemptLimit);
            return true;
        }
        catch (Exception)
        {
            Interlocked.Increment(ref _failed);
            return false;
        }
    }
}
