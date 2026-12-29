using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>Reports the same error for every connection attempt.</summary>
internal sealed class FailingTransportFactory(Exception error) : ITransportFactory
{
    public ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken) =>
        ValueTask.FromException<ITransport>(error);
}
