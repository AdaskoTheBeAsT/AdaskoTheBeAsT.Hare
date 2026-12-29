using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Sends a request and waits for its response.</summary>
internal interface IStreamRequestChannel
{
    /// <summary>
    /// Fails with a broker error, a <see cref="TimeoutException"/>, an <see cref="OperationCanceledException"/> for the
    /// token of the caller, or a closed connection.
    /// </summary>
    Task<TResult> RequestAsync<TState, TResult>(
        ushort key,
        TState state,
        Action<PooledBufferWriter, TState> writeContent,
        StreamResponseParser<TResult> parse,
        CancellationToken cancellationToken);
}
