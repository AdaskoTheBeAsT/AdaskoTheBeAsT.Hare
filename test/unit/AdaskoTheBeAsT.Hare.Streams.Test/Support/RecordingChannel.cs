using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Records the bytes of one request with the correlation id 1 and answers with prepared bytes.</summary>
internal sealed class RecordingChannel : IStreamRequestChannel
{
    private readonly byte[] _response;

    /// <param name="response">The bytes of the response after the correlation id.</param>
    public RecordingChannel(byte[] response)
    {
        _response = response;
    }

    public byte[] Request { get; private set; } = [];

    public Task<TResult> RequestAsync<TState, TResult>(
        ushort key,
        TState state,
        Action<PooledBufferWriter, TState> writeContent,
        StreamResponseParser<TResult> parse,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Request = Encode(new RequestFrame<TState>(key, correlationId: 1, state, writeContent, maxFrameSize: 4096));
        var request = new PendingRequest<TResult>(key, parse);
        var reader = new StreamFrameReader(_response);
        request.Complete(ref reader);
        return request.Task;
    }

    private static byte[] Encode<TState>(RequestFrame<TState> frame)
    {
        using var writer = new PooledBufferWriter();
        frame.Write(writer);
        return writer.WrittenSpan.ToArray();
    }
}
