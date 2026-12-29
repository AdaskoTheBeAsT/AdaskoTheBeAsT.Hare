using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>A pending RabbitMQ Stream request that parses a <typeparamref name="TResult"/> response.</summary>
internal sealed class PendingRequest<TResult> : PendingRequest
{
    private readonly StreamResponseParser<TResult> _parse;

    private readonly TaskCompletionSource<TResult> _completion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public PendingRequest(
        ushort key,
        StreamResponseParser<TResult> parse)
        : base(key)
    {
        _parse = parse;
    }

    public Task<TResult> Task => _completion.Task;

    public override void Complete(ref StreamFrameReader reader)
    {
        // The metadata response is the only one that has a code per stream instead of one for the request.
        var code = Key == StreamCommandKey.Metadata ? StreamResponseCode.Ok : (StreamResponseCode)reader.ReadUInt16();
        if (code == StreamResponseCode.Ok)
        {
            _completion.TrySetResult(_parse(ref reader));
        }
        else
        {
            Fail(StreamErrors.Create(code, StreamCommandKey.GetName(Key)));
        }
    }

    public override void Fail(Exception error)
    {
        _completion.TrySetException(error);

        // The caller may have stopped waiting. Reading the exception keeps it from being reported as unobserved.
        _ = _completion.Task.Exception;
    }
}
