using System;
using System.Collections.Concurrent;
using System.Threading;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Matches responses with requests by correlation id.</summary>
internal sealed class PendingRequestTable
{
    private readonly ConcurrentDictionary<uint, PendingRequest> _requests = new();
    private uint _lastId;

    public int Count => _requests.Count;

    public uint Add(PendingRequest request)
    {
        while (true)
        {
            var id = Interlocked.Increment(ref _lastId);
            if (_requests.TryAdd(id, request))
            {
                return id;
            }
        }
    }

    public void Remove(uint correlationId) => _requests.TryRemove(correlationId, out _);

    /// <summary>
    /// Completes the request of a response. Returns <see langword="false"/> when nobody waits for it, for example
    /// because the request timed out.
    /// </summary>
    public bool TryComplete(
        ushort key,
        uint correlationId,
        ref StreamFrameReader reader)
    {
        if (!_requests.TryRemove(correlationId, out var request))
        {
            return false;
        }

        try
        {
            if (request.Key != key)
            {
                throw new HareProtocolException(
                    $"The broker answered {StreamCommandKey.GetName(request.Key)} with {StreamCommandKey.GetName(key)}.");
            }

            request.Complete(ref reader);
        }
        catch (Exception exception)
        {
            request.Fail(exception);
            throw;
        }

        return true;
    }

    public void FailAll(Func<Exception> createError)
    {
        ArgumentNullException.ThrowIfNull(createError);
        foreach (var id in _requests.Keys)
        {
            if (_requests.TryRemove(id, out var request))
            {
                request.Fail(createError());
            }
        }
    }
}
