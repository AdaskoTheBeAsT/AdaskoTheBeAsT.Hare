using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>
/// Stores the offsets of one consumer in the broker. It never stores a smaller offset than before, and what was lost with
/// a connection is stored again on the next one.
/// </summary>
internal sealed class OffsetTracker : IDisposable
{
    private readonly string _name;
    private readonly string _stream;
    private readonly int _automaticCount;
    private readonly ITimer? _timer;
    private readonly Lock _gate = new();
    private StreamConnection? _connection;
    private ulong? _wanted;
    private ulong? _stored;
    private int _handledCount;

    public OffsetTracker(
        StreamConsumerOptions options,
        TimeProvider timeProvider)
    {
        _name = options.Name!;
        _stream = options.Stream;
        if (options.Tracking == StreamOffsetTracking.Automatic)
        {
            _automaticCount = options.AutoStoreMessageCount;
            _timer = timeProvider.CreateTimer(
                static state => ((OffsetTracker)state!).StoreWanted(),
                this,
                options.AutoStoreInterval,
                options.AutoStoreInterval);
        }
    }

    /// <summary>Gets a value indicating whether an offset waits for a connection.</summary>
    public bool NeedsConnection
    {
        get
        {
            lock (_gate)
            {
                return _wanted is not null && _connection is null;
            }
        }
    }

    /// <summary>Asks the broker for the stored offset and forgets everything that is not newer.</summary>
    public async Task<ulong?> LoadAsync(
        StreamConnection connection,
        CancellationToken cancellationToken)
    {
        var stored = await connection.QueryOffsetAsync(_name, _stream, cancellationToken).ConfigureAwait(false);
        lock (_gate)
        {
            _stored = stored;
            if (_wanted <= stored)
            {
                _wanted = null;
            }
        }

        return stored;
    }

    /// <summary>Stores on this connection from now on, starting with what is waiting.</summary>
    public void Open(StreamConnection connection)
    {
        lock (_gate)
        {
            _connection = connection;
            Send();
        }
    }

    /// <summary>Stores nothing until the next <see cref="Open"/>.</summary>
    public void Close(StreamConnection connection)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_connection, connection))
            {
                _connection = null;
            }
        }
    }

    /// <summary>Counts a handled message for automatic tracking.</summary>
    public void OnHandled(ulong offset)
    {
        if (_automaticCount == 0)
        {
            return;
        }

        lock (_gate)
        {
            Want(offset);
            if (++_handledCount >= _automaticCount)
            {
                Send();
            }
        }
    }

    public void Store(ulong offset)
    {
        lock (_gate)
        {
            Want(offset);
            Send();
        }
    }

    /// <summary>Stores what is waiting, if there is a connection, and asks the broker whether it arrived.</summary>
    public async Task FlushAsync(CancellationToken cancellationToken)
    {
        StreamConnection connection;
        ulong wanted;
        lock (_gate)
        {
            if (_connection is not { } current
                || _wanted is not { } offset)
            {
                return;
            }

            Send();
            connection = current;
            wanted = offset;
        }

        // The broker does not answer a store, but it handles commands of a connection in order.
        var stored = await connection.QueryOffsetAsync(_name, _stream, cancellationToken).ConfigureAwait(false);
        if (stored is null
            || stored < wanted)
        {
            throw new BrokerException($"The broker did not store the offset of '{_name}' for the stream '{_stream}'.");
        }
    }

    public void Dispose() => _timer?.Dispose();

    private void StoreWanted()
    {
        lock (_gate)
        {
            Send();
        }
    }

    private void Want(ulong offset)
    {
        if (_wanted is null
            || offset > _wanted)
        {
            _wanted = offset;
        }
    }

    /// <summary>The caller holds the lock.</summary>
    private void Send()
    {
        if (_connection is not null
            && _wanted is { } offset
            && (_stored is null || offset > _stored)
            && _connection.Frames.TryWrite(new StoreOffsetFrame(_name, _stream, offset)))
        {
            _stored = offset;
            _handledCount = 0;
        }
    }
}
