using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// The channels of a connection by their number. A number is free again only after both sides closed the channel.
/// </summary>
internal sealed class ChannelRegistry
{
    private const int InitialSize = 16;

    private readonly Lock _gate = new();
    private ChannelSession?[] _sessions = new ChannelSession?[InitialSize];
    private bool _isTerminated;

    public int Maximum { get; set; } = 1;

    public ChannelSession? Find(ushort number)
    {
        var sessions = Volatile.Read(ref _sessions);
        return number < sessions.Length ? Volatile.Read(ref sessions[number]) : null;
    }

    /// <summary>Creates a channel with a free number, or returns <see langword="null"/> after the connection ended.</summary>
    public ChannelSession? TryAdd(Func<ushort, ChannelSession> create)
    {
        ArgumentNullException.ThrowIfNull(create);
        lock (_gate)
        {
            if (_isTerminated)
            {
                return null;
            }

            var number = FindFreeNumber();
            if (number >= _sessions.Length)
            {
                var larger = new ChannelSession?[Math.Min(_sessions.Length * 2, ushort.MaxValue + 1)];
                Array.Copy(_sessions, larger, _sessions.Length);
                Volatile.Write(ref _sessions, larger);
            }

            var session = create((ushort)number);
            Volatile.Write(ref _sessions[number], session);
            return session;
        }
    }

    public void Release(ushort number)
    {
        lock (_gate)
        {
            Volatile.Write(ref _sessions[number], value: null);
        }
    }

    public void Terminate(HareException reason)
    {
        ChannelSession[] sessions;
        lock (_gate)
        {
            _isTerminated = true;
            sessions = [.. _sessions.OfType<ChannelSession>()];
        }

        foreach (var session in sessions)
        {
            session.OnConnectionLost(reason);
        }
    }

    private int FindFreeNumber()
    {
        for (var number = 1; number <= Maximum; number++)
        {
            if (number >= _sessions.Length
                || _sessions[number] is null)
            {
                return number;
            }
        }

        throw new InvalidOperationException(
            string.Create(
                CultureInfo.InvariantCulture,
                $"All {Maximum} channels of the connection are in use."));
    }
}
