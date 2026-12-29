using System.Threading;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>The offset that a consumer needs next. It only grows.</summary>
internal sealed class ConsumerPosition
{
    private const ulong Unset = ulong.MaxValue;

    private ulong _next = Unset;

    /// <summary>Gets the next offset, or <see langword="null"/> while no concrete one is known.</summary>
    public ulong? Next => Volatile.Read(ref _next) is var next && next != Unset ? next : null;

    public bool IsHandled(ulong offset) => Next is { } next && offset < next;

    public void AdvanceTo(ulong next)
    {
        var current = Volatile.Read(ref _next);
        while (current == Unset
               || next > current)
        {
            var seen = Interlocked.CompareExchange(ref _next, next, current);
            if (seen == current)
            {
                return;
            }

            current = seen;
        }
    }
}
