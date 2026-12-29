using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The outcome of a range of deliveries.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct DispositionPerformative(
    bool IsFromReceiver,
    uint First,
    uint Last,
    bool IsSettled,
    AmqpOutcome? Outcome,
    AmqpErrorInfo? Error)
{
    public static DispositionPerformative Read(ref FieldReader fields)
    {
        var isFromReceiver = fields.RequireBoolean("role");
        var first = fields.RequireUInt32("first");
        var last = fields.ReadUInt32() ?? first;
        if (SerialNumber.Distance(last, first) < 0)
        {
            throw new HareProtocolException("The broker settled a range of deliveries that ends before it starts.");
        }

        var isSettled = fields.ReadBoolean() ?? false;
        AmqpOutcome? outcome = null;
        AmqpErrorInfo? error = null;
        if (fields.TryReadDescribed(out var descriptor, out var state))
        {
            outcome = ToOutcome(descriptor);
            if (outcome == AmqpOutcome.Rejected)
            {
                error = AmqpErrorInfo.Read(ref state);
            }
        }

        return new DispositionPerformative(isFromReceiver, first, last, isSettled, outcome, error);
    }

    private static AmqpOutcome? ToOutcome(ulong descriptor) =>
        descriptor switch
        {
            PerformativeCode.Accepted => AmqpOutcome.Accepted,
            PerformativeCode.Rejected => AmqpOutcome.Rejected,
            PerformativeCode.Released => AmqpOutcome.Released,
            PerformativeCode.Modified => AmqpOutcome.Modified,
            _ => null,
        };
}
