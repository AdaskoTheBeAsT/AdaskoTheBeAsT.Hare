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
    AmqpErrorInfo? Error,
    byte[]? DeclaredTransactionId = null,
    byte[]? TransactionId = null)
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
        byte[]? declaredTxnId = null;
        byte[]? txnId = null;
        if (fields.TryReadDescribed(out var descriptor, out var state))
        {
            ReadState(descriptor, ref state, out outcome, out error, out declaredTxnId, out txnId);
        }

        return new DispositionPerformative(
            isFromReceiver,
            first,
            last,
            isSettled,
            outcome,
            error,
            declaredTxnId,
            txnId);
    }

    private static void ReadState(
        ulong descriptor,
        ref FieldReader state,
        out AmqpOutcome? outcome,
        out AmqpErrorInfo? error,
        out byte[]? declaredTxnId,
        out byte[]? txnId)
    {
        outcome = null;
        error = null;
        declaredTxnId = null;
        txnId = null;

        if (descriptor == PerformativeCode.Declared)
        {
            declaredTxnId = state.ReadBinary()
                            ?? throw new HareProtocolException("The broker left out the mandatory field 'txn-id'.");
            return;
        }

        if (descriptor == PerformativeCode.TransactionalState)
        {
            txnId = state.ReadBinary()
                    ?? throw new HareProtocolException("The broker left out the mandatory field 'txn-id'.");
            if (state.TryReadDescribed(out var innerDescriptor, out var innerState))
            {
                outcome = ToOutcome(innerDescriptor);
                if (outcome == AmqpOutcome.Rejected)
                {
                    error = AmqpErrorInfo.Read(ref innerState);
                }
            }

            return;
        }

        outcome = ToOutcome(descriptor);
        if (outcome == AmqpOutcome.Rejected)
        {
            error = AmqpErrorInfo.Read(ref state);
        }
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
