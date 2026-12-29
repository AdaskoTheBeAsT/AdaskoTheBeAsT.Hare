using System;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>An AMQP 1.0 delivery state used in unsettled maps, resumed transfers, and transactions.</summary>
internal sealed class DeliveryState
{
    public static readonly DeliveryState AcceptedState = new(DeliveryStateKind.Accepted);
    public static readonly DeliveryState ReleasedState = new(DeliveryStateKind.Released);

    private DeliveryState(
        DeliveryStateKind kind,
        uint sectionNumber = 0,
        ulong sectionOffset = 0,
        AmqpErrorInfo? error = null,
        bool deliveryFailed = false,
        bool undeliverableHere = false,
        AmqpMap? messageAnnotations = null,
        byte[]? transactionId = null,
        DeliveryState? innerOutcome = null)
    {
        Kind = kind;
        SectionNumber = sectionNumber;
        SectionOffset = sectionOffset;
        Error = error;
        DeliveryFailed = deliveryFailed;
        UndeliverableHere = undeliverableHere;
        MessageAnnotations = messageAnnotations;
        TransactionId = transactionId;
        InnerOutcome = innerOutcome;
    }

    public DeliveryStateKind Kind { get; }

    public uint SectionNumber { get; }

    public ulong SectionOffset { get; }

    public AmqpErrorInfo? Error { get; }

    public bool DeliveryFailed { get; }

    public bool UndeliverableHere { get; }

    public AmqpMap? MessageAnnotations { get; }

    public byte[]? TransactionId { get; }

    public DeliveryState? InnerOutcome { get; }

    public bool IsTerminalOutcome =>
        Kind is DeliveryStateKind.Accepted
            or DeliveryStateKind.Rejected
            or DeliveryStateKind.Released
            or DeliveryStateKind.Modified;

    public static DeliveryState Received(
        uint sectionNumber,
        ulong sectionOffset) =>
        new(DeliveryStateKind.Received, sectionNumber: sectionNumber, sectionOffset: sectionOffset);

    public static DeliveryState Rejected(AmqpErrorInfo? error = null) => new(DeliveryStateKind.Rejected, error: error);

    public static DeliveryState Modified(
        bool deliveryFailed,
        bool undeliverableHere,
        AmqpMap? messageAnnotations = null) =>
        new(
            DeliveryStateKind.Modified,
            deliveryFailed: deliveryFailed,
            undeliverableHere: undeliverableHere,
            messageAnnotations: messageAnnotations);

    public static DeliveryState Declared(byte[] transactionId) =>
        new(DeliveryStateKind.Declared, transactionId: transactionId);

    public static DeliveryState Transactional(
        byte[] transactionId,
        DeliveryState? outcome = null) =>
        new(DeliveryStateKind.Transactional, transactionId: transactionId, innerOutcome: outcome);

    public static DeliveryState FromSettleAction(
        SettleAction action,
        AmqpMap? annotations = null)
    {
        if (annotations is not null)
        {
            var isDiscard = action == SettleAction.Discard;
            return Modified(isDiscard || action == SettleAction.Fail, isDiscard, annotations);
        }

        return action switch
        {
            SettleAction.Accept => AcceptedState,
            SettleAction.Discard => Rejected(),
            SettleAction.Release => ReleasedState,
            _ => Modified(deliveryFailed: true, undeliverableHere: false),
        };
    }

    public static DeliveryState? Read(ref AmqpReader reader)
    {
        if (reader.TryReadNull())
        {
            return null;
        }

        var descriptor = reader.ReadDescriptor();
        var fields = FieldReader.Open(ref reader);
        return ReadDescribed(descriptor, ref fields);
    }

    public static DeliveryState? ReadDescribed(
        ulong descriptor,
        ref FieldReader fields) =>
        descriptor switch
        {
            PerformativeCode.Accepted => AcceptedState,
            PerformativeCode.Rejected => Rejected(AmqpErrorInfo.Read(ref fields)),
            PerformativeCode.Released => ReleasedState,
            PerformativeCode.Modified => Modified(
                fields.ReadBoolean() ?? false,
                fields.ReadBoolean() ?? false,
                fields.ReadMap()),
            PerformativeCode.Received => Received(
                fields.RequireUInt32("section-number"),
                fields.ReadUInt64() ?? throw new HareProtocolException("The broker left out 'section-offset'.")),
            PerformativeCode.Declared => Declared(
                fields.ReadBinary() ?? throw new HareProtocolException("The broker left out 'txn-id'.")),
            PerformativeCode.TransactionalState => ReadTransactional(ref fields),
            _ => null,
        };

    public AmqpOutcome? ToOutcome() =>
        Kind switch
        {
            DeliveryStateKind.Accepted => AmqpOutcome.Accepted,
            DeliveryStateKind.Rejected => AmqpOutcome.Rejected,
            DeliveryStateKind.Released => AmqpOutcome.Released,
            DeliveryStateKind.Modified => AmqpOutcome.Modified,
            DeliveryStateKind.Transactional => InnerOutcome?.ToOutcome(),
            _ => null,
        };

    public void Write(PooledBufferWriter writer)
    {
        switch (Kind)
        {
            case DeliveryStateKind.Accepted:
                WriteEmptyDescribedList(writer, PerformativeCode.Accepted);
                break;
            case DeliveryStateKind.Released:
                WriteEmptyDescribedList(writer, PerformativeCode.Released);
                break;
            case DeliveryStateKind.Rejected:
                WriteRejected(writer);
                break;
            case DeliveryStateKind.Modified:
                WriteModified(writer);
                break;
            case DeliveryStateKind.Received:
                WriteReceived(writer);
                break;
            case DeliveryStateKind.Declared:
                WriteDeclared(writer);
                break;
            case DeliveryStateKind.Transactional:
                WriteTransactional(writer);
                break;
            default:
                AmqpWriter.WriteNull(writer);
                break;
        }
    }

    private static DeliveryState ReadTransactional(ref FieldReader fields)
    {
        var txnId = fields.ReadBinary()
                    ?? throw new HareProtocolException("The broker left out the mandatory field 'txn-id'.");
        DeliveryState? inner = null;
        if (fields.TryReadDescribed(out var innerDescriptor, out var innerFields))
        {
            inner = ReadDescribed(innerDescriptor, ref innerFields);
        }

        return Transactional(txnId, inner);
    }

    private static void WriteEmptyDescribedList(
        PooledBufferWriter writer,
        ulong code)
    {
        AmqpWriter.WriteDescriptor(writer, code);
        writer.WriteByte(FrameWriter.List0);
    }

    private void WriteRejected(PooledBufferWriter writer)
    {
        if (Error is null)
        {
            WriteEmptyDescribedList(writer, PerformativeCode.Rejected);
            return;
        }

        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Rejected);
        var error = FrameWriter.BeginPerformative(writer, PerformativeCode.Error);
        AmqpWriter.WriteSymbol(writer, Error.Condition);
        AmqpWriter.WriteString(writer, Error.Description);
        FrameWriter.WriteOptionalSymbolMap(writer, Error.Details);
        AmqpWriter.EndCompound(writer, error, itemCount: 3);
        AmqpWriter.EndCompound(writer, list, itemCount: 1);
    }

    private void WriteModified(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Modified);
        AmqpWriter.WriteBoolean(writer, DeliveryFailed);
        AmqpWriter.WriteBoolean(writer, UndeliverableHere);
        if (MessageAnnotations is not null)
        {
            AmqpWriter.WriteSymbolKeyedMap(writer, MessageAnnotations);
            AmqpWriter.EndCompound(writer, list, itemCount: 3);
        }
        else
        {
            AmqpWriter.EndCompound(writer, list, itemCount: 2);
        }
    }

    private void WriteReceived(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Received);
        AmqpWriter.WriteUInt32(writer, SectionNumber);
        AmqpWriter.WriteUInt64(writer, SectionOffset);
        AmqpWriter.EndCompound(writer, list, itemCount: 2);
    }

    private void WriteDeclared(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.Declared);
        AmqpWriter.WriteBinary(writer, TransactionId);
        AmqpWriter.EndCompound(writer, list, itemCount: 1);
    }

    private void WriteTransactional(PooledBufferWriter writer)
    {
        var list = FrameWriter.BeginPerformative(writer, PerformativeCode.TransactionalState);
        AmqpWriter.WriteBinary(writer, TransactionId);
        if (InnerOutcome is not null)
        {
            InnerOutcome.Write(writer);
            AmqpWriter.EndCompound(writer, list, itemCount: 2);
        }
        else
        {
            AmqpWriter.EndCompound(writer, list, itemCount: 1);
        }
    }
}
