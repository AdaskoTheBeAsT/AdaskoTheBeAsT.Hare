using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Creates the methods of the classes channel, basic, confirm and tx.</summary>
internal static class ChannelMethods
{
    public static MethodCall Open() =>
        new(
            "channel.open",
            MethodIds.ChannelOpen,
            MethodIds.ChannelOpenOk,
            static writer =>
                writer.WriteShortString(string.Empty));

    public static MethodCall Close() =>
        new(
            "channel.close",
            MethodIds.ChannelClose,
            MethodIds.ChannelCloseOk,
            static writer =>
            {
                writer.WriteUInt16(ReplyCodes.Success);
                writer.WriteShortString("Closed by the client.");
                writer.WriteUInt32(0);
            });

    public static MethodCall CloseOk() => new("channel.close-ok", MethodIds.ChannelCloseOk);

    public static MethodCall FlowOk(bool isActive) =>
        new("channel.flow-ok", MethodIds.ChannelFlowOk, WriteArguments: writer => writer.WriteBits(isActive));

    public static MethodCall Qos(
        ushort prefetchCount,
        bool global) =>
        new(
            "basic.qos",
            MethodIds.BasicQos,
            MethodIds.BasicQosOk,
            writer =>
            {
                writer.WriteUInt32(0);
                writer.WriteUInt16(prefetchCount);
                writer.WriteBits(global);
            });

    public static MethodCall Consume(
        string queue,
        string consumerTag,
        bool noAck,
        bool exclusive,
        AmqpMap? arguments) =>
        new(
            "basic.consume",
            MethodIds.BasicConsume,
            MethodIds.BasicConsumeOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteShortString(consumerTag);
                writer.WriteBits(false, noAck, exclusive, false);
                FieldTableWriter.WriteTable(writer, arguments);
            });

    public static MethodCall Cancel(string consumerTag) =>
        new(
            "basic.cancel",
            MethodIds.BasicCancel,
            MethodIds.BasicCancelOk,
            writer =>
            {
                writer.WriteShortString(consumerTag);
                writer.WriteBits(false);
            });

    public static MethodCall CancelOk(string consumerTag) =>
        new("basic.cancel-ok", MethodIds.BasicCancelOk, WriteArguments: writer => writer.WriteShortString(consumerTag));

    public static MethodCall Get(
        string queue,
        bool noAck) =>
        new(
            "basic.get",
            MethodIds.BasicGet,
            MethodIds.BasicGetOk,
            writer =>
            {
                writer.WriteUInt16(0);
                writer.WriteShortString(queue);
                writer.WriteBits(noAck);
            });

    public static MethodCall Recover() =>
        new("basic.recover", MethodIds.BasicRecover, MethodIds.BasicRecoverOk, static writer => writer.WriteBits(true));

    public static MethodCall ConfirmSelect() =>
        new(
            "confirm.select",
            MethodIds.ConfirmSelect,
            MethodIds.ConfirmSelectOk,
            static writer =>
                writer.WriteBits(false));

    public static MethodCall TxSelect() => new("tx.select", MethodIds.TxSelect, MethodIds.TxSelectOk);

    public static MethodCall TxCommit() => new("tx.commit", MethodIds.TxCommit, MethodIds.TxCommitOk);

    public static MethodCall TxRollback() => new("tx.rollback", MethodIds.TxRollback, MethodIds.TxRollbackOk);
}
