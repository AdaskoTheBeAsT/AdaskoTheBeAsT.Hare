using System.Collections.Generic;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The link settings of the broker.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct AttachPerformative(
    string Name,
    uint Handle,
    bool IsReceiver,
    bool HasSource,
    AmqpMap? Filter,
    bool HasTarget,
    uint InitialDeliveryCount,
    ulong MaxMessageSize,
    string? SourceAddress = null,
    uint SourceDurability = 0,
    string[]? SourceCapabilities = null,
    string? TargetAddress = null,
    uint TargetDurability = 0,
    bool IsCoordinatorTarget = false,
    string[]? TargetCapabilities = null,
    IReadOnlyDictionary<DeliveryTag, DeliveryState?>? Unsettled = null,
    bool IncompleteUnsettled = false)
{
    public static AttachPerformative Read(ref FieldReader fields)
    {
        var name = fields.RequireText("name");
        var handle = fields.RequireUInt32("handle");
        var isReceiver = fields.RequireBoolean("role");
        fields.Skip(2);
        var hasSource = ReadSource(
            ref fields,
            out var sourceAddress,
            out var sourceDurability,
            out var filter,
            out var sourceCapabilities);
        var hasTarget = ReadTarget(
            ref fields,
            out var targetAddress,
            out var targetDurability,
            out var isCoordinator,
            out var targetCapabilities);
        var unsettled = fields.ReadUnsettledMap();
        var incompleteUnsettled = fields.ReadBoolean() ?? false;
        return new AttachPerformative(
            name,
            handle,
            isReceiver,
            hasSource,
            filter,
            hasTarget,
            fields.ReadUInt32() ?? 0,
            fields.ReadUInt64() ?? 0,
            sourceAddress,
            sourceDurability,
            sourceCapabilities,
            targetAddress,
            targetDurability,
            isCoordinator,
            targetCapabilities,
            unsettled,
            incompleteUnsettled);
    }

    private static bool ReadSource(
        ref FieldReader fields,
        out string? address,
        out uint durability,
        out AmqpMap? filter,
        out string[]? capabilities)
    {
        if (!fields.TryReadDescribed(out _, out var source))
        {
            address = null;
            durability = 0;
            filter = null;
            capabilities = null;
            return false;
        }

        address = source.ReadText();
        durability = source.ReadUInt32() ?? 0;
        source.Skip(5);
        filter = source.ReadMap();
        source.Skip(2);
        capabilities = source.ReadSymbolArray();
        return true;
    }

    private static bool ReadTarget(
        ref FieldReader fields,
        out string? address,
        out uint durability,
        out bool isCoordinator,
        out string[]? capabilities)
    {
        if (!fields.TryReadDescribed(out var descriptor, out var target))
        {
            address = null;
            durability = 0;
            isCoordinator = false;
            capabilities = null;
            return false;
        }

        if (descriptor == PerformativeCode.Coordinator)
        {
            address = null;
            durability = 0;
            isCoordinator = true;
            capabilities = target.ReadSymbolArray();
            return true;
        }

        isCoordinator = false;
        address = target.ReadText();
        durability = target.ReadUInt32() ?? 0;
        target.Skip(4);
        capabilities = target.ReadSymbolArray();
        return true;
    }
}
