using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>The fixed names of the management node.</summary>
internal static class ManagementNode
{
    /// <summary>The reply address that stands for the link pair of the sender.</summary>
    public const string ReplyTo = "$me";

    private const string Address = "/management";
    private const string LinkName = "management-link-pair";

    public static LinkDefinition CreateLink(bool isReceiver) =>
        new()
        {
            Name = LinkName,
            IsReceiver = isReceiver,
            IsPreSettled = true,
            SourceAddress = Address,
            TargetAddress = Address,
            Properties = new AmqpMap
            {
                ["paired"] = true,
            },
        };
}
