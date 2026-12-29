using System.Reflection;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Creates the methods of the connection class, which are sent on channel 0.</summary>
internal static class ConnectionMethods
{
    private static readonly string Version =
        typeof(ConnectionMethods).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()
            ?.InformationalVersion
        ?? "0";

    public static AmqpMap CreateClientProperties(string? clientName)
    {
        var properties = new AmqpMap
        {
            {
                "product", "AdaskoTheBeAsT.Hare"
            },
            {
                "version", Version
            },
            {
                "platform", RuntimeInformation.FrameworkDescription
            },
            {
                "capabilities", new AmqpMap
                {
                    {
                        "publisher_confirms", true
                    },
                    {
                        "exchange_exchange_bindings", true
                    },
                    {
                        "basic.nack", true
                    },
                    {
                        "consumer_cancel_notify", true
                    },
                    {
                        "connection.blocked", true
                    },
                    {
                        "authentication_failure_close", true
                    },
                    {
                        "per_consumer_qos", true
                    },
                }
            },
        };
        if (clientName is not null)
        {
            properties.Add("connection_name", clientName);
        }

        return properties;
    }

    public static MethodCall StartOk(
        AmqpMap clientProperties,
        string mechanism,
        byte[] response) =>
        new(
            "connection.start-ok",
            MethodIds.ConnectionStartOk,
            MethodIds.ConnectionTune,
            writer =>
            {
                FieldTableWriter.WriteTable(writer, clientProperties);
                writer.WriteShortString(mechanism);
                writer.WriteLongBytes(response);
                writer.WriteShortString("en_US");
            });

    public static MethodCall TuneOk(TuneSettings settings) =>
        new(
            "connection.tune-ok",
            MethodIds.ConnectionTuneOk,
            WriteArguments: writer =>
            {
                writer.WriteUInt16(settings.MaxChannels);
                writer.WriteUInt32((uint)settings.MaxFrameSize);
                writer.WriteUInt16(settings.HeartbeatSeconds);
            });

    public static MethodCall Open(string virtualHost) =>
        new(
            "connection.open",
            MethodIds.ConnectionOpen,
            MethodIds.ConnectionOpenOk,
            writer =>
            {
                writer.WriteShortString(virtualHost);
                writer.WriteShortString(string.Empty);
                writer.WriteBits(false);
            });

    public static MethodCall UpdateSecret(
        string secret,
        string reason) =>
        new(
            "connection.update-secret",
            MethodIds.ConnectionUpdateSecret,
            MethodIds.ConnectionUpdateSecretOk,
            writer =>
            {
                writer.WriteLongString(secret);
                writer.WriteShortString(reason);
            });

    public static MethodCall Close() =>
        new(
            "connection.close",
            MethodIds.ConnectionClose,
            MethodIds.ConnectionCloseOk,
            writer =>
            {
                writer.WriteUInt16(ReplyCodes.Success);
                writer.WriteShortString("Closed by the client.");
                writer.WriteUInt32(0);
            });

    public static MethodCall CloseOk() => new("connection.close-ok", MethodIds.ConnectionCloseOk);
}
