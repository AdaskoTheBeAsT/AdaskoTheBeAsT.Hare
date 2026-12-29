using System;
using System.Collections.Generic;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>The content of <c>connection.start</c>.</summary>
/// <param name="Properties">What the broker tells about itself.</param>
/// <param name="Mechanisms">The names of its SASL mechanisms.</param>
internal sealed record ServerGreeting(
    AmqpMap Properties,
    IReadOnlyCollection<string> Mechanisms)
{
    /// <summary>
    /// Gets a value indicating whether the broker answers wrong credentials with an error. Without it, the broker
    /// only closes the socket.
    /// </summary>
    public bool ReportsFailedLogin =>
        Properties.TryGetValue("capabilities", out var capabilities)
        && capabilities.Kind == AmqpValueKind.Map
        && capabilities.AsMap().TryGetValue("authentication_failure_close", out var value)
        && value.Kind == AmqpValueKind.Boolean
        && value.AsBoolean();

    public static ServerGreeting Read(ref WireReader reader)
    {
        var major = reader.ReadByte();
        var minor = reader.ReadByte();
        if (major != 0
            || minor != 9)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker speaks AMQP {major}-{minor}. This client needs 0-9."));
        }

        var properties = FieldTableReader.ReadTable(ref reader);
        var mechanisms = reader.ReadLongString().Split(' ', StringSplitOptions.RemoveEmptyEntries);
        _ = reader.ReadLongBytes();
        return new ServerGreeting(properties, mechanisms);
    }
}
