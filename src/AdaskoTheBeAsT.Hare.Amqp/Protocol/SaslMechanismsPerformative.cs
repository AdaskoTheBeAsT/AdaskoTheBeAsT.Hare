using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The SASL mechanisms that the broker offers.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct SaslMechanismsPerformative(IReadOnlyCollection<string> Names)
{
    public static SaslMechanismsPerformative Read(ref FieldReader fields)
    {
        var value = fields.ReadValue();
        if (value.TryGetString(out var single))
        {
            return new SaslMechanismsPerformative([single]);
        }

        if (value.Kind != AmqpValueKind.Array)
        {
            throw new HareProtocolException("The broker did not name its SASL mechanisms.");
        }

        var names = value.AsList()
            .Select(item => item.TryGetString(out var name)
                ? name
                : throw new HareProtocolException("The broker sent a SASL mechanism that is not a name."))
            .ToArray();
        return new SaslMechanismsPerformative(names);
    }
}
