using System;
using System.Globalization;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>Turns the close methods of the broker into exceptions.</summary>
internal static class BrokerErrors
{
    public static Amqp091BrokerException ReadClose(
        ref WireReader reader,
        string subject)
    {
        var code = reader.ReadUInt16();
        var text = reader.ReadShortString();
        var classId = reader.ReadUInt16();
        var methodId = reader.ReadUInt16();
        var separator = text.IndexOf(" - ", StringComparison.Ordinal);
        return new Amqp091BrokerException(
            string.Create(
                CultureInfo.InvariantCulture,
                $"The broker closed the {subject} with code {code}: {text}"))
        {
            Code = code,
            Condition = separator > 0 ? text[..separator] : null,
            IsTransient = ReplyCodes.IsTransient(code, text),
            ClassId = classId,
            MethodId = methodId,
        };
    }
}
