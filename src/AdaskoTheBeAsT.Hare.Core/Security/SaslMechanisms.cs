using System;
using System.Collections.Generic;
using System.Linq;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Chooses the SASL mechanism for a connection.</summary>
public static class SaslMechanisms
{
    /// <summary>Gets the default list, which contains only PLAIN.</summary>
    public static IReadOnlyList<ISaslMechanism> Default { get; } = [new PlainSaslMechanism()];

    /// <summary>Returns the first configured mechanism that the broker offers.</summary>
    public static ISaslMechanism Select(
        IReadOnlyList<ISaslMechanism> configured,
        IReadOnlyCollection<string> offered)
    {
        ArgumentNullException.ThrowIfNull(configured);
        ArgumentNullException.ThrowIfNull(offered);
        return configured.FirstOrDefault(m => offered.Contains(m.Name, StringComparer.Ordinal))
               ?? throw new AuthenticationFailedException(
                   $"No common SASL mechanism. Configured: {string.Join(", ", configured.Select(m => m.Name))}. "
                   + $"Offered by the broker: {string.Join(", ", offered)}.");
    }
}
