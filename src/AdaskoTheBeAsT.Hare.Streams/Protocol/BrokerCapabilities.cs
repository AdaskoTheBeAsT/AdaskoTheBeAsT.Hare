using System;
using System.Buffers;
using System.Collections.Generic;
using System.Linq;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>What the broker of one connection can do.</summary>
internal sealed class BrokerCapabilities
{
    private static readonly Version CommandExchangeVersion = new(3, 11);
    private static readonly Version SecretRefreshVersion = new(3, 13);
    private static readonly SearchValues<char> VersionCharacters = SearchValues.Create("0123456789.");

    private readonly Dictionary<ushort, CommandVersionRange> _commands;

    public BrokerCapabilities(
        string brokerVersion,
        IEnumerable<CommandVersionRange> commands)
    {
        BrokerVersion = brokerVersion;
        _commands = commands.DistinctBy(command => command.Key).ToDictionary(command => command.Key);
    }

    /// <summary>
    /// Gets the commands to announce. The broker sends deliveries with the committed offset only to a client that
    /// announces version 2.
    /// </summary>
    public static IReadOnlyList<CommandVersionRange> Client { get; } =
    [
        .. Enumerable.Range(StreamCommandKey.DeclarePublisher, StreamCommandKey.ResolveOffsetSpec)
            .Select(ToClientRange),
    ];

    public string BrokerVersion { get; }

    public bool SupportsFiltering => Supports(StreamCommandKey.Publish, version: 2);

    public bool SupportsOffsetResolution => Supports(StreamCommandKey.ResolveOffsetSpec, version: 1);

    public bool SupportsSecretRefresh => IsAtLeast(BrokerVersion, SecretRefreshVersion);

    /// <summary>Tells whether the broker knows the command that asks for all others. Older ones close the connection.</summary>
    public static bool CanExchangeCommands(string brokerVersion) => IsAtLeast(brokerVersion, CommandExchangeVersion);

    private static CommandVersionRange ToClientRange(int key) =>
        new((ushort)key, Minimum: 1, (ushort)(key is StreamCommandKey.Publish or StreamCommandKey.Deliver ? 2 : 1));

    private static bool IsAtLeast(
        string brokerVersion,
        Version minimum)
    {
        var length = brokerVersion.AsSpan().IndexOfAnyExcept(VersionCharacters);
        var numbers = length < 0 ? brokerVersion : brokerVersion[..length];

        // A build without a readable version is a development build, which is newer than any release.
        return !Version.TryParse(numbers.TrimEnd('.'), out var version) || version >= minimum;
    }

    private bool Supports(
        ushort key,
        ushort version) =>
        _commands.TryGetValue(key, out var range) && range.Minimum <= version && version <= range.Maximum;
}
