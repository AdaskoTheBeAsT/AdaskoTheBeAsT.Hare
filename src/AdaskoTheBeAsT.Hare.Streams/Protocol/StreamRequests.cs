using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>The commands that the broker answers. Each method holds the layout of its request and its response.</summary>
internal static class StreamRequests
{
    private const ushort NoBroker = ushort.MaxValue;

    public static Task<bool> DeclarePublisherAsync(
        this IStreamRequestChannel channel,
        byte publisherId,
        string? reference,
        string stream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.DeclarePublisher,
            (publisherId, reference, stream),
            static (
                writer,
                request) =>
            {
                writer.WriteByte(request.publisherId);

                // The broker closes the connection when the string is null, although the protocol allows it.
                StreamFrameWriter.WriteString(writer, request.reference ?? string.Empty);
                StreamFrameWriter.WriteString(writer, request.stream);
            },
            ReadNothing,
            cancellationToken);

    public static Task<ulong> QueryPublisherSequenceAsync(
        this IStreamRequestChannel channel,
        string reference,
        string stream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.QueryPublisherSequence,
            (reference, stream),
            static (
                writer,
                request) =>
            {
                StreamFrameWriter.WriteString(writer, request.reference);
                StreamFrameWriter.WriteString(writer, request.stream);
            },
            static (ref reader) => reader.ReadUInt64(),
            cancellationToken);

    public static Task<bool> DeletePublisherAsync(
        this IStreamRequestChannel channel,
        byte publisherId,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.DeletePublisher,
            publisherId,
            static (
                writer,
                id) => writer.WriteByte(id),
            ReadNothing,
            cancellationToken);

    public static Task<bool> SubscribeAsync(
        this IStreamRequestChannel channel,
        byte subscriptionId,
        string stream,
        StreamOffset offset,
        ushort credit,
        IReadOnlyCollection<KeyValuePair<string, string>> properties,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Subscribe,
            (subscriptionId, stream, offset, credit, properties),
            static (
                writer,
                request) =>
            {
                writer.WriteByte(request.subscriptionId);
                StreamFrameWriter.WriteString(writer, request.stream);
                request.offset.Write(writer);
                writer.WriteUInt16(request.credit);
                StreamFrameWriter.WriteStringMap(writer, request.properties);
            },
            ReadNothing,
            cancellationToken);

    public static Task<bool> UnsubscribeAsync(
        this IStreamRequestChannel channel,
        byte subscriptionId,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Unsubscribe,
            subscriptionId,
            static (
                writer,
                id) => writer.WriteByte(id),
            ReadNothing,
            cancellationToken);

    /// <summary>Returns the stored offset, or <see langword="null"/> when none was stored.</summary>
    public static async Task<ulong?> QueryOffsetAsync(
        this IStreamRequestChannel channel,
        string reference,
        string stream,
        CancellationToken cancellationToken)
    {
        try
        {
            return await channel.RequestAsync(
                    StreamCommandKey.QueryOffset,
                    (reference, stream),
                    static (
                        writer,
                        request) =>
                    {
                        StreamFrameWriter.WriteString(writer, request.reference);
                        StreamFrameWriter.WriteString(writer, request.stream);
                    },
                    static (ref reader) => reader.ReadUInt64(),
                    cancellationToken)
                .ConfigureAwait(false);
        }
        catch (BrokerException exception) when (exception.Code == (int)StreamResponseCode.NoOffset)
        {
            return null;
        }
    }

    /// <summary>Returns the concrete offset of a place, or <see langword="null"/> when the stream has none.</summary>
    public static async Task<ulong?> ResolveOffsetAsync(
        this IStreamRequestChannel channel,
        string stream,
        StreamOffset offset,
        CancellationToken cancellationToken)
    {
        try
        {
            return await channel.RequestAsync(
                    StreamCommandKey.ResolveOffsetSpec,
                    (stream, offset),
                    static (
                        writer,
                        request) =>
                    {
                        StreamFrameWriter.WriteString(writer, request.stream);
                        request.offset.Write(writer);
                        StreamFrameWriter.WriteStringMap(writer, []);
                    },
                    ReadResolvedOffset,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        catch (BrokerException exception) when (exception.Code == (int)StreamResponseCode.NoOffset)
        {
            return null;
        }
    }

    /// <summary>
    /// Creates a stream and returns <see langword="true"/>, or returns <see langword="false"/> when it already exists with
    /// the same arguments. The broker uses another error code when the arguments are different.
    /// </summary>
    public static async Task<bool> CreateAsync(
        this IStreamRequestChannel channel,
        string stream,
        IReadOnlyCollection<KeyValuePair<string, string>> arguments,
        CancellationToken cancellationToken)
    {
        try
        {
            return await channel.RequestAsync(
                    StreamCommandKey.Create,
                    (stream, arguments),
                    static (
                        writer,
                        request) =>
                    {
                        StreamFrameWriter.WriteString(writer, request.stream);
                        StreamFrameWriter.WriteStringMap(writer, request.arguments);
                    },
                    ReadNothing,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        catch (BrokerException exception) when (exception.Code == (int)StreamResponseCode.StreamAlreadyExists)
        {
            return false;
        }
    }

    public static Task<bool> DeleteAsync(
        this IStreamRequestChannel channel,
        string stream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Delete,
            stream,
            static (
                writer,
                name) => StreamFrameWriter.WriteString(writer, name),
            ReadNothing,
            cancellationToken);

    public static Task<bool> CreateSuperStreamAsync(
        this IStreamRequestChannel channel,
        string superStream,
        IReadOnlyCollection<string> partitions,
        IReadOnlyCollection<string> bindingKeys,
        IReadOnlyCollection<KeyValuePair<string, string>> arguments,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.CreateSuperStream,
            (superStream, partitions, bindingKeys, arguments),
            static (
                writer,
                request) =>
            {
                StreamFrameWriter.WriteString(writer, request.superStream);
                StreamFrameWriter.WriteStringArray(writer, request.partitions);
                StreamFrameWriter.WriteStringArray(writer, request.bindingKeys);
                StreamFrameWriter.WriteStringMap(writer, request.arguments);
            },
            ReadNothing,
            cancellationToken);

    public static Task<bool> DeleteSuperStreamAsync(
        this IStreamRequestChannel channel,
        string superStream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.DeleteSuperStream,
            superStream,
            static (
                writer,
                name) => StreamFrameWriter.WriteString(writer, name),
            ReadNothing,
            cancellationToken);

    public static Task<Dictionary<string, StreamMetadata>> GetMetadataAsync(
        this IStreamRequestChannel channel,
        IReadOnlyCollection<string> streams,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Metadata,
            streams,
            static (
                writer,
                names) => StreamFrameWriter.WriteStringArray(writer, names),
            ReadMetadata,
            cancellationToken);

    public static Task<string[]> GetPartitionsAsync(
        this IStreamRequestChannel channel,
        string superStream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Partitions,
            superStream,
            static (
                writer,
                name) => StreamFrameWriter.WriteString(writer, name),
            static (ref reader) => reader.ReadStringArray(),
            cancellationToken);

    public static Task<string[]> GetRouteAsync(
        this IStreamRequestChannel channel,
        string routingKey,
        string superStream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Route,
            (routingKey, superStream),
            static (
                writer,
                request) =>
            {
                StreamFrameWriter.WriteString(writer, request.routingKey);
                StreamFrameWriter.WriteString(writer, request.superStream);
            },
            static (ref reader) => reader.ReadStringArray(),
            cancellationToken);

    public static Task<Dictionary<string, long>> GetStatisticsAsync(
        this IStreamRequestChannel channel,
        string stream,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.StreamStats,
            stream,
            static (
                writer,
                name) => StreamFrameWriter.WriteString(writer, name),
            ReadStatistics,
            cancellationToken);

    public static Task<Dictionary<string, string>> ExchangePropertiesAsync(
        this IStreamRequestChannel channel,
        IReadOnlyCollection<KeyValuePair<string, string>> properties,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.PeerProperties,
            properties,
            StreamFrameWriter.WriteStringMap,
            static (ref reader) => reader.ReadStringMap(),
            cancellationToken);

    public static Task<string[]> GetSaslMechanismsAsync(
        this IStreamRequestChannel channel,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.SaslHandshake,
            0,
            static (
                _,
                _) =>
            {
            },
            static (ref reader) => reader.ReadStringArray(),
            cancellationToken);

    public static Task<bool> AuthenticateAsync(
        this IStreamRequestChannel channel,
        string mechanism,
        byte[] response,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.SaslAuthenticate,
            (mechanism, response),
            static (
                writer,
                request) =>
            {
                StreamFrameWriter.WriteString(writer, request.mechanism);
                writer.WriteInt32(request.response.Length);
                writer.WriteBytes(request.response);
            },
            ReadNothing,
            cancellationToken);

    public static Task<Dictionary<string, string>> OpenAsync(
        this IStreamRequestChannel channel,
        string virtualHost,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.Open,
            virtualHost,
            static (
                writer,
                name) => StreamFrameWriter.WriteString(writer, name),
            static (ref reader) => reader.Remaining == 0
                ? [with(StringComparer.Ordinal)]
                : reader.ReadStringMap(),
            cancellationToken);

    public static Task<CommandVersionRange[]> ExchangeCommandVersionsAsync(
        this IStreamRequestChannel channel,
        IReadOnlyList<CommandVersionRange> commands,
        CancellationToken cancellationToken) =>
        channel.RequestAsync(
            StreamCommandKey.ExchangeCommandVersions,
            commands,
            WriteCommandVersions,
            ReadCommandVersions,
            cancellationToken);

    /// <summary>Writes the content of a close request.</summary>
    public static void WriteClose(
        PooledBufferWriter writer,
        string reason)
    {
        writer.WriteUInt16((ushort)StreamResponseCode.Ok);
        StreamFrameWriter.WriteString(writer, reason);
    }

    /// <summary>Accepts any content, so a later protocol version may add fields.</summary>
    public static bool ReadNothing(ref StreamFrameReader reader) => reader.Remaining >= 0;

    private static void WriteCommandVersions(
        PooledBufferWriter writer,
        IReadOnlyList<CommandVersionRange> commands)
    {
        writer.WriteInt32(commands.Count);
        foreach (var command in commands)
        {
            writer.WriteUInt16(command.Key);
            writer.WriteUInt16(command.Minimum);
            writer.WriteUInt16(command.Maximum);
        }
    }

    private static CommandVersionRange[] ReadCommandVersions(ref StreamFrameReader reader)
    {
        var commands = new CommandVersionRange[reader.ReadArrayLength(3 * sizeof(ushort))];
        for (var i = 0; i < commands.Length; i++)
        {
            commands[i] = new CommandVersionRange(reader.ReadUInt16(), reader.ReadUInt16(), reader.ReadUInt16());
        }

        return commands;
    }

    private static ulong? ReadResolvedOffset(ref StreamFrameReader reader)
    {
        var kind = (StreamOffsetKind)reader.ReadUInt16();
        return kind == StreamOffsetKind.Offset
            ? reader.ReadUInt64()
            : throw new HareProtocolException($"The broker resolved an offset to the kind '{kind}'.");
    }

    private static Dictionary<string, long> ReadStatistics(ref StreamFrameReader reader)
    {
        var count = reader.ReadArrayLength(sizeof(ushort) + sizeof(long));
        var statistics = new Dictionary<string, long>(count, StringComparer.Ordinal);
        for (var i = 0; i < count; i++)
        {
            var name = reader.ReadRequiredString();
            statistics[name] = reader.ReadInt64();
        }

        return statistics;
    }

    private static Dictionary<string, StreamMetadata> ReadMetadata(ref StreamFrameReader reader)
    {
        var brokerCount = reader.ReadArrayLength((2 * sizeof(ushort)) + sizeof(uint));
        var brokers = new Dictionary<ushort, HareEndpoint>(brokerCount);
        for (var i = 0; i < brokerCount; i++)
        {
            var reference = reader.ReadUInt16();
            brokers[reference] = ReadEndpoint(ref reader);
        }

        var streamCount = reader.ReadArrayLength((3 * sizeof(ushort)) + sizeof(uint));
        var streams = new Dictionary<string, StreamMetadata>(streamCount, StringComparer.Ordinal);
        for (var i = 0; i < streamCount; i++)
        {
            var name = reader.ReadRequiredString();
            streams[name] = ReadStreamMetadata(ref reader, brokers);
        }

        return streams;
    }

    private static HareEndpoint ReadEndpoint(ref StreamFrameReader reader)
    {
        var host = reader.ReadRequiredString();
        var port = reader.ReadUInt32();
        return string.IsNullOrWhiteSpace(host) || port is 0 or > ushort.MaxValue
            ? throw new HareProtocolException("The broker sent metadata with an address that is not valid.")
            : new HareEndpoint(host, (int)port);
    }

    private static StreamMetadata ReadStreamMetadata(
        ref StreamFrameReader reader,
        Dictionary<ushort, HareEndpoint> brokers)
    {
        var code = (StreamResponseCode)reader.ReadUInt16();
        var leader = reader.ReadUInt16();
        var replicaCount = reader.ReadArrayLength(sizeof(ushort));
        var replicas = new List<HareEndpoint>(replicaCount);
        for (var i = 0; i < replicaCount; i++)
        {
            if (brokers.TryGetValue(reader.ReadUInt16(), out var replica))
            {
                replicas.Add(replica);
            }
        }

        return new StreamMetadata(code, leader == NoBroker ? null : brokers.GetValueOrDefault(leader), replicas);
    }
}
