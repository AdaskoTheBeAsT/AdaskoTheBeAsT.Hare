using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>What a broker answers to requests.</summary>
internal sealed class BrokerScript
{
    private const ushort ResponseFlag = 0x8000;
    private const ushort Ok = 1;
    private const ushort StreamDoesNotExist = 2;
    private const ushort NoOffset = 19;

    public string Version { get; set; } = "4.4.2";

    public string[] Mechanisms { get; set; } = ["PLAIN", "AMQPLAIN"];

    public uint FrameMax { get; set; } = 1024 * 1024;

    public uint HeartbeatSeconds { get; set; } = 60;

    public ushort PublishVersion { get; set; } = 2;

    public bool ResolvesOffsets { get; set; } = true;

    public ulong ResolvedOffset { get; set; }

    public string[] Partitions { get; set; } = [];

    public string[] Route { get; set; } = [];

    /// <summary>Gets the hosts of the nodes. The first one is the leader of every stream.</summary>
    public string[] Nodes { get; init; } = ["node0"];

    /// <summary>Gets codes that replace the normal answer, by command.</summary>
    public ConcurrentDictionary<ushort, ushort> Codes { get; } = new();

    public ConcurrentDictionary<string, bool> MissingStreams { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, ulong> StoredOffsets { get; } = new(StringComparer.Ordinal);

    public ConcurrentDictionary<string, ulong> Sequences { get; } = new(StringComparer.Ordinal);

    public static string KeyOf(
        string reference,
        string stream) =>
        $"{reference}@{stream}";

    public static byte[] Respond(
        ClientFrame request,
        ushort code,
        Action<WireWriter>? content = null)
    {
        var writer = new WireWriter().U32(request.CorrelationId).U16(code);
        content?.Invoke(writer);
        return WireWriter.Frame((ushort)(request.Key | ResponseFlag), writer);
    }

    public byte[] CreateTune() =>
        WireWriter.Frame(StreamCommandKey.Tune, new WireWriter().U32(FrameMax).U32(HeartbeatSeconds));

    /// <summary>Returns the frames that answer a request, or nothing for a frame that has no answer.</summary>
    public IEnumerable<byte[]> Answer(ClientFrame request)
    {
        if (Codes.TryGetValue(request.Key, out var code))
        {
            return [Respond(request, code)];
        }

        return request.Key switch
        {
            StreamCommandKey.PeerProperties => [Respond(request, Ok, WriteProperties)],
            StreamCommandKey.SaslHandshake => [Respond(request, Ok, writer => writer.Strings(Mechanisms))],
            StreamCommandKey.SaslAuthenticate => [Respond(request, Ok), CreateTune()],
            StreamCommandKey.Open => [Respond(request, Ok, writer => writer.U32(0))],
            StreamCommandKey.ExchangeCommandVersions => [Respond(request, Ok, WriteVersions)],
            StreamCommandKey.Metadata => [RespondMetadata(request)],
            StreamCommandKey.QueryOffset => [RespondStoredOffset(request)],
            StreamCommandKey.QueryPublisherSequence => [RespondSequence(request)],
            StreamCommandKey.ResolveOffsetSpec => [Respond(request, Ok, writer => writer.U16(4).U64(ResolvedOffset))],
            StreamCommandKey.Partitions => [Respond(request, Ok, writer => writer.Strings(Partitions))],
            StreamCommandKey.Route => [Respond(request, Ok, writer => writer.Strings(Route))],
            StreamCommandKey.StreamStats => [Respond(request, Ok, WriteStatistics)],
            StreamCommandKey.DeclarePublisher or StreamCommandKey.DeletePublisher or StreamCommandKey.Subscribe
                or StreamCommandKey.Unsubscribe or StreamCommandKey.Create or StreamCommandKey.Delete
                or StreamCommandKey.CreateSuperStream or StreamCommandKey.DeleteSuperStream
                or StreamCommandKey.Close => [Respond(request, Ok)],
            _ => [],
        };
    }

    private static void WriteStatistics(WireWriter writer) =>
        writer.U32(2).Str("first_chunk_id").U64(7).Str("committed_chunk_id").U64(ulong.MaxValue);

    private void WriteProperties(WireWriter writer) =>
        writer.U32(2).Str("product").Str("RabbitMQ").Str("version").Str(Version);

    private void WriteVersions(WireWriter writer)
    {
        var keys = Enumerable.Range(1, ResolvesOffsets ? 0x1f : 0x1e).ToArray();
        writer.U32((uint)keys.Length);
        foreach (var key in keys)
        {
            writer.U16((ushort)key).U16(1).U16(key == StreamCommandKey.Publish ? PublishVersion : (ushort)1);
        }
    }

    private byte[] RespondMetadata(ClientFrame request)
    {
        var streams = request.ReadRequest().Strings();
        var writer = new WireWriter().U32(request.CorrelationId).U32((uint)Nodes.Length);
        for (var i = 0; i < Nodes.Length; i++)
        {
            writer.U16((ushort)i).Str(Nodes[i]).U32(5552);
        }

        writer.U32((uint)streams.Length);
        foreach (var stream in streams)
        {
            var isMissing = MissingStreams.ContainsKey(stream);
            writer.Str(stream).U16(isMissing ? StreamDoesNotExist : Ok).U16(isMissing ? ushort.MaxValue : (ushort)0);
            var replicas = isMissing ? 0 : Nodes.Length - 1;
            writer.U32((uint)replicas);
            for (var i = 1; i <= replicas; i++)
            {
                writer.U16((ushort)i);
            }
        }

        return WireWriter.Frame(StreamCommandKey.Metadata | ResponseFlag, writer);
    }

    private byte[] RespondStoredOffset(ClientFrame request)
    {
        var reader = request.ReadRequest();
        return StoredOffsets.TryGetValue(KeyOf(reader.Str(), reader.Str()), out var offset)
            ? Respond(request, Ok, writer => writer.U64(offset))
            : Respond(request, NoOffset, writer => writer.U64(0));
    }

    private byte[] RespondSequence(ClientFrame request)
    {
        var reader = request.ReadRequest();
        var id = Sequences.GetValueOrDefault(KeyOf(reader.Str(), reader.Str()));
        return Respond(request, Ok, writer => writer.U64(id));
    }
}
