using System;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>What a router needs to choose the partition of one message.</summary>
/// <param name="SuperStream">The super stream.</param>
/// <param name="RoutingKey">The key that the publish call got.</param>
/// <param name="Partitions">All partitions in their order.</param>
/// <param name="Topology">For routers that ask the broker.</param>
[StructLayout(LayoutKind.Auto)]
public readonly record struct PartitionRoutingContext(
    string SuperStream,
    string RoutingKey,
    ReadOnlyMemory<string> Partitions,
    IStreamTopology Topology);
