using System;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Messages;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp091.Connections;

/// <summary>What the parts of one connection share.</summary>
internal sealed class ConnectionContext
{
    public ConnectionContext(
        FrameConnection frames,
        Amqp091ClientOptions options,
        TimeProvider timeProvider,
        ILogger logger,
        HareMetrics metrics)
    {
        Frames = frames;
        Options = options;
        TimeProvider = timeProvider;
        Logger = logger;
        Metrics = metrics;
        MaxFrameSize = options.MaxFrameSize;
        Control = new ControlChannel(this);
    }

    public FrameConnection Frames { get; }

    public Amqp091ClientOptions Options { get; }

    public TimeProvider TimeProvider { get; }

    public ILogger Logger { get; }

    public HareMetrics Metrics { get; }

    public ControlChannel Control { get; }

    public ChannelRegistry Channels { get; } = new();

    /// <summary>Gets the pause that <c>connection.blocked</c> causes.</summary>
    public PauseGate Blocked { get; } = new();

    /// <summary>Gets the names in deliveries. Only the read loop uses it.</summary>
    public Utf8StringCache Names { get; } = new();

    /// <summary>Gets or sets the negotiated frame size, with the envelope. It is set once, before the first channel.</summary>
    public int MaxFrameSize { get; set; }

    public AmqpMap ServerProperties { get; set; } = [];
}
