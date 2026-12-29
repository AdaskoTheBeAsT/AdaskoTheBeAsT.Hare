using System;
using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Settings of an <see cref="AmqpConsumer"/>.</summary>
public sealed record AmqpConsumerOptions
{
    public AmqpConsumerOptions(string queue)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        Queue = queue;
    }

    public string Queue { get; }

    /// <summary>Gets how many messages without a decision the broker may hand to this consumer.</summary>
    public int Credit { get; init; } = 100;

    /// <summary>Gets how many handlers run at the same time. With 1, messages are processed in order.</summary>
    public int Concurrency { get; init; } = 1;

    public AmqpSettleMode SettleMode { get; init; } = AmqpSettleMode.OnSuccess;

    public AmqpHandlerErrorAction OnHandlerError { get; init; } = AmqpHandlerErrorAction.Requeue;

    /// <summary>Gets the priority. The broker prefers consumers with a higher number.</summary>
    public int? Priority { get; init; }

    /// <summary>
    /// Gets how long this consumer may keep a message without a decision. After that the broker gives the message to
    /// another consumer, and this one gets no more messages until it settles the old one. It needs RabbitMQ 4.3 and a
    /// quorum queue.
    /// </summary>
    public TimeSpan? ConsumerTimeout { get; init; }

    /// <summary>
    /// Gets where a stream consumer starts. After a reconnect it goes on after the last message it got.
    /// </summary>
    public AmqpStreamOffset? StreamOffset { get; init; }

    /// <summary>
    /// Gets the filter values of a stream. The broker skips whole blocks without them, so other messages can still
    /// arrive.
    /// </summary>
    public IReadOnlyList<string> StreamFilter { get; init; } = [];

    /// <summary>Gets a value indicating whether messages without a filter value arrive too.</summary>
    public bool MatchUnfiltered { get; init; }

    /// <summary>
    /// Gets the values that the properties of a stream message must have, for example <c>subject</c>. A text that starts
    /// with <c>&amp;p:</c> or <c>&amp;s:</c> matches the start or the end.
    /// </summary>
    public AmqpMap? PropertiesFilter { get; init; }

    /// <summary>Gets the values that the application properties of a stream message must have.</summary>
    public AmqpMap? ApplicationPropertiesFilter { get; init; }

    /// <summary>Gets a SQL condition for stream messages. It needs RabbitMQ 4.2 and excludes the property filters.</summary>
    public string? SqlFilter { get; init; }

    /// <summary>
    /// Gets a callback for queues with a single active consumer. It runs outside of the connection and never twice at
    /// the same time. Only quorum queues send the state.
    /// </summary>
    public AmqpActiveStateHandler? OnActiveChanged { get; init; }

    /// <summary>
    /// Gets an optional stable AMQP 1.0 link name. When <see cref="LinkRecovery"/> is enabled and this is
    /// <see langword="null"/>, a stable name is generated once and reused across reconnects.
    /// </summary>
    public string? LinkName { get; init; }

    /// <summary>
    /// Gets a value indicating whether AMQP 1.0 link recovery (<c>unsettled-state</c> durability and <c>unsettled</c>
    /// map reconciliation across reconnects and link suspensions) is enabled.
    /// </summary>
    public bool LinkRecovery { get; init; }

    /// <summary>Throws when a setting is not usable.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Credit);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(Credit, 1 << 20);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Concurrency);
        ArgumentNullException.ThrowIfNull(StreamFilter);
        if (LinkName is not null
            && string.IsNullOrWhiteSpace(LinkName))
        {
            throw new ArgumentException("The link name must not be empty or whitespace.");
        }

        if (ConsumerTimeout is { } timeout)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero, nameof(ConsumerTimeout));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(
                timeout.TotalMilliseconds,
                uint.MaxValue,
                nameof(ConsumerTimeout));
        }

        if (SqlFilter is not null
            && (PropertiesFilter is not null || ApplicationPropertiesFilter is not null))
        {
            throw new ArgumentException("A SQL filter and property filters exclude each other.");
        }
    }
}
