using System;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Settings of an <see cref="AmqpRequester"/>.</summary>
public sealed record AmqpRequesterOptions
{
    /// <summary>
    /// Gets the default target address for requests. When <see langword="null"/>, each request message must set
    /// <see cref="Core.Messages.AmqpProperties.To"/>.
    /// </summary>
    public AmqpAddress? Address { get; init; }

    /// <summary>
    /// Gets an explicit reply-to queue address. When <see langword="null"/>, the requester attaches a dynamic
    /// RabbitMQ direct reply-to receiver (<c>rabbitmq:volatile-queue</c>).
    /// </summary>
    public AmqpAddress? ReplyToAddress { get; init; }

    /// <summary>Gets the credit granted on the reply receiver link.</summary>
    public int Credit { get; init; } = 100;

    /// <summary>
    /// Gets the default timeout for each request. When <see langword="null"/>,
    /// <see cref="AmqpClientOptions.RequestTimeout"/> is used.
    /// </summary>
    public TimeSpan? RequestTimeout { get; init; }

    /// <summary>Throws when a setting is not usable.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Credit);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(Credit, 1 << 20);
        if (RequestTimeout is { } timeout)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero, nameof(RequestTimeout));
        }
    }
}
