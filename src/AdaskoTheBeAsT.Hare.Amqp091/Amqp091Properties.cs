using System;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>The properties of a message. One instance can be used for many messages, as long as nobody changes it.</summary>
public sealed class Amqp091Properties
{
    private const byte Transient = 1;
    private const byte Durable = 2;

    /// <summary>Gets or sets the MIME type of the body.</summary>
    public string? ContentType { get; set; }

    /// <summary>Gets or sets how the body is encoded, for example <c>gzip</c>.</summary>
    public string? ContentEncoding { get; set; }

    /// <summary>Gets or sets the headers of the application.</summary>
    public AmqpMap? Headers { get; set; }

    /// <summary>Gets or sets the delivery mode: 1 for transient, 2 for persistent.</summary>
    public byte? DeliveryMode { get; set; }

    /// <summary>Gets or sets a value indicating whether a durable queue keeps the message when the broker restarts.</summary>
    public bool Persistent
    {
        get
        {
            return DeliveryMode == Durable;
        }

        set
        {
            DeliveryMode = value ? Durable : Transient;
        }
    }

    /// <summary>Gets or sets the priority. The queue must have <c>x-max-priority</c>.</summary>
    public byte? Priority { get; set; }

    /// <summary>Gets or sets the identifier that connects a reply with its request.</summary>
    public string? CorrelationId { get; set; }

    /// <summary>Gets or sets the queue for replies.</summary>
    public string? ReplyTo { get; set; }

    /// <summary>
    /// Gets or sets the milliseconds after which the queue drops the message, as decimal digits. See
    /// <see cref="TimeToLive"/>.
    /// </summary>
    public string? Expiration { get; set; }

    /// <summary>
    /// Gets or sets <see cref="Expiration"/> as a duration in whole milliseconds. It is <see langword="null"/> when
    /// the text is not a number.
    /// </summary>
    public TimeSpan? TimeToLive
    {
        get
        {
            return uint.TryParse(Expiration, NumberStyles.None, CultureInfo.InvariantCulture, out var milliseconds)
                ? TimeSpan.FromMilliseconds(milliseconds)
                : null;
        }

        set
        {
            if (value is not { } duration)
            {
                Expiration = null;
                return;
            }

            ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.Zero, nameof(value));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(duration.TotalMilliseconds, uint.MaxValue, nameof(value));
            Expiration = ((long)duration.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);
        }
    }

    /// <summary>Gets or sets the identifier of the message.</summary>
    public string? MessageId { get; set; }

    /// <summary>
    /// Gets or sets the timestamp as it is sent: the seconds since 1970-01-01 UTC. The broker does not check it, so a
    /// received value can be anything.
    /// </summary>
    public long? UnixTimestamp { get; set; }

    /// <summary>
    /// Gets or sets <see cref="UnixTimestamp"/> as a date. It is <see langword="null"/> when the number is not a valid
    /// date.
    /// </summary>
    public DateTimeOffset? Timestamp
    {
        get
        {
            if (UnixTimestamp is not { } seconds
                || seconds < DateTimeOffset.MinValue.ToUnixTimeSeconds()
                || seconds > DateTimeOffset.MaxValue.ToUnixTimeSeconds())
            {
                return null;
            }

            return DateTimeOffset.FromUnixTimeSeconds(seconds);
        }

        set
        {
            UnixTimestamp = value?.ToUnixTimeSeconds();
        }
    }

    /// <summary>Gets or sets the kind of message, in the words of the application.</summary>
    public string? Type { get; set; }

    /// <summary>Gets or sets the user. The broker refuses a name that is not the user of the connection.</summary>
    public string? UserId { get; set; }

    /// <summary>Gets or sets the name of the application that sent the message.</summary>
    public string? AppId { get; set; }

    /// <summary>Gets or sets the deprecated cluster identifier. It exists only to pass messages on unchanged.</summary>
    public string? ClusterId { get; set; }
}
