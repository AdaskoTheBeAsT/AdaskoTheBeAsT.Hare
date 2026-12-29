using System;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A received message. The object and its body are reused for the next message, so they are valid only until the
/// handler returns. Copy what is needed longer, and use <see cref="Receipt"/> to settle later.
/// </summary>
public sealed class Amqp091Delivery
{
    private readonly IAmqp091Acknowledger _acknowledger;
    private readonly Action<HareProtocolException>? _onMalformed;
    private readonly Action? _onBeforeSettle;
    private InboundMessage _message;
    private ReadOnlyMemory<byte> _body;
    private Amqp091Properties? _properties;

    internal Amqp091Delivery(
        IAmqp091Acknowledger acknowledger,
        Action<HareProtocolException>? onMalformed,
        Action? onBeforeSettle = null)
    {
        _acknowledger = acknowledger;
        _onMalformed = onMalformed;
        _onBeforeSettle = onBeforeSettle;
    }

    public string ConsumerTag => _message.Method.ConsumerTag;

    /// <summary>Gets the number of the delivery on its channel.</summary>
    public ulong DeliveryTag => _message.Method.DeliveryTag;

    /// <summary>Gets a value indicating whether the broker delivered the message before.</summary>
    public bool Redelivered => _message.Method.Redelivered;

    public string Exchange => _message.Method.Exchange;

    public string RoutingKey => _message.Method.RoutingKey;

    /// <summary>Gets the content. Its memory is reused after the handler returned.</summary>
    public ReadOnlyMemory<byte> Body => _body;

    /// <summary>Gets the properties. They are decoded when they are read for the first time.</summary>
    public Amqp091Properties Properties => _properties ??= DecodeProperties();

    /// <summary>Gets a value indicating whether the message was settled through this object.</summary>
    public bool IsSettled { get; private set; }

    /// <summary>Gets a value that can settle the message after the handler returned.</summary>
    public Amqp091DeliveryReceipt Receipt => new(_acknowledger, DeliveryTag);

    /// <summary>Creates a delivery for the test of a handler.</summary>
    /// <param name="exchange">The exchange.</param>
    /// <param name="routingKey">The routing key.</param>
    /// <param name="body">The content.</param>
    /// <param name="properties">The properties.</param>
    /// <param name="acknowledger">Receives the calls that settle the message.</param>
    /// <param name="deliveryTag">The number that <paramref name="acknowledger"/> gets.</param>
    /// <param name="redelivered">Whether the message was delivered before.</param>
    public static Amqp091Delivery Create(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties properties,
        IAmqp091Acknowledger acknowledger,
        ulong deliveryTag = 1,
        bool redelivered = false)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        ArgumentNullException.ThrowIfNull(properties);
        ArgumentNullException.ThrowIfNull(acknowledger);
        var method = new ContentMethod(ContentKind.Delivery)
        {
            Exchange = exchange,
            RoutingKey = routingKey,
            DeliveryTag = deliveryTag,
            Redelivered = redelivered,
        };
        return new Amqp091Delivery(acknowledger, onMalformed: null)
        {
            _message = new InboundMessage(method, default, default),
            _body = body,
            _properties = properties,
        };
    }

    /// <summary>
    /// Tells the broker that the message was processed. A second attempt to settle the message throws an
    /// <see cref="InvalidOperationException"/>.
    /// </summary>
    public void Ack()
    {
        _onBeforeSettle?.Invoke();
        _acknowledger.Ack(DeliveryTag);
        IsSettled = true;
    }

    /// <summary>Tells the broker that the message was not processed.</summary>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    public void Nack(bool requeue = true)
    {
        _onBeforeSettle?.Invoke();
        _acknowledger.Nack(DeliveryTag, multiple: false, requeue);
        IsSettled = true;
    }

    /// <summary>
    /// Tells the broker that processing failed. Unlike <see cref="Nack"/>, a quorum queue counts it towards the
    /// delivery limit.
    /// </summary>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    public void Reject(bool requeue = true)
    {
        _onBeforeSettle?.Invoke();
        _acknowledger.Reject(DeliveryTag, requeue);
        IsSettled = true;
    }

    internal void Assign(in InboundMessage message)
    {
        _message = message;
        _body = message.Body.Memory;
        _properties = null;
        IsSettled = false;
    }

    internal void Clear()
    {
        _message = default;
        _body = default;
        _properties = null;
    }

    private Amqp091Properties DecodeProperties()
    {
        try
        {
            return PropertiesCodec.Read(_message.Properties.Memory.Span);
        }
        catch (HareProtocolException exception)
        {
            _onMalformed?.Invoke(exception);
            throw;
        }
    }
}
