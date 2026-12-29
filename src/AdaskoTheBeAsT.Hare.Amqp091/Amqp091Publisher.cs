using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Resilience;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// Publishes with confirms and survives reconnects. A message that was not sent yet waits for the next connection. It
/// can be used from several threads.
/// </summary>
/// <remarks>
/// An error of the broker, such as an exchange that does not exist, closes the channel of the publisher and fails every
/// message that waits for its confirm with a <see cref="BrokerException"/>. The next publish opens a new channel.
/// </remarks>
public sealed class Amqp091Publisher
    : IAmqp091Publisher,
        IAsyncDisposable
{
    private readonly ChannelSource _channels;
    private readonly bool _republish;
    private readonly Action<Amqp091Publisher> _onDisposed;

    internal Amqp091Publisher(
        ChannelSource channels,
        bool republish,
        Action<Amqp091Publisher> onDisposed)
    {
        _channels = channels;
        _republish = republish;
        _onDisposed = onDisposed;
    }

    public ValueTask PublishAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        var message = new Amqp091OutgoingMessage(exchange, routingKey, body, properties, mandatory);
        return !_republish && TrySend(message, cancellationToken, out var completion)
            ? completion
            : PublishSlowAsync(message, cancellationToken);
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken = default)
    {
        while (true)
        {
            var channel = await _channels.GetAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await channel.PublishAsync(messages, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception exception) when (CanSendAgain(exception))
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
        }
    }

    /// <summary>Waits for the open confirms for a limited time and closes the channel.</summary>
    public async ValueTask DisposeAsync()
    {
        await _channels.DisposeAsync().ConfigureAwait(false);
        _onDisposed(this);
    }

    /// <summary>Sends without waiting, so that the usual case needs no state machine.</summary>
    private bool TrySend(
        in Amqp091OutgoingMessage message,
        CancellationToken cancellationToken,
        out ValueTask completion)
    {
        completion = default;
        if (!_channels.TryGet(out var channel))
        {
            return false;
        }

        try
        {
            return channel.Publishes.TryPublish(message, cancellationToken, out completion);
        }
        catch (ConnectionClosedException)
        {
            // The channel ended just now and the message was not sent.
            return false;
        }
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishSlowAsync(
        Amqp091OutgoingMessage message,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var channel = await _channels.GetAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await channel.Publishes.PublishAsync(message, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception exception) when (CanSendAgain(exception))
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
        }
    }

    /// <summary>
    /// A <see cref="ConnectionClosedException"/> means that nothing was sent. With an unknown outcome the option
    /// decides.
    /// </summary>
    private bool CanSendAgain(Exception exception) =>
        exception is ConnectionClosedException
        || (exception is PublishOutcomeUnknownException && _republish && !_channels.IsDisposed);
}
