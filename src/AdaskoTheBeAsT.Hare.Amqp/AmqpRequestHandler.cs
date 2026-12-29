using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// Handles a request message on an <see cref="AmqpResponder"/>. Return a reply message to publish it to the
/// request's <c>reply-to</c> address, or <see langword="null"/> to send no reply.
/// </summary>
public delegate ValueTask<AmqpMessage?> AmqpRequestHandler(
    AmqpDelivery request,
    CancellationToken cancellationToken);
