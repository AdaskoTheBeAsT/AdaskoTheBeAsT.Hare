using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Handles one message.</summary>
/// <param name="delivery">The message. It is valid only until the returned task finishes.</param>
/// <param name="cancellationToken">Canceled when a closing consumer has waited long enough for the handler.</param>
public delegate ValueTask Amqp091MessageHandler(
    Amqp091Delivery delivery,
    CancellationToken cancellationToken);
