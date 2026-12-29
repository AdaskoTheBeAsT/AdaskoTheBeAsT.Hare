using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>
/// Handles one message. A consumer calls it for one message after the other, and a super stream consumer does so for each
/// partition at the same time. Do not wait here for the consumer or the client to close, because the close waits for the
/// handler.
/// </summary>
/// <param name="delivery">The message. The object and its body are valid only until the handler returns.</param>
/// <param name="cancellationToken">Is canceled when a close does not want to wait any longer.</param>
public delegate ValueTask StreamMessageHandler(
    StreamDelivery delivery,
    CancellationToken cancellationToken);
