using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>
/// The management link pair of one connection. It is attached with the first request, and again when the broker closed
/// it.
/// </summary>
internal sealed class ManagementChannel : IManagementChannel
{
    private readonly ConnectionEngine _engine;
    private readonly Lock _gate = new();
    private ManagementLinkPair? _links;
    private long _requestNumber;

    public ManagementChannel(ConnectionEngine engine)
    {
        _engine = engine;
    }

    public async Task<ManagementResponse> RequestAsync(
        string method,
        string path,
        AmqpValue body,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var context = _engine.Context;
        var requestId = Interlocked.Increment(ref _requestNumber).ToString(CultureInfo.InvariantCulture);
        var message = Encode(requestId, method, path, body);
        var links = GetLinks();
        await links.Opened.WaitAsync(cancellationToken).ConfigureAwait(false);
        var response = links.SendAsync(requestId, message);
        try
        {
            return await response
                .WaitAsync(context.Options.RequestTimeout, context.TimeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            throw new TimeoutException($"The broker did not answer {method} {path} in time.", exception);
        }
        finally
        {
            links.Forget(requestId);
        }
    }

    private static OutboundMessage Encode(
        string requestId,
        string method,
        string path,
        AmqpValue body)
    {
        var message = new AmqpMessage
        {
            Properties = new AmqpProperties
            {
                MessageId = requestId,
                To = path,
                Subject = method,
                ReplyTo = ManagementNode.ReplyTo,
            },
            ValueBody = body,
        };
        using var writer = new PooledBufferWriter(1024, pool: null);
        message.Write(writer);
        return OutboundMessage.FromEncoded(writer.WrittenSpan.ToArray());
    }

    private ManagementLinkPair GetLinks()
    {
        lock (_gate)
        {
            if (_links is null
                || !_links.IsOpen)
            {
                _links = new ManagementLinkPair(_engine);
            }

            return _links;
        }
    }
}
