using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Transactions;

/// <summary>Manages the AMQP 1.0 transaction coordinator link for a single connection.</summary>
internal sealed class TransactionCoordinatorChannel
{
    private readonly ConnectionEngine _engine;
    private readonly Lock _gate = new();
    private TransactionCoordinatorLink? _link;
    private Task? _opening;

    public TransactionCoordinatorChannel(ConnectionEngine engine)
    {
        _engine = engine;
    }

    public ConnectionEngine Engine => _engine;

    public async Task<byte[]> DeclareAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var command = EncodeDeclare();
        var disposition = await SendAsync(command, "declare", cancellationToken).ConfigureAwait(false);
        if (disposition.DeclaredTransactionId is { Length: > 0 } txnId)
        {
            return txnId;
        }

        if (disposition.Outcome == AmqpOutcome.Rejected)
        {
            throw CreateTransactionException("declare", disposition);
        }

        throw new HareProtocolException(
            "The broker answered the transaction declare without a declared transaction identifier.");
    }

    public async Task DischargeAsync(
        ReadOnlyMemory<byte> transactionId,
        bool fail,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var command = EncodeDischarge(transactionId, fail);
        var operation = fail ? "rollback" : "commit";
        var disposition = await SendAsync(command, operation, cancellationToken).ConfigureAwait(false);
        if (disposition.Outcome == AmqpOutcome.Accepted)
        {
            return;
        }

        throw CreateTransactionException(operation, disposition);
    }

    private static OutboundMessage EncodeDeclare()
    {
        var message = new AmqpMessage
        {
            ValueBody = AmqpValue.FromDescribed(
                new AmqpDescribed(PerformativeCode.Declare, AmqpValue.FromList())),
        };
        using var writer = new PooledBufferWriter(64, pool: null);
        message.Write(writer);
        return OutboundMessage.FromEncoded(writer.WrittenSpan.ToArray());
    }

    private static OutboundMessage EncodeDischarge(
        ReadOnlyMemory<byte> transactionId,
        bool fail)
    {
        var message = new AmqpMessage
        {
            ValueBody = AmqpValue.FromDescribed(
                new AmqpDescribed(
                    PerformativeCode.Discharge,
                    AmqpValue.FromList(AmqpValue.FromBinary(transactionId), AmqpValue.FromBoolean(fail)))),
        };
        using var writer = new PooledBufferWriter(128, pool: null);
        message.Write(writer);
        return OutboundMessage.FromEncoded(writer.WrittenSpan.ToArray());
    }

    private static BrokerException CreateTransactionException(
        string operation,
        DispositionPerformative disposition)
    {
        var error = disposition.Error;
        var details = error is null
            ? $"outcome {disposition.Outcome?.ToString() ?? "none"}."
            : error.ToString();
        return new BrokerException($"The broker refused the transaction {operation}: {details}")
        {
            Condition = error?.Condition ?? ErrorCondition.TransactionRollback,
        };
    }

    private async Task<DispositionPerformative> SendAsync(
        OutboundMessage command,
        string operation,
        CancellationToken cancellationToken)
    {
        var link = await GetOpenLinkAsync(cancellationToken).ConfigureAwait(false);
        Task<DispositionPerformative> response;
        lock (_gate)
        {
            response = link.SendCommandAsync(command);
        }

        try
        {
            var context = _engine.Context;
            return await response
                .WaitAsync(context.Options.RequestTimeout, context.TimeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            throw new TimeoutException($"The broker did not answer the transaction {operation} in time.", exception);
        }
    }

    private async Task<TransactionCoordinatorLink> GetOpenLinkAsync(CancellationToken cancellationToken)
    {
        TransactionCoordinatorLink link;
        Task opening;
        lock (_gate)
        {
            if (_link is null
                || !_link.IsOpen
                || _opening is null
                || _opening.IsFaulted
                || _opening.IsCanceled)
            {
                _link = new TransactionCoordinatorLink();
                _opening = _engine.OpenSessionAsync(_gate, [_link], CancellationToken.None);
            }

            link = _link;
            opening = _opening;
        }

        await opening.WaitAsync(cancellationToken).ConfigureAwait(false);
        return link;
    }
}
