using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>Turns the management operations into requests.</summary>
internal sealed class AmqpManagement : IAmqpManagement
{
    private const string Get = "GET";
    private const string Put = "PUT";
    private const string Post = "POST";
    private const string Delete = "DELETE";
    private const string QueueDestination = "dstq";
    private const string ExchangeDestination = "dste";
    private const string SourceField = "source";
    private const string ArgumentsField = "arguments";

    private readonly IManagementChannel _channel;

    public AmqpManagement(IManagementChannel channel)
    {
        _channel = channel;
    }

    public async Task<AmqpQueueInfo> DeclareQueueAsync(
        AmqpQueueDefinition definition,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(definition);
        var name = definition.Name ?? $"hare.gen-{Guid.NewGuid():N}";
        ArgumentException.ThrowIfNullOrEmpty(name, nameof(definition));
        var body = new AmqpMap
        {
            ["durable"] = definition.IsDurable,
            ["exclusive"] = definition.IsExclusive,
            ["auto_delete"] = definition.IsAutoDelete,
            [ArgumentsField] = definition.CreateArguments(),
        };
        var response = await SendAsync(Put, ManagementPath.Queue(name), body, cancellationToken).ConfigureAwait(false);
        return AmqpQueueInfo.Read(response.GetMap());
    }

    public async Task<AmqpQueueInfo?> GetQueueAsync(
        string queue,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        var path = ManagementPath.Queue(queue);
        var response = await _channel.RequestAsync(Get, path, AmqpValue.Null, cancellationToken).ConfigureAwait(false);
        return response.Status switch
        {
            ManagementResponse.NotFound => null,
            _ when response.IsSuccess => AmqpQueueInfo.Read(response.GetMap()),
            _ => throw response.ToException(Get, path),
        };
    }

    public Task<long> DeleteQueueAsync(
        string queue,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        return RemoveMessagesAsync(ManagementPath.Queue(queue), cancellationToken);
    }

    public Task<long> PurgeQueueAsync(
        string queue,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        return RemoveMessagesAsync(ManagementPath.QueueMessages(queue), cancellationToken);
    }

    public Task DeclareExchangeAsync(
        AmqpExchangeDefinition definition,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(definition);
        var body = new AmqpMap
        {
            ["type"] = definition.Type,
            ["durable"] = definition.IsDurable,
            ["auto_delete"] = definition.IsAutoDelete,
            [ArgumentsField] = definition.CreateArguments(),
        };
        return SendAsync(Put, ManagementPath.Exchange(definition.Name), body, cancellationToken);
    }

    public Task DeleteExchangeAsync(
        string exchange,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(exchange);
        return SendAsync(Delete, ManagementPath.Exchange(exchange), AmqpValue.Null, cancellationToken);
    }

    public Task BindQueueAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        return BindAsync("destination_queue", queue, exchange, bindingKey, arguments, cancellationToken);
    }

    public Task BindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(destination);
        return BindAsync("destination_exchange", destination, source, bindingKey, arguments, cancellationToken);
    }

    public Task UnbindQueueAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        return UnbindAsync(QueueDestination, queue, exchange, bindingKey, arguments, cancellationToken);
    }

    public Task UnbindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(destination);
        return UnbindAsync(ExchangeDestination, destination, source, bindingKey, arguments, cancellationToken);
    }

    /// <summary>Gives the broker a new access token for the open connection.</summary>
    internal Task RefreshTokenAsync(
        ReadOnlyMemory<byte> token,
        CancellationToken cancellationToken) =>
        SendAsync(Put, ManagementPath.AuthTokens, token, cancellationToken);

    private Task<ManagementResponse> BindAsync(
        string destinationField,
        string destination,
        string source,
        string bindingKey,
        AmqpMap? arguments,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(source);
        ArgumentNullException.ThrowIfNull(bindingKey);
        var body = new AmqpMap
        {
            [SourceField] = source,
            [destinationField] = destination,
            ["binding_key"] = bindingKey,
            [ArgumentsField] = arguments ?? [],
        };
        return SendAsync(Post, ManagementPath.Bindings, body, cancellationToken);
    }

    private async Task UnbindAsync(
        string destinationKey,
        string destination,
        string source,
        string bindingKey,
        AmqpMap? arguments,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(source);
        ArgumentNullException.ThrowIfNull(bindingKey);
        var path = arguments is { Count: > 0 }
            ? await FindBindingAsync(
                    ManagementPath.FindBindings(source, destinationKey, destination, bindingKey),
                    arguments,
                    cancellationToken)
                .ConfigureAwait(false)
            : ManagementPath.Binding(source, destinationKey, destination, bindingKey);
        if (path is not null)
        {
            await SendAsync(Delete, path, AmqpValue.Null, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Returns the path of the binding with these arguments, or null when there is none.</summary>
    private async Task<string?> FindBindingAsync(
        string path,
        AmqpMap arguments,
        CancellationToken cancellationToken)
    {
        var response = await SendAsync(Get, path, AmqpValue.Null, cancellationToken).ConfigureAwait(false);
        if (response.Body.Kind != AmqpValueKind.List)
        {
            throw new HareProtocolException("The broker sent a management answer without the expected list.");
        }

        return response.Body.AsList()
            .Where(item => item.Kind == AmqpValueKind.Map)
            .Select(item => item.AsMap())
            .Where(binding => binding.TryGetValue(ArgumentsField, out var found)
                              && found.Kind == AmqpValueKind.Map
                              && found.AsMap().Equals(arguments))
            .Select(binding => binding["location"].AsString())
            .FirstOrDefault();
    }

    private async Task<long> RemoveMessagesAsync(
        string path,
        CancellationToken cancellationToken)
    {
        var response = await SendAsync(Delete, path, AmqpValue.Null, cancellationToken).ConfigureAwait(false);
        return response.GetMap()["message_count"].AsInt64();
    }

    private async Task<ManagementResponse> SendAsync(
        string method,
        string path,
        AmqpValue body,
        CancellationToken cancellationToken)
    {
        var response = await _channel.RequestAsync(method, path, body, cancellationToken).ConfigureAwait(false);
        return response.IsSuccess ? response : throw response.ToException(method, path);
    }
}
