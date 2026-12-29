using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Manages bindings. The arguments are part of the identity of a binding.</summary>
public interface IAmqpBindingManagement
{
    Task BindQueueAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task BindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task UnbindQueueAsync(
        string queue,
        string exchange,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task UnbindExchangeAsync(
        string destination,
        string source,
        string bindingKey = "",
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);
}
