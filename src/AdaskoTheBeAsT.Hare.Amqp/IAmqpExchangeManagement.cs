using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Manages exchanges.</summary>
public interface IAmqpExchangeManagement
{
    /// <summary>Creates an exchange, or checks that the existing one has the same settings.</summary>
    Task DeclareExchangeAsync(
        AmqpExchangeDefinition definition,
        CancellationToken cancellationToken = default);

    Task DeleteExchangeAsync(
        string exchange,
        CancellationToken cancellationToken = default);
}
