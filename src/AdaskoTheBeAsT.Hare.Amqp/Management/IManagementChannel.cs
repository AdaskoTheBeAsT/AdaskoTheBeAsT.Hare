using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>Sends management requests and returns the answers.</summary>
internal interface IManagementChannel
{
    Task<ManagementResponse> RequestAsync(
        string method,
        string path,
        AmqpValue body,
        CancellationToken cancellationToken);
}
