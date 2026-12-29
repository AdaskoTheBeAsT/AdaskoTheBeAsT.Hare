using System.Globalization;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>The answer to a management request.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct ManagementResponse(
    int Status,
    AmqpValue Body)
{
    public const int Ok = 200;
    public const int Created = 201;
    public const int NoContent = 204;
    public const int NotFound = 404;

    private const int FirstServerError = 500;

    public bool IsSuccess => Status is Ok or Created or NoContent;

    public BrokerException ToException(
        string method,
        string path) =>
        new(
            string.Create(
                CultureInfo.InvariantCulture,
                $"The broker answered {method} {path} with status {Status}: {Body}"))
        {
            Code = Status,
            IsTransient = Status >= FirstServerError,
        };

    public AmqpMap GetMap() =>
        Body.Kind == AmqpValueKind.Map
            ? Body.AsMap()
            : throw new HareProtocolException("The broker sent a management answer without the expected map.");
}
