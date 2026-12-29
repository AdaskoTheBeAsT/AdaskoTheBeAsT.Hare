using System;
using System.Net;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.IntegrationKit;
using RabbitMQ.Stream.Client;

namespace AdaskoTheBeAsT.Hare.OfficialClients;

/// <summary>Connects with the official stream client and its default settings.</summary>
public static class OfficialStreams
{
    public static async Task<StreamSystem> ConnectAsync(HareEndpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        var address = new IPEndPoint((await Dns.GetHostAddressesAsync(endpoint.Host))[0], endpoint.Port);
        return await StreamSystem.Create(
            new StreamSystemConfig
            {
                UserName = BrokerContainer.UserName,
                Password = BrokerContainer.Password,
                Endpoints = [address],
                AddressResolver = new AddressResolver(address),
            });
    }
}
