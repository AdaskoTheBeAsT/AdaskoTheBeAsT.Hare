using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Hare.DependencyInjection.Test;

public sealed class HareAmqpRegistrationTests : ClientRegistrationTests<AmqpClient, AmqpClientOptions>
{
    protected override string Address => "amqp://user:secret@broker.example:1234/orders";

    protected override void Add(
        IServiceCollection services,
        Uri address) =>
        services.AddHareAmqp(address);

    protected override void Add(
        IServiceCollection services,
        AmqpClientOptions options) =>
        services.AddHareAmqp(options);

    protected override void Add(
        IServiceCollection services,
        Func<IServiceProvider, AmqpClientOptions> createOptions) =>
        services.AddHareAmqp(createOptions);

    protected override void AddKeyed(
        IServiceCollection services,
        string name,
        Func<IServiceProvider, AmqpClientOptions> createOptions) =>
        services.AddKeyedHareAmqp(name, createOptions);

    protected override AmqpClientOptions CreateOptions(
        HareEndpoint endpoint,
        ITransportFactory transportFactory) =>
        new()
        {
            Endpoints = [endpoint],
            TransportFactory = transportFactory,
        };

    protected override AmqpClientOptions CreateInvalidOptions() =>
        new()
        {
            Endpoints = [],
        };

    protected override IReadOnlyList<HareEndpoint> GetEndpoints(AmqpClientOptions options) => options.Endpoints;

    protected override Task ConnectAsync(
        AmqpClient client,
        CancellationToken cancellationToken) =>
        client.ConnectAsync(cancellationToken);
}
