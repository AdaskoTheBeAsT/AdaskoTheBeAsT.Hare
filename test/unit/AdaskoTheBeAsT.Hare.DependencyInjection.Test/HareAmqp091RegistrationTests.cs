using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Hare.DependencyInjection.Test;

public sealed class HareAmqp091RegistrationTests : ClientRegistrationTests<Amqp091Client, Amqp091ClientOptions>
{
    protected override string Address => "amqp://user:secret@broker.example:1234/orders";

    protected override void Add(
        IServiceCollection services,
        Uri address) =>
        services.AddHareAmqp091(address);

    protected override void Add(
        IServiceCollection services,
        Amqp091ClientOptions options) =>
        services.AddHareAmqp091(options);

    protected override void Add(
        IServiceCollection services,
        Func<IServiceProvider, Amqp091ClientOptions> createOptions) =>
        services.AddHareAmqp091(createOptions);

    protected override void AddKeyed(
        IServiceCollection services,
        string name,
        Func<IServiceProvider, Amqp091ClientOptions> createOptions) =>
        services.AddKeyedHareAmqp091(name, createOptions);

    protected override Amqp091ClientOptions CreateOptions(
        HareEndpoint endpoint,
        ITransportFactory transportFactory) =>
        new()
        {
            Endpoints = [endpoint],
            TransportFactory = transportFactory,
        };

    protected override Amqp091ClientOptions CreateInvalidOptions() =>
        new()
        {
            Endpoints = [],
        };

    protected override IReadOnlyList<HareEndpoint> GetEndpoints(Amqp091ClientOptions options) => options.Endpoints;

    protected override Task ConnectAsync(
        Amqp091Client client,
        CancellationToken cancellationToken) =>
        client.ConnectAsync(cancellationToken);
}
