using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Hare.DependencyInjection.Test;

public sealed class HareStreamsRegistrationTests : ClientRegistrationTests<StreamClient, StreamClientOptions>
{
    protected override string Address => "rabbitmq-stream://user:secret@broker.example:1234/orders";

    protected override void Add(
        IServiceCollection services,
        Uri address) =>
        services.AddHareStreams(address);

    protected override void Add(
        IServiceCollection services,
        StreamClientOptions options) =>
        services.AddHareStreams(options);

    protected override void Add(
        IServiceCollection services,
        Func<IServiceProvider, StreamClientOptions> createOptions) =>
        services.AddHareStreams(createOptions);

    protected override void AddKeyed(
        IServiceCollection services,
        string name,
        Func<IServiceProvider, StreamClientOptions> createOptions) =>
        services.AddKeyedHareStreams(name, createOptions);

    protected override StreamClientOptions CreateOptions(
        HareEndpoint endpoint,
        ITransportFactory transportFactory) =>
        new()
        {
            Endpoints = [endpoint],
            TransportFactory = transportFactory,
        };

    protected override StreamClientOptions CreateInvalidOptions() =>
        new()
        {
            Endpoints = [],
        };

    protected override IReadOnlyList<HareEndpoint> GetEndpoints(StreamClientOptions options) => options.Endpoints;

    protected override Task ConnectAsync(
        StreamClient client,
        CancellationToken cancellationToken) =>
        client.ConnectAsync(cancellationToken);
}
