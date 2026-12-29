using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Hare.DependencyInjection.Test;

/// <summary>What the registrations of all clients have in common.</summary>
public abstract class ClientRegistrationTests<TClient, TOptions>
    where TClient : class, IAsyncDisposable
    where TOptions : class
{
    private readonly HareEndpoint _broker = new("broker.example", 1234);

    protected abstract string Address { get; }

    [Fact]
    public async Task TheClientIsASingletonThatUsesTheOptionsAsync()
    {
        var transport = new UnreachableTransportFactory();
        await using var provider = new ServiceCollection()
            .Tap(services => Add(services, CreateOptions(_broker, transport)))
            .BuildServiceProvider(validateScopes: true);

        var client = provider.GetRequiredService<TClient>();

        provider.GetRequiredService<TClient>().Should().BeSameAs(client);
        (await ConnectAndGetEndpointAsync(client, transport)).Should().Be(_broker);
    }

    [Fact]
    public async Task AnAddressIsEnoughAsync()
    {
        await using var provider = new ServiceCollection()
            .Tap(services => Add(services, new Uri(Address)))
            .BuildServiceProvider();

        var options = provider.GetRequiredService<IOptionsMonitor<TOptions>>().CurrentValue;

        GetEndpoints(options).Should().Equal(_broker);
        provider.GetRequiredService<TClient>().Should().NotBeNull();
    }

    [Fact]
    public async Task TheFunctionCanUseOtherServicesAsync()
    {
        await using var provider = new ServiceCollection()
            .AddSingleton(_broker)
            .Tap(services => Add(
                services,
                provider => CreateOptions(
                    provider.GetRequiredService<HareEndpoint>(),
                    new UnreachableTransportFactory())))
            .BuildServiceProvider();

        var options = provider.GetRequiredService<IOptionsMonitor<TOptions>>().CurrentValue;

        GetEndpoints(options).Should().Equal(_broker);
    }

    [Fact]
    public async Task ClientsWithAKeyUseTheirOwnOptionsAsync()
    {
        var firstTransport = new UnreachableTransportFactory();
        var secondTransport = new UnreachableTransportFactory();
        var secondBroker = new HareEndpoint("other.example", 4321);
        await using var provider = new ServiceCollection()
            .Tap(services => AddKeyed(services, "orders", _ => CreateOptions(_broker, firstTransport)))
            .Tap(services => AddKeyed(services, "invoices", _ => CreateOptions(secondBroker, secondTransport)))
            .BuildServiceProvider();

        var first = provider.GetRequiredKeyedService<TClient>("orders");
        var second = provider.GetRequiredKeyedService<TClient>("invoices");

        first.Should().NotBeSameAs(second);
        provider.GetRequiredKeyedService<TClient>("orders").Should().BeSameAs(first);
        (await ConnectAndGetEndpointAsync(first, firstTransport)).Should().Be(_broker);
        (await ConnectAndGetEndpointAsync(second, secondTransport)).Should().Be(secondBroker);
        provider.GetService<TClient>().Should().BeNull("only clients with a key are registered");
    }

    [Fact]
    public async Task TheLastRegistrationWinsAsync()
    {
        var transport = new UnreachableTransportFactory();
        await using var provider = new ServiceCollection()
            .Tap(services => Add(services, CreateOptions(new HareEndpoint("old.example", 1), transport)))
            .Tap(services => Add(services, CreateOptions(_broker, transport)))
            .BuildServiceProvider();

        var client = provider.GetRequiredService<TClient>();

        (await ConnectAndGetEndpointAsync(client, transport)).Should().Be(_broker);
        provider.GetServices<TClient>().Should().ContainSingle();
    }

    [Fact]
    public async Task InvalidOptionsStopTheStartOfTheHostAsync()
    {
        var builder = Host.CreateApplicationBuilder();
        Add(builder.Services, CreateInvalidOptions());
        using var host = builder.Build();

        var start = () => host.StartAsync();

        (await start.Should().ThrowAsync<OptionsValidationException>())
            .Which.OptionsType.Should()
            .Be<TOptions>();
    }

    [Fact]
    public async Task InvalidOptionsWithAKeyStopTheStartOfTheHostAsync()
    {
        var builder = Host.CreateApplicationBuilder();
        AddKeyed(builder.Services, "orders", _ => CreateInvalidOptions());
        using var host = builder.Build();

        var start = () => host.StartAsync();

        (await start.Should().ThrowAsync<OptionsValidationException>()).Which.OptionsName.Should().Be("orders");
    }

    [Fact]
    public async Task InvalidOptionsAreFoundWithoutAHostTooAsync()
    {
        await using var provider = new ServiceCollection()
            .Tap(services => Add(services, CreateInvalidOptions()))
            .BuildServiceProvider();

        var resolve = () => provider.GetRequiredService<TClient>();

        resolve.Should().Throw<OptionsValidationException>();
    }

    [Fact]
    public async Task TheHostStartsWithoutABrokerAsync()
    {
        var transport = new UnreachableTransportFactory();
        var builder = Host.CreateApplicationBuilder();
        Add(builder.Services, CreateOptions(_broker, transport));
        using var host = builder.Build();

        await host.StartAsync();
        await host.StopAsync();

        transport.WasUsed.Should().BeFalse("the client connects on first use");
    }

    [Fact]
    public async Task TheContainerDisposesTheClientAsync()
    {
        var provider = new ServiceCollection()
            .Tap(services => Add(services, CreateOptions(_broker, new UnreachableTransportFactory())))
            .BuildServiceProvider();
        var client = provider.GetRequiredService<TClient>();

        await provider.DisposeAsync();
        var connect = () => ConnectAsync(client, CancellationToken.None);

        await connect.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task TheClientUsesTheLoggingAndMetricsOfTheContainerAsync()
    {
        var loggers = new Mock<ILoggerFactory>(MockBehavior.Strict);
        loggers.Setup(factory => factory.CreateLogger(It.IsAny<string>())).Returns(NullLogger.Instance);
        loggers.Setup(factory => factory.Dispose());
        var meters = new Mock<IMeterFactory>(MockBehavior.Strict);
        meters.Setup(factory => factory.Create(It.IsAny<MeterOptions>()))
            .Returns((MeterOptions options) => new Meter(options));
        meters.Setup(factory => factory.Dispose());
        await using var provider = new ServiceCollection()
            .AddSingleton(loggers.Object)
            .AddSingleton(meters.Object)
            .Tap(services => Add(services, CreateOptions(_broker, new UnreachableTransportFactory())))
            .BuildServiceProvider();

        provider.GetRequiredService<TClient>().Should().NotBeNull();

        loggers.Verify(factory => factory.CreateLogger(It.IsAny<string>()), Times.AtLeastOnce);
        meters.Verify(factory => factory.Create(It.IsAny<MeterOptions>()), Times.AtLeastOnce);
    }

    [Fact]
    public void MissingArgumentsAreRejected()
    {
        var services = new ServiceCollection();

        FluentActions.Invoking(() => Add(null!, CreateInvalidOptions())).Should().Throw<ArgumentNullException>();
        FluentActions.Invoking(() => Add(services, (Uri)null!)).Should().Throw<ArgumentNullException>();
        FluentActions.Invoking(() => Add(services, (TOptions)null!)).Should().Throw<ArgumentNullException>();
        FluentActions.Invoking(() => Add(services, (Func<IServiceProvider, TOptions>)null!))
            .Should()
            .Throw<ArgumentNullException>();
        FluentActions.Invoking(() => AddKeyed(services, string.Empty, _ => CreateInvalidOptions()))
            .Should()
            .Throw<ArgumentException>();
        FluentActions.Invoking(() => AddKeyed(services, "name", null!)).Should().Throw<ArgumentNullException>();
        services.Should().BeEmpty();
    }

    protected abstract void Add(
        IServiceCollection services,
        Uri address);

    protected abstract void Add(
        IServiceCollection services,
        TOptions options);

    protected abstract void Add(
        IServiceCollection services,
        Func<IServiceProvider, TOptions> createOptions);

    protected abstract void AddKeyed(
        IServiceCollection services,
        string name,
        Func<IServiceProvider, TOptions> createOptions);

    protected abstract TOptions CreateOptions(
        HareEndpoint endpoint,
        ITransportFactory transportFactory);

    protected abstract TOptions CreateInvalidOptions();

    protected abstract IReadOnlyList<HareEndpoint> GetEndpoints(TOptions options);

    protected abstract Task ConnectAsync(
        TClient client,
        CancellationToken cancellationToken);

    private async Task<HareEndpoint> ConnectAndGetEndpointAsync(
        TClient client,
        UnreachableTransportFactory transport)
    {
        using var cancellation = new CancellationTokenSource();
        var connecting = ConnectAsync(client, cancellation.Token);
        var endpoint = await transport.FirstAttemptAsync();
        await cancellation.CancelAsync();
        await FluentActions.Awaiting(() => connecting).Should().ThrowAsync<Exception>("there is no broker");
        return endpoint;
    }
}
