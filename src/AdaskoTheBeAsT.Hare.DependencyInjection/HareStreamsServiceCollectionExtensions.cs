using System;
using System.Diagnostics.Metrics;
using AdaskoTheBeAsT.Hare.Streams;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.DependencyInjection;

/// <summary>
/// Registers a <see cref="StreamClient"/> as a singleton. It connects on first use, and the options are checked when the
/// host starts. The client closes gracefully, so dispose a service provider without a host with
/// <see cref="IAsyncDisposable.DisposeAsync"/>.
/// </summary>
public static class HareStreamsServiceCollectionExtensions
{
    private static readonly ClientRegistration<StreamClient, StreamClientOptions> _registration = new(
        static options => options.Validate(),
        static (
            options,
            provider) => new StreamClient(
            options,
            provider.GetService<ILoggerFactory>(),
            provider.GetService<IMeterFactory>(),
            provider.GetService<TimeProvider>()));

    /// <summary>Registers a client for an address such as <c>rabbitmq-stream://user:password@host:5552/vhost</c>.</summary>
    public static IServiceCollection AddHareStreams(
        this IServiceCollection services,
        Uri address)
    {
        ArgumentNullException.ThrowIfNull(address);
        return services.AddHareStreams(_ => StreamClientOptions.FromUri(address));
    }

    /// <summary>Registers a client.</summary>
    public static IServiceCollection AddHareStreams(
        this IServiceCollection services,
        StreamClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return services.AddHareStreams(_ => options);
    }

    /// <summary>Registers a client. The function can use other services, for example the configuration.</summary>
    public static IServiceCollection AddHareStreams(
        this IServiceCollection services,
        Func<IServiceProvider, StreamClientOptions> createOptions)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(createOptions);
        _registration.Add(services, createOptions);
        return services;
    }

    /// <summary>
    /// Registers a client with a key, for applications that use several clusters. Inject it with
    /// <see cref="FromKeyedServicesAttribute"/>.
    /// </summary>
    public static IServiceCollection AddKeyedHareStreams(
        this IServiceCollection services,
        string name,
        Func<IServiceProvider, StreamClientOptions> createOptions)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(createOptions);
        _registration.AddKeyed(services, name, createOptions);
        return services;
    }
}
