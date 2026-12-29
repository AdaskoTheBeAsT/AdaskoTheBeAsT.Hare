using System;
using System.Diagnostics.Metrics;
using AdaskoTheBeAsT.Hare.Amqp091;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.DependencyInjection;

/// <summary>
/// Registers an <see cref="Amqp091Client"/> as a singleton. It connects on first use, and the options are checked when
/// the host starts. The client closes gracefully, so dispose a service provider without a host with
/// <see cref="IAsyncDisposable.DisposeAsync"/>.
/// </summary>
public static class HareAmqp091ServiceCollectionExtensions
{
    private static readonly ClientRegistration<Amqp091Client, Amqp091ClientOptions> _registration = new(
        static options => options.Validate(),
        static (
            options,
            provider) => new Amqp091Client(
            options,
            provider.GetService<ILoggerFactory>(),
            provider.GetService<IMeterFactory>(),
            provider.GetService<TimeProvider>()));

    /// <summary>Registers a client for an address such as <c>amqps://user:password@host/vhost</c>.</summary>
    public static IServiceCollection AddHareAmqp091(
        this IServiceCollection services,
        Uri address)
    {
        ArgumentNullException.ThrowIfNull(address);
        return services.AddHareAmqp091(_ => Amqp091ClientOptions.FromUri(address));
    }

    /// <summary>Registers a client.</summary>
    public static IServiceCollection AddHareAmqp091(
        this IServiceCollection services,
        Amqp091ClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return services.AddHareAmqp091(_ => options);
    }

    /// <summary>Registers a client. The function can use other services, for example the configuration.</summary>
    public static IServiceCollection AddHareAmqp091(
        this IServiceCollection services,
        Func<IServiceProvider, Amqp091ClientOptions> createOptions)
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
    public static IServiceCollection AddKeyedHareAmqp091(
        this IServiceCollection services,
        string name,
        Func<IServiceProvider, Amqp091ClientOptions> createOptions)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(createOptions);
        _registration.AddKeyed(services, name, createOptions);
        return services;
    }
}
