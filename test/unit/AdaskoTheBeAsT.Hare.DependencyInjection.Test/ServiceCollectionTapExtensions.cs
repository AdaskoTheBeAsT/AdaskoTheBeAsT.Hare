using System;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Hare.DependencyInjection.Test;

internal static class ServiceCollectionTapExtensions
{
    /// <summary>Runs a registration that is not an extension method within a chain of calls.</summary>
    public static IServiceCollection Tap(
        this IServiceCollection services,
        Action<IServiceCollection> register)
    {
        register(services);
        return services;
    }
}
