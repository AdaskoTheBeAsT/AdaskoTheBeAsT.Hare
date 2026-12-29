using System;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace AdaskoTheBeAsT.Hare.DependencyInjection;

/// <summary>The registration that all clients have in common.</summary>
internal sealed class ClientRegistration<
    TClient,
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)]
    TOptions>
    where TClient : class
    where TOptions : class
{
    private readonly Action<TOptions> _validate;
    private readonly Func<TOptions, IServiceProvider, TClient> _createClient;

    public ClientRegistration(
        Action<TOptions> validate,
        Func<TOptions, IServiceProvider, TClient> createClient)
    {
        _validate = validate;
        _createClient = createClient;
    }

    public void Add(
        IServiceCollection services,
        Func<IServiceProvider, TOptions> createOptions)
    {
        AddOptions(services, Options.DefaultName, createOptions);
        services.TryAddSingleton(provider => CreateClient(provider, Options.DefaultName));
    }

    public void AddKeyed(
        IServiceCollection services,
        string name,
        Func<IServiceProvider, TOptions> createOptions)
    {
        AddOptions(services, name, createOptions);
        services.TryAddKeyedSingleton(
            name,
            (
                provider,
                _) => CreateClient(provider, name));
    }

    private void AddOptions(
        IServiceCollection services,
        string name,
        Func<IServiceProvider, TOptions> createOptions)
    {
        services.AddSingleton(new OptionsSource<TOptions>(name, createOptions));
        services.TryAddSingleton<IOptionsFactory<TOptions>, OptionsSourceFactory<TOptions>>();
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<TOptions>>(new ClientOptionsValidator<TOptions>(_validate)));
        services.AddOptions<TOptions>(name).ValidateOnStart();
    }

    private TClient CreateClient(
        IServiceProvider provider,
        string name) =>
        _createClient(provider.GetRequiredService<IOptionsMonitor<TOptions>>().Get(name), provider);
}
