using System;

namespace AdaskoTheBeAsT.Hare.DependencyInjection;

/// <summary>Creates the options with one name.</summary>
internal sealed record OptionsSource<TOptions>(
    string Name,
    Func<IServiceProvider, TOptions> Create)
    where TOptions : class;
