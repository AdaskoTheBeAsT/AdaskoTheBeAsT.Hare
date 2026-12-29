using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using Microsoft.Extensions.Options;

namespace AdaskoTheBeAsT.Hare.DependencyInjection;

/// <summary>
/// Creates options with a function. The factory of the framework creates an empty object and changes it afterwards,
/// which is impossible with init-only properties.
/// </summary>
internal sealed class OptionsSourceFactory<
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicParameterlessConstructor)]
    TOptions> : IOptionsFactory<TOptions>
    where TOptions : class
{
    private readonly IServiceProvider _services;
    private readonly OptionsSource<TOptions>[] _sources;
    private readonly IValidateOptions<TOptions>[] _validators;

    public OptionsSourceFactory(
        IServiceProvider services,
        IEnumerable<OptionsSource<TOptions>> sources,
        IEnumerable<IValidateOptions<TOptions>> validators)
    {
        _services = services;
        _sources = [.. sources];
        _validators = [.. validators];
    }

    public TOptions Create(string name)
    {
        // As everywhere in dependency injection, the last registration wins.
        var source = Array.FindLast(_sources, source => string.Equals(source.Name, name, StringComparison.Ordinal))
                     ?? throw new InvalidOperationException(
                         $"There are no {typeof(TOptions).Name} with the name '{name}'. Register the client first.");
        var options = source.Create(_services)
                      ?? throw new InvalidOperationException(
                          $"The function that creates {typeof(TOptions).Name} returned null.");

        var failures = _validators
            .Select(validator => validator.Validate(name, options))
            .Where(static result => result is { Failed: true })
            .SelectMany(static result => result.Failures ?? [])
            .ToArray();
        return failures.Length == 0
            ? options
            : throw new OptionsValidationException(name, typeof(TOptions), failures);
    }
}
