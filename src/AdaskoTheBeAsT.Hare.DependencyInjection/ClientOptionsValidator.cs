using System;
using Microsoft.Extensions.Options;

namespace AdaskoTheBeAsT.Hare.DependencyInjection;

/// <summary>Connects the validation of the client options with the options system.</summary>
internal sealed class ClientOptionsValidator<TOptions> : IValidateOptions<TOptions>
    where TOptions : class
{
    private readonly Action<TOptions> _validate;

    public ClientOptionsValidator(Action<TOptions> validate)
    {
        _validate = validate;
    }

    public ValidateOptionsResult Validate(
        string? name,
        TOptions options)
    {
        try
        {
            _validate(options);
            return ValidateOptionsResult.Success;
        }
        catch (ArgumentException exception)
        {
            return ValidateOptionsResult.Fail(exception.Message);
        }
    }
}
