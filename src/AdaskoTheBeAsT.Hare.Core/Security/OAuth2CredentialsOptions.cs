using System;
using System.Collections.Generic;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Settings for fetching OAuth 2.0 access tokens from an authorization server.</summary>
public sealed record OAuth2CredentialsOptions
{
    /// <summary>Gets the absolute HTTP or HTTPS URI of the OAuth 2.0 token endpoint.</summary>
    public required Uri TokenEndpoint { get; init; }

    /// <summary>Gets the OAuth 2.0 client identifier.</summary>
    public required string ClientId { get; init; }

    /// <summary>Gets the OAuth 2.0 client secret, if the client authenticates with a shared secret.</summary>
    public string? ClientSecret { get; init; }

    /// <summary>Gets the OAuth 2.0 grant type. Defaults to <c>client_credentials</c>.</summary>
    public string GrantType { get; init; } = "client_credentials";

    /// <summary>Gets the optional space-delimited scope requested from the token endpoint.</summary>
    public string? Scope { get; init; }

    /// <summary>Gets the optional RFC 8707 resource indicator (for example, the RabbitMQ resource server ID).</summary>
    public string? Resource { get; init; }

    /// <summary>Gets the optional target audience parameter sent to authorization servers that require it.</summary>
    public string? Audience { get; init; }

    /// <summary>Gets an initial refresh token when using the <c>refresh_token</c> grant type.</summary>
    public string? RefreshToken { get; init; }

    /// <summary>
    /// Gets the user name placed on the returned <see cref="HareCredentials"/>. RabbitMQ's OAuth 2 plugin ignores the
    /// user name and accepts an empty string.
    /// </summary>
    public string UserName { get; init; } = string.Empty;

    /// <summary>Gets how client credentials are sent to the token endpoint. Defaults to form body parameters.</summary>
    public OAuth2ClientAuthenticationMethod AuthenticationMethod { get; init; } =
        OAuth2ClientAuthenticationMethod.FormBody;

    /// <summary>Gets optional extra form fields appended to every token request.</summary>
    public IReadOnlyDictionary<string, string>? AdditionalParameters { get; init; }

    /// <summary>Gets the maximum duration of a single HTTP token request.</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the fraction of a token's lifetime during which the cached token may be reused. Must be in <c>[0, 1)</c>.
    /// The default of <c>0.75</c> shares tokens across concurrent connections while guaranteeing that
    /// <see cref="CredentialRefresher"/> (which refreshes at <c>0.80</c>) fetches a new token. Set to <c>0</c> to
    /// disable caching.
    /// </summary>
    public double CacheReuseRatio { get; init; } = 0.75;

    /// <summary>
    /// Gets the fallback token lifetime used when the token response omits <c>expires_in</c> and the access token has
    /// no JWT <c>exp</c> claim. When <see langword="null"/>, such tokens are treated as having no expiry.
    /// </summary>
    public TimeSpan? DefaultTokenLifetime { get; init; }

    /// <summary>Gets the maximum size in bytes accepted for a token endpoint HTTP response body.</summary>
    public int MaxResponseBytes { get; init; } = 64 * 1024;

    /// <summary>Gets the clock used for token expiry calculation and request timeouts.</summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>Validates all option values and throws when a setting is not usable.</summary>
    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(TokenEndpoint);
        if (!TokenEndpoint.IsAbsoluteUri
            || (!string.Equals(TokenEndpoint.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase)
                && !string.Equals(TokenEndpoint.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)))
        {
            throw new ArgumentException("TokenEndpoint must be an absolute HTTP or HTTPS URI.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(ClientId);
        ArgumentException.ThrowIfNullOrWhiteSpace(GrantType);
        ArgumentNullException.ThrowIfNull(UserName);
        ArgumentNullException.ThrowIfNull(TimeProvider);

        if (AuthenticationMethod == OAuth2ClientAuthenticationMethod.BasicHeader
            && string.IsNullOrEmpty(ClientSecret))
        {
            throw new ArgumentException("ClientSecret is required when AuthenticationMethod is BasicHeader.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(RequestTimeout, TimeSpan.Zero);
        ValidateCacheReuseRatio(CacheReuseRatio);
        if (DefaultTokenLifetime is { } defaultLifetime)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(defaultLifetime, TimeSpan.Zero);
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxResponseBytes);
    }

    private static void ValidateCacheReuseRatio(double cacheReuseRatio)
    {
        if (double.IsNaN(cacheReuseRatio)
            || cacheReuseRatio is < 0.0 or >= 1.0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(cacheReuseRatio),
                cacheReuseRatio,
                "CacheReuseRatio must be at least 0 and strictly less than 1.");
        }
    }
}
