using System;
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>
/// Fetches and caches OAuth 2.0 access tokens from a token endpoint and returns them as <see cref="HareCredentials"/>.
/// Works with <see cref="CredentialRefresher"/> across all Hare clients.
/// </summary>
public sealed class OAuth2CredentialsProvider
    : ICredentialsProvider,
        IDisposable
{
    private static readonly MediaTypeWithQualityHeaderValue JsonMediaType = new("application/json");

    private readonly OAuth2CredentialsOptions _options;
    private readonly HttpClient? _ownedHttpClient;
    private readonly HttpClient? _injectedHttpClient;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly Lock _cacheLock = new();

    private HareCredentials? _cachedCredentials;
    private DateTimeOffset _cacheValidUntil;
    private string? _refreshToken;
    private int _activeOperations = 1;
    private int _disposed;

    /// <summary>Creates a provider that manages its own <see cref="HttpClient"/>.</summary>
    public OAuth2CredentialsProvider(OAuth2CredentialsOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();

        _options = options;
        _ownedHttpClient = CreateOwnedHttpClient();
        _refreshToken = options.RefreshToken;
    }

    /// <summary>Creates a provider that uses a caller-owned <see cref="HttpClient"/>.</summary>
    public OAuth2CredentialsProvider(
        OAuth2CredentialsOptions options,
        HttpClient httpClient)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(httpClient);
        options.Validate();

        _options = options;
        _injectedHttpClient = httpClient;
        _refreshToken = options.RefreshToken;
    }

    private HttpClient Client => _ownedHttpClient ?? _injectedHttpClient!;

    /// <inheritdoc />
    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<HareCredentials>(cancellationToken);
        }

        if (TryGetCached(out var cached))
        {
            return ValueTask.FromResult(cached);
        }

        return FetchUnderGateAsync(cancellationToken);
    }

    /// <summary>Discards any cached access token so the next call fetches a fresh one.</summary>
    public void InvalidateCache()
    {
        lock (_cacheLock)
        {
            _cachedCredentials = null;
            _cacheValidUntil = default;
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _disposeCts.Cancel();
        ExitOperation();
    }

    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "Ownership of SocketsHttpHandler transfers to the created HttpClient.")]
    private static HttpClient CreateOwnedHttpClient()
    {
        var handler = new SocketsHttpHandler
        {
            PooledConnectionLifetime = TimeSpan.FromMinutes(2),
        };
        return new HttpClient(handler, disposeHandler: true)
        {
            Timeout = Timeout.InfiniteTimeSpan,
        };
    }

    private static string EncodeBasicCredentials(
        string clientId,
        string clientSecret)
    {
        var raw = $"{WebUtility.UrlEncode(clientId)}:{WebUtility.UrlEncode(clientSecret)}";
        return Convert.ToBase64String(Encoding.UTF8.GetBytes(raw));
    }

    private static void AddOptionalField(
        List<KeyValuePair<string, string>> fields,
        string name,
        string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            fields.Add(new(name, value));
        }
    }

    private void EnterOperation()
    {
        while (true)
        {
            var current = Volatile.Read(ref _activeOperations);
            if (current == 0
                || Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(OAuth2CredentialsProvider));
            }

            if (Interlocked.CompareExchange(ref _activeOperations, current + 1, current) == current)
            {
                return;
            }
        }
    }

    private void ExitOperation()
    {
        if (Interlocked.Decrement(ref _activeOperations) == 0)
        {
            _disposeCts.Dispose();
            _gate.Dispose();
            _ownedHttpClient?.Dispose();
        }
    }

    private bool TryGetCached([NotNullWhen(true)] out HareCredentials? credentials)
    {
        var now = _options.TimeProvider.GetUtcNow();
        lock (_cacheLock)
        {
            if (_cachedCredentials is { } cached
                && now < _cacheValidUntil)
            {
                credentials = cached;
                return true;
            }
        }

        credentials = null;
        return false;
    }

    private async ValueTask<HareCredentials> FetchUnderGateAsync(CancellationToken cancellationToken)
    {
        EnterOperation();
        try
        {
            using var gateCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
            await _gate.WaitAsync(gateCts.Token).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                if (TryGetCached(out var cached))
                {
                    return cached;
                }

                return await RequestTokenAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _gate.Release();
            }
        }
        finally
        {
            ExitOperation();
        }
    }

    private async Task<HareCredentials> RequestTokenAsync(CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(_options.RequestTimeout, _options.TimeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _disposeCts.Token,
            timeoutCts.Token);

        var requestedAt = _options.TimeProvider.GetUtcNow();
        using var request = BuildRequest();
        using var response = await SendAsync(request, linkedCts.Token, timeoutCts.Token, cancellationToken)
            .ConfigureAwait(false);
        var body = await ReadBoundedBodyAsync(response, linkedCts.Token).ConfigureAwait(false);
        if (!response.IsSuccessStatusCode)
        {
            throw OAuth2TokenResponseParser.ParseError(response.StatusCode, body);
        }

        var parsed = OAuth2TokenResponseParser.ParseSuccess(body);
        return StoreAndReturn(parsed, requestedAt);
    }

    private async Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request,
        CancellationToken linkedToken,
        CancellationToken timeoutToken,
        CancellationToken callerToken)
    {
        try
        {
            return await Client
                .SendAsync(request, HttpCompletionOption.ResponseHeadersRead, linkedToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException exception) when (timeoutToken.IsCancellationRequested
                                                           && !callerToken.IsCancellationRequested
                                                           && !_disposeCts.IsCancellationRequested)
        {
            throw new TimeoutException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"OAuth 2 token request timed out after {_options.RequestTimeout}."),
                exception);
        }
        catch (HttpRequestException exception)
        {
            throw new AuthenticationFailedException(
                $"OAuth 2 token request to {_options.TokenEndpoint.GetLeftPart(UriPartial.Path)} failed.",
                exception);
        }
    }

    private HttpRequestMessage BuildRequest()
    {
        var request = new HttpRequestMessage(HttpMethod.Post, _options.TokenEndpoint);
        request.Headers.Accept.Add(JsonMediaType);

        if (_options.AuthenticationMethod == OAuth2ClientAuthenticationMethod.BasicHeader)
        {
            request.Headers.Authorization = new AuthenticationHeaderValue(
                "Basic",
                EncodeBasicCredentials(_options.ClientId, _options.ClientSecret!));
        }

        request.Content = new FormUrlEncodedContent(BuildFormFields());
        return request;
    }

    private List<KeyValuePair<string, string>> BuildFormFields()
    {
        var fields = new List<KeyValuePair<string, string>>(8)
        {
            new("grant_type", _options.GrantType),
        };

        if (_options.AuthenticationMethod == OAuth2ClientAuthenticationMethod.FormBody)
        {
            fields.Add(new("client_id", _options.ClientId));
            if (!string.IsNullOrEmpty(_options.ClientSecret))
            {
                fields.Add(new("client_secret", _options.ClientSecret));
            }
        }

        AddOptionalField(fields, "scope", _options.Scope);
        AddOptionalField(fields, "resource", _options.Resource);
        AddOptionalField(fields, "audience", _options.Audience);
        if (string.Equals(_options.GrantType, "refresh_token", StringComparison.Ordinal))
        {
            AddOptionalField(fields, "refresh_token", _refreshToken);
        }

        if (_options.AdditionalParameters is { } extra)
        {
            foreach (var pair in extra)
            {
                fields.Add(pair);
            }
        }

        return fields;
    }

    private async Task<ReadOnlyMemory<byte>> ReadBoundedBodyAsync(
        HttpResponseMessage response,
        CancellationToken cancellationToken)
    {
        var maxBytes = _options.MaxResponseBytes;
        if (response.Content.Headers.ContentLength is { } contentLength
            && contentLength > maxBytes)
        {
            throw new AuthenticationFailedException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"OAuth 2 token endpoint response exceeded the {maxBytes}-byte limit."));
        }

        var stream = await response.Content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
        await using (stream.ConfigureAwait(false))
        {
            var writer = new ArrayBufferWriter<byte>(Math.Min(4096, maxBytes));
            while (true)
            {
                var remaining = maxBytes + 1 - writer.WrittenCount;
                var memory = writer.GetMemory(Math.Min(4096, remaining));
                var read = await stream
                    .ReadAsync(memory[..Math.Min(memory.Length, remaining)], cancellationToken)
                    .ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                writer.Advance(read);
                if (writer.WrittenCount > maxBytes)
                {
                    throw new AuthenticationFailedException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"OAuth 2 token endpoint response exceeded the {maxBytes}-byte limit."));
                }
            }

            return writer.WrittenMemory;
        }
    }

    private HareCredentials StoreAndReturn(
        OAuth2TokenResponse parsed,
        DateTimeOffset requestedAt)
    {
        DateTimeOffset? expiresAt;
        TimeSpan? lifetime;
        if (parsed.ExpiresIn is { } expiresIn)
        {
            expiresAt = requestedAt + expiresIn;
            lifetime = expiresIn;
        }
        else if (OAuth2TokenResponseParser.TryReadJwtExpiration(parsed.AccessToken) is { } jwtExp)
        {
            expiresAt = jwtExp;
            lifetime = jwtExp > requestedAt ? jwtExp - requestedAt : TimeSpan.Zero;
        }
        else if (_options.DefaultTokenLifetime is { } fallback)
        {
            expiresAt = requestedAt + fallback;
            lifetime = fallback;
        }
        else
        {
            expiresAt = null;
            lifetime = null;
        }

        var credentials = new HareCredentials(_options.UserName, parsed.AccessToken, expiresAt);
        var validUntil = lifetime is { } span && span > TimeSpan.Zero && _options.CacheReuseRatio > 0
            ? requestedAt + TimeSpan.FromTicks((long)(span.Ticks * _options.CacheReuseRatio))
            : DateTimeOffset.MinValue;

        lock (_cacheLock)
        {
            _cachedCredentials = credentials;
            _cacheValidUntil = validUntil;
            if (!string.IsNullOrWhiteSpace(parsed.RefreshToken))
            {
                _refreshToken = parsed.RefreshToken;
            }
        }

        return credentials;
    }
}
