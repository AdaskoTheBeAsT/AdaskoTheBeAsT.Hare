using System;
using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;
using AwesomeAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Security;

public sealed class OAuth2CredentialsProviderTest
{
    private static readonly Uri Endpoint = new("https://auth.example.test/oauth/token");

    [Fact]
    public async Task FetchesTokenUsingFormBodyAuthenticationAsync()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        using var handler = new StubHttpMessageHandler((
                _,
                _) =>
            Task.FromResult(JsonResponse("""{"access_token":"tok-1","token_type":"Bearer","expires_in":120}""")));
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare-client",
                ClientSecret = "s3cr3t",
                Scope = "rabbitmq.read:*/* rabbitmq.write:*/*",
                Resource = "rabbitmq",
                Audience = "rabbit-aud",
                AdditionalParameters = new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["tenant"] = "alpha",
                },
                TimeProvider = time,
            },
            http);

        var credentials = await provider.GetCredentialsAsync(CancellationToken.None);

        credentials.UserName.Should().BeEmpty();
        credentials.Password.Should().Be("tok-1");
        credentials.ExpiresAt.Should().Be(time.GetUtcNow().AddSeconds(120));
        handler.CallCount.Should().Be(1);
        var captured = handler.Requests[0];
        captured.Method.Should().Be(HttpMethod.Post);
        captured.RequestUri.Should().Be(Endpoint);
        captured.AuthorizationHeader.Should().BeNull();
        captured.Body.Should().Contain("grant_type=client_credentials");
        captured.Body.Should().Contain("client_id=hare-client");
        captured.Body.Should().Contain("client_secret=s3cr3t");
        captured.Body.Should().Contain("resource=rabbitmq");
        captured.Body.Should().Contain("audience=rabbit-aud");
        captured.Body.Should().Contain("tenant=alpha");
    }

    [Fact]
    public async Task FetchesTokenUsingBasicAuthenticationHeaderAsync()
    {
        using var handler = new StubHttpMessageHandler((
                _,
                _) =>
            Task.FromResult(JsonResponse("""{"access_token":"basic-tok","expires_in":60}""")));
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "my client",
                ClientSecret = "a:b/c",
                AuthenticationMethod = OAuth2ClientAuthenticationMethod.BasicHeader,
            },
            http);

        var credentials = await provider.GetCredentialsAsync(CancellationToken.None);

        credentials.Password.Should().Be("basic-tok");
        var expectedEncoded = Convert.ToBase64String(
            Encoding.UTF8.GetBytes($"{WebUtility.UrlEncode("my client")}:{WebUtility.UrlEncode("a:b/c")}"));
        handler.Requests[0].AuthorizationHeader.Should().Be($"Basic {expectedEncoded}");
        handler.Requests[0].Body.Should().NotContain("client_id=");
        handler.Requests[0].Body.Should().NotContain("client_secret=");
    }

    [Fact]
    public async Task CachesWithinReuseRatioAndRefreshesBeforeExpiryAsync()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        var sequence = 0;
        using var handler = new StubHttpMessageHandler((
            _,
            _) =>
        {
            var next = Interlocked.Increment(ref sequence);
            return Task.FromResult(
                JsonResponse(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $$"""{"access_token":"tok-{{next}}","expires_in":100}""")));
        });
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
                TimeProvider = time,
            },
            http);

        var first = await provider.GetCredentialsAsync(CancellationToken.None);
        time.Advance(TimeSpan.FromSeconds(50));
        var cached = await provider.GetCredentialsAsync(CancellationToken.None);
        time.Advance(TimeSpan.FromSeconds(30)); // 80s elapsed >= 75s cache threshold
        var refreshed = await provider.GetCredentialsAsync(CancellationToken.None);

        first.Password.Should().Be("tok-1");
        cached.Password.Should().Be("tok-1");
        refreshed.Password.Should().Be("tok-2");
        handler.CallCount.Should().Be(2);

        provider.InvalidateCache();
        var afterInvalidate = await provider.GetCredentialsAsync(CancellationToken.None);
        afterInvalidate.Password.Should().Be("tok-3");
        handler.CallCount.Should().Be(3);
    }

    [Fact]
    public async Task CoalescesConcurrentTokenFetchesAsync()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var handler = new StubHttpMessageHandler(async (
            _,
            cancellationToken) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return JsonResponse("""{"access_token":"shared-tok","expires_in":120}""");
        });
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
            },
            http);

        var tasks = new Task<HareCredentials>[8];
        for (var i = 0; i < tasks.Length; i++)
        {
            tasks[i] = provider.GetCredentialsAsync(CancellationToken.None).AsTask();
        }

        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        release.SetResult();
        var results = await Task.WhenAll(tasks);

        handler.CallCount.Should().Be(1);
        results.Should().OnlyContain(c => c.Password == "shared-tok");
    }

    [Fact]
    public async Task WorksWithCredentialRefresherToRotateTokensAsync()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        var sequence = 0;
        using var handler = new StubHttpMessageHandler((
            _,
            _) =>
        {
            var next = Interlocked.Increment(ref sequence);
            return Task.FromResult(
                JsonResponse(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $$"""{"access_token":"rot-{{next}}","expires_in":100}""")));
        });
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
                TimeProvider = time,
            },
            http);

        var initial = await provider.GetCredentialsAsync(CancellationToken.None);
        var applied = new ConcurrentQueue<string>();
        using var stop = new CancellationTokenSource();
        var refresher = new CredentialRefresher(
            provider,
            async (
                credentials,
                _) =>
            {
                applied.Enqueue(credentials.Password);
                if (applied.Count >= 2)
                {
                    await stop.CancelAsync().ConfigureAwait(false);
                }
            },
            time,
            NullLogger.Instance);

        var run = refresher.RunAsync(initial.ExpiresAt, stop.Token);
        for (var step = 0; step < 300 && !run.IsCompleted; step++)
        {
            time.Advance(TimeSpan.FromSeconds(1));
            await Task.Delay(2);
        }

        await run.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System);
        initial.Password.Should().Be("rot-1");
        applied.Should().Equal("rot-2", "rot-3");
    }

    [Fact]
    public async Task ExtractsExpiryFromJwtWhenExpiresInIsOmittedAsync()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));
        var expectedExp = time.GetUtcNow().AddMinutes(10);
        var jwt = CreateJwt(expectedExp.ToUnixTimeSeconds());
        using var handler = new StubHttpMessageHandler((
                _,
                _) =>
            Task.FromResult(JsonResponse($$"""{"access_token":"{{jwt}}"}""")));
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
                TimeProvider = time,
            },
            http);

        var credentials = await provider.GetCredentialsAsync(CancellationToken.None);

        credentials.Password.Should().Be(jwt);
        credentials.ExpiresAt.Should().Be(expectedExp);
    }

    [Fact]
    public async Task RotatesRefreshTokenWhenUsingRefreshTokenGrantAsync()
    {
        var sequence = 0;
        using var handler = new StubHttpMessageHandler((
            _,
            _) =>
        {
            var next = Interlocked.Increment(ref sequence);
            return Task.FromResult(
                JsonResponse(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $$"""{"access_token":"a-{{next}}","refresh_token":"r-{{next + 1}}","expires_in":60}""")));
        });
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                GrantType = "refresh_token",
                RefreshToken = "r-1",
                CacheReuseRatio = 0,
            },
            http);

        _ = await provider.GetCredentialsAsync(CancellationToken.None);
        _ = await provider.GetCredentialsAsync(CancellationToken.None);

        handler.Requests[0].Body.Should().Contain("refresh_token=r-1");
        handler.Requests[1].Body.Should().Contain("refresh_token=r-2");
    }

    [Fact]
    public async Task ReportsOAuthErrorWithoutLeakingClientSecretAsync()
    {
        using var handler = new StubHttpMessageHandler((
                _,
                _) =>
            Task.FromResult(
                JsonResponse(
                    """{"error":"invalid_client","error_description":"bad credentials"}""",
                    HttpStatusCode.Unauthorized)));
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "top-secret-password-value",
            },
            http);

        var act = async () => await provider.GetCredentialsAsync(CancellationToken.None);

        var assertion = await act.Should().ThrowAsync<AuthenticationFailedException>();
        assertion.Which.Message.Should().Contain("invalid_client");
        assertion.Which.Message.Should().Contain("bad credentials");
        assertion.Which.Message.Should().NotContain("top-secret-password-value");
    }

    [Fact]
    public async Task RejectsOversizedResponsesAndMalformedPayloadsAsync()
    {
        using var largeHandler = new StubHttpMessageHandler((
                _,
                _) =>
            Task.FromResult(JsonResponse(new string('a', 2048))));
        using var largeHttp = CreateHttpClient(largeHandler);
        using var largeProvider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
                MaxResponseBytes = 256,
            },
            largeHttp);

        var tooLarge = async () => await largeProvider.GetCredentialsAsync(CancellationToken.None);
        await tooLarge.Should().ThrowAsync<AuthenticationFailedException>();

        using var badJsonHandler = new StubHttpMessageHandler((
                _,
                _) =>
            Task.FromResult(JsonResponse("""{"token_type":"Bearer"}""")));
        using var badJsonHttp = CreateHttpClient(badJsonHandler);
        using var badJsonProvider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
            },
            badJsonHttp);

        var missingToken = async () => await badJsonProvider.GetCredentialsAsync(CancellationToken.None);
        await missingToken.Should().ThrowAsync<AuthenticationFailedException>();
    }

    [Fact]
    public async Task EnforcesRequestTimeoutWithTimeProviderAsync()
    {
        var time = new FakeTimeProvider();
        using var handler = new StubHttpMessageHandler(async (
            _,
            cancellationToken) =>
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, time, cancellationToken).ConfigureAwait(false);
            return JsonResponse("""{"access_token":"never"}""");
        });
        using var http = CreateHttpClient(handler);
        using var provider = new OAuth2CredentialsProvider(
            new OAuth2CredentialsOptions
            {
                TokenEndpoint = Endpoint,
                ClientId = "hare",
                ClientSecret = "secret",
                RequestTimeout = TimeSpan.FromSeconds(5),
                TimeProvider = time,
            },
            http);

        var fetch = provider.GetCredentialsAsync(CancellationToken.None).AsTask();
        await Task.Delay(20);
        time.Advance(TimeSpan.FromSeconds(5));

        var act = async () => await fetch.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System);
        await act.Should().ThrowAsync<TimeoutException>();
    }

    [Fact]
    public void RejectsInvalidOptions()
    {
        FluentActions.Invoking(() =>
                new OAuth2CredentialsOptions
                {
                    TokenEndpoint = new Uri("ftp://auth.example.test/token"),
                    ClientId = "hare",
                }.Validate())
            .Should()
            .Throw<ArgumentException>();

        FluentActions.Invoking(() =>
                new OAuth2CredentialsOptions
                {
                    TokenEndpoint = Endpoint,
                    ClientId = "hare",
                    AuthenticationMethod = OAuth2ClientAuthenticationMethod.BasicHeader,
                }.Validate())
            .Should()
            .Throw<ArgumentException>();

        FluentActions.Invoking(() =>
                new OAuth2CredentialsOptions
                {
                    TokenEndpoint = Endpoint,
                    ClientId = "hare",
                    CacheReuseRatio = 1.0,
                }.Validate())
            .Should()
            .Throw<ArgumentOutOfRangeException>();
    }

#pragma warning disable IDISP014 // Unit tests isolate per-test StubHttpMessageHandler instances.
    private static HttpClient CreateHttpClient(HttpMessageHandler handler) => new(handler);
#pragma warning restore IDISP014

    private static HttpResponseMessage JsonResponse(
        string json,
        HttpStatusCode statusCode = HttpStatusCode.OK) =>
        new(statusCode)
        {
            Content = new StringContent(json, Encoding.UTF8, "application/json"),
        };

    private static string CreateJwt(long expUnixSeconds)
    {
        var header = Base64Url.EncodeToString("""{"alg":"none","typ":"JWT"}"""u8);
        var payload = Base64Url.EncodeToString(
            Encoding.UTF8.GetBytes(
                string.Create(CultureInfo.InvariantCulture, $$"""{"sub":"hare","exp":{{expUnixSeconds}}}""")));
        return $"{header}.{payload}.sig";
    }
}
