using System;
using System.Buffers.Text;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>AOT-safe parser for RFC 6749 token and error responses, with JWT <c>exp</c> fallback.</summary>
internal static class OAuth2TokenResponseParser
{
    public static OAuth2TokenResponse ParseSuccess(ReadOnlyMemory<byte> payload)
    {
        try
        {
            using var document = JsonDocument.Parse(payload);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                throw new AuthenticationFailedException("OAuth 2 token endpoint did not return a JSON object.");
            }

            var root = document.RootElement;
            if (!root.TryGetProperty("access_token", out var tokenElement)
                || tokenElement.ValueKind != JsonValueKind.String)
            {
                throw new AuthenticationFailedException("OAuth 2 token response did not include an access_token.");
            }

            var accessToken = tokenElement.GetString();
            if (string.IsNullOrWhiteSpace(accessToken))
            {
                throw new AuthenticationFailedException("OAuth 2 token response returned an empty access_token.");
            }

            var expiresIn = ReadExpiresIn(root);
            var refreshToken = ReadOptionalString(root, "refresh_token");
            return new OAuth2TokenResponse(accessToken, expiresIn, refreshToken);
        }
        catch (JsonException exception)
        {
            throw new AuthenticationFailedException("OAuth 2 token endpoint returned invalid JSON.", exception);
        }
    }

    public static AuthenticationFailedException ParseError(
        HttpStatusCode statusCode,
        ReadOnlyMemory<byte> payload)
    {
        var code = (int)statusCode;
        if (payload.IsEmpty)
        {
            return new AuthenticationFailedException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"OAuth 2 token endpoint returned HTTP {code} ({statusCode})."));
        }

        try
        {
            using var document = JsonDocument.Parse(payload);
            if (document.RootElement.ValueKind == JsonValueKind.Object)
            {
                var error = ReadOptionalString(document.RootElement, "error");
                var description = ReadOptionalString(document.RootElement, "error_description");
                if (!string.IsNullOrWhiteSpace(error))
                {
                    var detail = string.IsNullOrWhiteSpace(description)
                        ? error
                        : $"{error}: {description}";
                    return new AuthenticationFailedException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"OAuth 2 token endpoint returned HTTP {code} ({detail})."));
                }
            }
        }
        catch (JsonException)
        {
            return CreateStatusException(code, statusCode);
        }

        return CreateStatusException(code, statusCode);
    }

    public static DateTimeOffset? TryReadJwtExpiration(string accessToken)
    {
        var firstDot = accessToken.IndexOf('.', StringComparison.Ordinal);
        if (firstDot <= 0)
        {
            return null;
        }

        var relativeSecondDot = accessToken.AsSpan(firstDot + 1).IndexOf('.');
        var secondDot = relativeSecondDot < 0 ? -1 : firstDot + 1 + relativeSecondDot;
        if (secondDot <= firstDot + 1
            || secondDot == accessToken.Length - 1)
        {
            return null;
        }

        var segment = accessToken.AsSpan(firstDot + 1, secondDot - firstDot - 1);
        if (!TryDecodeBase64Url(segment, out var decoded))
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(decoded);
            if (document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty("exp", out var expElement)
                && expElement.ValueKind == JsonValueKind.Number
                && expElement.TryGetInt64(out var expSeconds))
            {
                return DateTimeOffset.FromUnixTimeSeconds(expSeconds);
            }
        }
        catch (JsonException)
        {
            return null;
        }
        catch (ArgumentOutOfRangeException)
        {
            return null;
        }

        return null;
    }

    private static AuthenticationFailedException CreateStatusException(
        int code,
        HttpStatusCode statusCode) =>
        new(
            string.Create(
                CultureInfo.InvariantCulture,
                $"OAuth 2 token endpoint returned HTTP {code} ({statusCode})."));

    private static TimeSpan? ReadExpiresIn(JsonElement root)
    {
        if (!root.TryGetProperty("expires_in", out var element)
            || element.ValueKind == JsonValueKind.Null)
        {
            return null;
        }

        if (element.ValueKind == JsonValueKind.Number)
        {
            if (element.TryGetInt64(out var seconds))
            {
                return seconds > 0
                    ? TimeSpan.FromSeconds(seconds)
                    : throw new AuthenticationFailedException("OAuth 2 expires_in must be positive.");
            }

            if (element.TryGetDouble(out var fractionalSeconds)
                && double.IsFinite(fractionalSeconds)
                && fractionalSeconds > 0)
            {
                return TimeSpan.FromSeconds(fractionalSeconds);
            }
        }

        throw new AuthenticationFailedException("OAuth 2 token response contained an invalid expires_in value.");
    }

    private static string? ReadOptionalString(
        JsonElement root,
        string propertyName) =>
        root.TryGetProperty(propertyName, out var element)
        && element.ValueKind == JsonValueKind.String
            ? element.GetString()
            : null;

    private static bool TryDecodeBase64Url(
        ReadOnlySpan<char> segment,
        out byte[] decoded)
    {
        var utf8Length = Encoding.UTF8.GetByteCount(segment);
        var encoded = new byte[utf8Length];
        _ = Encoding.UTF8.GetBytes(segment, encoded);
        var maxDecodedLength = Base64Url.GetMaxDecodedLength(utf8Length);
        var buffer = new byte[maxDecodedLength];
        if (!Base64Url.TryDecodeFromUtf8(encoded, buffer, out var written))
        {
            decoded = [];
            return false;
        }

        decoded = written == buffer.Length ? buffer : buffer.AsSpan(0, written).ToArray();
        return true;
    }
}
