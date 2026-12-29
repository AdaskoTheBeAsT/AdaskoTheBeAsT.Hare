using System;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Parsed fields from an OAuth 2.0 token endpoint response.</summary>
internal readonly record struct OAuth2TokenResponse(
    string AccessToken,
    TimeSpan? ExpiresIn,
    string? RefreshToken);
