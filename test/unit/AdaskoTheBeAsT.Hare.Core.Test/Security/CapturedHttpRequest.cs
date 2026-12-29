using System;
using System.Net.Http;

namespace AdaskoTheBeAsT.Hare.Core.Test.Security;

internal sealed record CapturedHttpRequest(
    HttpMethod Method,
    Uri? RequestUri,
    string? AuthorizationHeader,
    string Body);
