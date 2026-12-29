namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>How an <see cref="OAuth2CredentialsProvider"/> sends client credentials to the token endpoint.</summary>
public enum OAuth2ClientAuthenticationMethod
{
    /// <summary>Sends <c>client_id</c> and <c>client_secret</c> as form parameters in the request body.</summary>
    FormBody = 0,

    /// <summary>Sends <c>client_id</c> and <c>client_secret</c> in an HTTP Basic <c>Authorization</c> header.</summary>
    BasicHeader = 1,

    /// <summary>
    /// Sends no client authentication header or secret field. Use this for public clients or when passing custom
    /// assertion parameters via <see cref="OAuth2CredentialsOptions.AdditionalParameters"/>.
    /// </summary>
    None = 2,
}
