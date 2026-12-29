using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;

namespace AdaskoTheBeAsT.Hare.Core.Transport;

/// <summary>TLS settings. The defaults validate the broker certificate against the machine trust store.</summary>
public sealed class TlsOptions
{
    /// <summary>Gets the name to expect in the broker certificate. The default is the host that is connected to.</summary>
    public string? ServerName { get; init; }

    /// <summary>Gets the client certificates, which SASL EXTERNAL needs.</summary>
    public X509CertificateCollection? ClientCertificates { get; init; }

    /// <summary>Gets the allowed protocol versions. The default lets the operating system choose.</summary>
    public SslProtocols EnabledSslProtocols { get; init; } = SslProtocols.None;

    /// <summary>Gets how certificate revocation is checked.</summary>
    public X509RevocationMode CertificateRevocationCheckMode { get; init; } = X509RevocationMode.Online;

    /// <summary>
    /// Gets a custom validation callback. When it is not set, any certificate problem fails the connection.
    /// </summary>
    public RemoteCertificateValidationCallback? RemoteCertificateValidationCallback { get; init; }

    internal SslClientAuthenticationOptions CreateAuthenticationOptions(string host) =>
        new()
        {
            TargetHost = ServerName ?? host,
            ClientCertificates = ClientCertificates,
            EnabledSslProtocols = EnabledSslProtocols,
            CertificateRevocationCheckMode = CertificateRevocationCheckMode,
            RemoteCertificateValidationCallback = RemoteCertificateValidationCallback,
        };
}
