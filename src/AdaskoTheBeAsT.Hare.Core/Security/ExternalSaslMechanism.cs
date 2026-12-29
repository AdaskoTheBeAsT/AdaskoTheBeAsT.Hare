namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>SASL EXTERNAL. The TLS client certificate identifies the user.</summary>
public sealed class ExternalSaslMechanism : ISaslMechanism
{
    public string Name => "EXTERNAL";

    public byte[] CreateInitialResponse(HareCredentials credentials) => [];
}
