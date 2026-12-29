namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>SASL ANONYMOUS. The broker must allow it.</summary>
public sealed class AnonymousSaslMechanism : ISaslMechanism
{
    public string Name => "ANONYMOUS";

    public byte[] CreateInitialResponse(HareCredentials credentials) => [];
}
