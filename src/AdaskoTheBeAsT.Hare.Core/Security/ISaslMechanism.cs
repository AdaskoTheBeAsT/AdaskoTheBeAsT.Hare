namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>A SASL mechanism that needs one message from the client.</summary>
public interface ISaslMechanism
{
    /// <summary>Gets the registered name, for example <c>PLAIN</c>.</summary>
    string Name { get; }

    byte[] CreateInitialResponse(HareCredentials credentials);
}
