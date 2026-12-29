namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Which node becomes the leader of a new stream.</summary>
public enum StreamLeaderLocator
{
    /// <summary>The node that this client is connected to.</summary>
    ClientLocal = 0,

    /// <summary>A node with few leaders.</summary>
    Balanced = 1,
}
