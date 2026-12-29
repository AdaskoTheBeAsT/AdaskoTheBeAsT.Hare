using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>The place of one producer or consumer on a shared connection.</summary>
internal sealed class ConnectionLease
{
    private readonly StreamConnectionPool _pool;
    private readonly PooledConnection _pooled;

    public ConnectionLease(
        StreamConnectionPool pool,
        PooledConnection pooled,
        StreamConnection connection,
        byte id)
    {
        _pool = pool;
        _pooled = pooled;
        Connection = connection;
        Id = id;
    }

    public StreamConnection Connection { get; }

    public byte Id { get; }

    /// <summary>Gives the place back once. The last one to leave closes the connection and waits for that.</summary>
    public Task ReleaseAsync(bool isIdFree) => _pool.ReleaseAsync(_pooled, Id, isIdFree);
}
