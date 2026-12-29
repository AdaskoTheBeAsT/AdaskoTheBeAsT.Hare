using System.Numerics;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>The ids of the producers or consumers on one connection. The owner serializes access.</summary>
internal sealed class EntityIdSet
{
    private const int BitsPerWord = 64;

    private readonly ulong[] _used = new ulong[StreamConnection.MaxEntities / BitsPerWord];
    private readonly int _capacity;

    public EntityIdSet(int capacity)
    {
        _capacity = capacity;
    }

    public bool TryTake(out byte id)
    {
        for (var word = 0; word < _used.Length; word++)
        {
            var candidate = (word * BitsPerWord) + BitOperations.TrailingZeroCount(~_used[word]);
            if (candidate < (word + 1) * BitsPerWord
                && candidate < _capacity)
            {
                _used[word] |= 1UL << (candidate % BitsPerWord);
                id = (byte)candidate;
                return true;
            }
        }

        id = 0;
        return false;
    }

    public void Return(byte id) => _used[id / BitsPerWord] &= ~(1UL << (id % BitsPerWord));
}
