using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;

namespace AdaskoTheBeAsT.Hare.Core.Messages;

/// <summary>
/// A small ordered map of AMQP values, used for headers, annotations, properties and arguments. Text keys match
/// strings and symbols alike.
/// </summary>
/// <remarks>Lookups scan the entries, because such maps hold only a few of them.</remarks>
public sealed class AmqpMap
    : IReadOnlyCollection<KeyValuePair<AmqpValue, AmqpValue>>,
        IEquatable<AmqpMap>
{
    private readonly List<KeyValuePair<AmqpValue, AmqpValue>> _entries;

    public AmqpMap()
        : this(capacity: 4)
    {
    }

    public AmqpMap(int capacity)
    {
        _entries = [with(capacity)];
    }

    public AmqpMap(IEnumerable<KeyValuePair<string, AmqpValue>> entries)
        : this(capacity: 4)
    {
        ArgumentNullException.ThrowIfNull(entries);
        foreach (var (key, value) in entries)
        {
            this[key] = value;
        }
    }

    public int Count => _entries.Count;

    public AmqpValue this[string key]
    {
        get
        {
            return TryGetValue(key, out var value)
                ? value
                : throw new KeyNotFoundException($"The map has no entry with the key '{key}'.");
        }

        set
        {
            ArgumentNullException.ThrowIfNull(key);
            var index = IndexOf(key);
            if (index >= 0)
            {
                _entries[index] = KeyValuePair.Create(_entries[index].Key, value);
            }
            else
            {
                _entries.Add(KeyValuePair.Create(AmqpValue.FromString(key), value));
            }
        }
    }

    /// <summary>Adds an entry without looking for an existing one.</summary>
    public void Add(
        AmqpValue key,
        AmqpValue value) =>
        _entries.Add(KeyValuePair.Create(key, value));

    public bool ContainsKey(string key) => IndexOf(key) >= 0;

    public bool TryGetValue(
        string key,
        out AmqpValue value)
    {
        var index = IndexOf(key);
        value = index >= 0 ? _entries[index].Value : default;
        return index >= 0;
    }

    /// <summary>Finds an entry whose key can have any kind.</summary>
    public bool TryGetValue(
        AmqpValue key,
        out AmqpValue value)
    {
        for (var i = 0; i < _entries.Count; i++)
        {
            if (_entries[i].Key.Equals(key))
            {
                value = _entries[i].Value;
                return true;
            }
        }

        value = default;
        return false;
    }

    public bool Remove(string key)
    {
        var index = IndexOf(key);
        if (index < 0)
        {
            return false;
        }

        _entries.RemoveAt(index);
        return true;
    }

    public List<KeyValuePair<AmqpValue, AmqpValue>>.Enumerator GetEnumerator() => _entries.GetEnumerator();

    IEnumerator<KeyValuePair<AmqpValue, AmqpValue>> IEnumerable<KeyValuePair<AmqpValue, AmqpValue>>.GetEnumerator() =>
        _entries.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => _entries.GetEnumerator();

    public bool Equals(AmqpMap? other)
    {
        if (other is null
            || other.Count != Count)
        {
            return false;
        }

        foreach (var (key, value) in _entries)
        {
            if (!other.TryGetValue(key, out var otherValue)
                || !otherValue.Equals(value))
            {
                return false;
            }
        }

        return true;
    }

    public override bool Equals(object? obj) => Equals(obj as AmqpMap);

    public override int GetHashCode()
    {
        // The order does not matter for equality, so it must not matter here.
        var hash = Count;
        foreach (var (key, value) in _entries)
        {
            hash ^= HashCode.Combine(key, value);
        }

        return hash;
    }

    public override string ToString() => $"{{{string.Join(", ", _entries.Select(e => $"{e.Key}: {e.Value}"))}}}";

    private int IndexOf(string key)
    {
        for (var i = 0; i < _entries.Count; i++)
        {
            if (_entries[i].Key.TryGetString(out var candidate)
                && string.Equals(candidate, key, StringComparison.Ordinal))
            {
                return i;
            }
        }

        return -1;
    }
}
