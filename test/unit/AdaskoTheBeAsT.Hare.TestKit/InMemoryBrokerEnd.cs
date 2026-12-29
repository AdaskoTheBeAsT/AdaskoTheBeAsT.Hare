using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>The broker side of an <see cref="InMemoryTransport"/>.</summary>
public sealed class InMemoryBrokerEnd
{
    private readonly ChannelReader<byte[]> _input;
    private readonly ChannelWriter<byte[]> _output;
    private ReadOnlyMemory<byte> _unread;

    internal InMemoryBrokerEnd(
        ChannelReader<byte[]> input,
        ChannelWriter<byte[]> output)
    {
        _input = input;
        _output = output;
    }

    /// <summary>Sends bytes to the client. One call is one network packet.</summary>
    public void Send(ReadOnlySpan<byte> data) => _output.TryWrite(data.ToArray());

    /// <summary>Closes the connection from the broker side.</summary>
    public void Close() => _output.TryComplete();

    /// <summary>Reads exactly this many bytes, or returns <see langword="null"/> when the client closed first.</summary>
    public async Task<byte[]?> ReadExactlyAsync(
        int count,
        CancellationToken cancellationToken)
    {
        var result = new byte[count];
        var filled = 0;
        while (filled < count)
        {
            if (_unread.IsEmpty)
            {
                if (!await _input.WaitToReadAsync(cancellationToken)
                    || !_input.TryRead(out var data))
                {
                    return null;
                }

                _unread = data;
            }

            var part = Math.Min(count - filled, _unread.Length);
            _unread[..part].CopyTo(result.AsMemory(filled));
            _unread = _unread[part..];
            filled += part;
        }

        return result;
    }
}
