using System.Globalization;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// Builds a message from its method, header and body frames. A body in one frame is not copied. The channel serializes
/// access.
/// </summary>
internal sealed class ContentAssembler
{
    private const int FixedHeaderLength = 12;

    private readonly int _maxMessageSize;
    private ContentMethod _method;
    private BlockSegment _properties;
    private ReceiveBlock? _body;
    private bool _hasHeader;
    private int _bodySize;
    private int _filled;

    public ContentAssembler(int maxMessageSize)
    {
        _maxMessageSize = maxMessageSize;
    }

    /// <summary>Gets a value indicating whether no message is on its way, so a method may come next.</summary>
    public bool IsIdle => _method.Kind == ContentKind.None;

    public void Begin(in ContentMethod method) => _method = method;

    /// <summary>Handles a header frame. Returns <see langword="true"/> when the message has no body.</summary>
    public bool TryAddHeader(
        ReceivedFrame frame,
        out InboundMessage message)
    {
        if (IsIdle || _hasHeader)
        {
            throw new HareProtocolException("The broker sent a content header that belongs to no message.");
        }

        var payloadLength = frame.Length - FrameTypes.Overhead;
        var reader = new WireReader(frame.Span.Slice(FrameTypes.HeaderSize, payloadLength));
        var classId = reader.ReadUInt16();
        _ = reader.ReadUInt16();
        var bodySize = reader.ReadUInt64();
        if (classId != MethodIds.BasicClass)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a content header for class {classId}."));
        }

        if (bodySize > (ulong)_maxMessageSize)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a message of {bodySize} bytes. The limit of this client is {_maxMessageSize}."));
        }

        _properties = BlockSegment.Retain(
            frame,
            FrameTypes.HeaderSize + FixedHeaderLength,
            payloadLength - FixedHeaderLength);
        _hasHeader = true;
        _bodySize = (int)bodySize;
        _filled = 0;
        return TryFinish(default, _bodySize == 0, out message);
    }

    /// <summary>Handles a body frame. Returns <see langword="true"/> when the message is complete.</summary>
    public bool TryAddBody(
        ReceivedFrame frame,
        out InboundMessage message)
    {
        if (!_hasHeader)
        {
            throw new HareProtocolException("The broker sent a content body that belongs to no message.");
        }

        var length = frame.Length - FrameTypes.Overhead;
        if (length > _bodySize - _filled)
        {
            throw new HareProtocolException("The broker sent more content than the header declares.");
        }

        if (length == _bodySize)
        {
            return TryFinish(BlockSegment.Retain(frame, FrameTypes.HeaderSize, length), isComplete: true, out message);
        }

        _body ??= ReceiveBlock.Rent(_bodySize);
        frame.Span.Slice(FrameTypes.HeaderSize, length).CopyTo(_body.GetSpan(_filled, length));
        _filled += length;
        return TryFinish(new BlockSegment(_body, 0, _bodySize), _filled == _bodySize, out message);
    }

    /// <summary>Drops an incomplete message.</summary>
    public void Reset()
    {
        _properties.Release();
        _body?.Release();
        Clear();
    }

    private bool TryFinish(
        BlockSegment body,
        bool isComplete,
        out InboundMessage message)
    {
        if (!isComplete)
        {
            message = default;
            return false;
        }

        message = new InboundMessage(_method, _properties, body);
        Clear();
        return true;
    }

    private void Clear()
    {
        _method = default;
        _properties = default;
        _body = null;
        _hasHeader = false;
    }
}
