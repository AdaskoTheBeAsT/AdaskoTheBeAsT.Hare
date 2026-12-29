using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>A method that the client sends, without the channel that it is sent on.</summary>
/// <param name="Name">The name for error messages, for example <c>queue.declare</c>.</param>
/// <param name="Method">The number of the method.</param>
/// <param name="Reply">The number of the method that answers it, or zero.</param>
/// <param name="WriteArguments">Writes the arguments, if there are any.</param>
internal sealed record MethodCall(
    string Name,
    uint Method,
    uint Reply = 0,
    Action<PooledBufferWriter>? WriteArguments = null);
