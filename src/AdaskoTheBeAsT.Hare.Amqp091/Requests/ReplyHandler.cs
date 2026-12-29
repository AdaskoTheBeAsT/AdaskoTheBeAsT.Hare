using AdaskoTheBeAsT.Hare.Amqp091.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp091.Requests;

/// <summary>Reads the arguments of a reply. It runs for every reply, also when nobody waits for it any more.</summary>
/// <typeparam name="TResult">The result of the request.</typeparam>
/// <param name="reader">The arguments.</param>
internal delegate TResult ReplyHandler<out TResult>(ref WireReader reader);
