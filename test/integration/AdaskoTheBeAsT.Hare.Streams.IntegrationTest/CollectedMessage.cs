using System;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

internal sealed record CollectedMessage(
    string Stream,
    ulong Offset,
    DateTimeOffset Timestamp,
    string Text);
