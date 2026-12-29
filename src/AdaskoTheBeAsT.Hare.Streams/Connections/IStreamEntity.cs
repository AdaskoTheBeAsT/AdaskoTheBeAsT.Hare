using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>A producer or a consumer that a client owns.</summary>
internal interface IStreamEntity : IAsyncDisposable
{
    /// <summary>Gets a task that finishes, without an error, when everything is released.</summary>
    Task Completion { get; }

    /// <summary>Starts it. The caller disposes the entity when this fails.</summary>
    Task StartAsync(CancellationToken cancellationToken);
}
