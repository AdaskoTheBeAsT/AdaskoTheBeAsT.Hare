using System;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Resilience;

/// <summary>A connection that a <see cref="ConnectionSupervisor{TConnection}"/> can watch.</summary>
public interface ISupervisedConnection : IAsyncDisposable
{
    bool IsOpen { get; }

    /// <summary>Gets a task that finishes, without an error, when the connection is gone.</summary>
    Task Completion { get; }
}
