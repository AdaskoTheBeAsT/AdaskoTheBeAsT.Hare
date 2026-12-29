using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Remembers the numbers of all log events.</summary>
internal sealed class RecordingLogger
    : ILogger,
        ILoggerFactory
{
    private readonly ConcurrentQueue<int> _events = new();

    public IReadOnlyCollection<int> Events => _events;

    public ILogger CreateLogger(string categoryName) => this;

    public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();

    public IDisposable? BeginScope<TState>(TState state)
        where TState : notnull =>
        null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter) =>
        _events.Enqueue(eventId.Id);

    public void Dispose()
    {
        // There is nothing to release.
    }
}
