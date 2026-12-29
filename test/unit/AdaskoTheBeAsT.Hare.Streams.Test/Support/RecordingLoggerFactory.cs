using System;
using System.Collections.Concurrent;
using System.Linq;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Keeps the event numbers and texts of all log entries, with the texts of their exceptions.</summary>
internal sealed class RecordingLoggerFactory
    : ILoggerFactory,
        ILogger
{
    private readonly ConcurrentQueue<(int EventId, string Text)> _entries = new();

    public string[] AllTexts => [.. _entries.Select(entry => entry.Text)];

    public string[] Texts(int eventId) =>
        [.. _entries.Where(entry => entry.EventId == eventId).Select(entry => entry.Text)];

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
        _entries.Enqueue((eventId.Id, $"{formatter(state, exception)} {exception}"));

    public void Dispose() => _entries.Clear();
}
