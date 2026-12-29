using System;
using System.Collections.Generic;
using System.Globalization;

namespace AdaskoTheBeAsT.Hare.PerformanceTests;

/// <summary>
/// Measures the processor time of this process. When the broker is the slowest part, two clients have the same speed,
/// and only the processor time shows which one works less.
/// </summary>
public sealed class CpuMeter
{
    private readonly List<double> _microsecondsPerMessage = [];
    private TimeSpan _start;

    public void Start() => _start = Environment.CpuUsage.TotalTime;

    public void Stop(int messages) =>
        _microsecondsPerMessage.Add((Environment.CpuUsage.TotalTime - _start).TotalMicroseconds / messages);

    /// <summary>Writes the median to the output of BenchmarkDotNet.</summary>
    public void Report(string name)
    {
        if (_microsecondsPerMessage.Count == 0)
        {
            return;
        }

        _microsecondsPerMessage.Sort();
        var median = _microsecondsPerMessage[_microsecondsPerMessage.Count / 2];
        Console.WriteLine(
            string.Create(
                CultureInfo.InvariantCulture,
                $"// CPU {name}: {median:F3} us per message"));
    }
}
