using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Times each enricher of one drill-down phase (#11246). The phase awaits one enricher after another for each result, and a
/// field log could only say the whole phase was slow (about 4 s of an as_of call), never which enricher it went to. Each
/// enricher call gets one Debug line with its own elapsed time, and a phase that takes longer than
/// <see cref="SlowPhaseThreshold"/> gets one Info line naming its three slowest calls, which is the line a default-level log
/// carries. It is the drill-down's twin of <see cref="CollectorPassTimer"/>, and like it runs nothing beside the work.
/// </summary>
internal sealed class DrillDownPassTimer
{
    /// <summary>A phase longer than this logs its slowest enricher calls at Info.</summary>
    internal static readonly TimeSpan SlowPhaseThreshold = TimeSpan.FromSeconds(2);

    private const string LogSource = "DrillDownCollector";
    private const int SlowestShown = 3;

    private readonly string _serverName;
    private readonly int _serverId;
    private readonly TimeSpan _slowPhaseThreshold;
    private readonly long _phaseStarted = Stopwatch.GetTimestamp();
    private readonly List<(string Name, TimeSpan Elapsed)> _timings = [];

    internal DrillDownPassTimer(string serverName, int serverId, TimeSpan? slowPhaseThreshold = null)
    {
        _serverName = serverName;
        _serverId = serverId;
        _slowPhaseThreshold = slowPhaseThreshold ?? SlowPhaseThreshold;
    }

    /// <summary>The enricher calls timed so far, in the order they ran.</summary>
    internal IReadOnlyList<(string Name, TimeSpan Elapsed)> Timings
    {
        get
        {
            lock (_timings) return [.. _timings];
        }
    }

    /// <summary>Runs one enricher call and logs how long it took. A call that throws logs nothing and rethrows: the caller's own catch decides what a failed drill-down means.</summary>
    internal async Task RunAsync(string enricherName, Func<Task> enrich)
    {
        var started = Stopwatch.GetTimestamp();
        await enrich();
        var elapsed = Stopwatch.GetElapsedTime(started);

        lock (_timings) _timings.Add((enricherName, elapsed));
        AppLogger.Debug(LogSource,
            $"{enricherName} took {FormatMs(elapsed)} ms for {_serverName} (server {_serverId})");
    }

    /// <summary>Ends the phase: one Info line naming the slowest enricher calls when the phase was slow, nothing otherwise.</summary>
    internal void Finish()
    {
        var total = Stopwatch.GetElapsedTime(_phaseStarted);
        if (total <= _slowPhaseThreshold)
        {
            return;
        }

        var timings = Timings;
        var slowest = string.Join(", ", timings
            .OrderByDescending(t => t.Elapsed)
            .Take(SlowestShown)
            .Select(t => $"{t.Name} {FormatMs(t.Elapsed)} ms"));
        AppLogger.Info(LogSource,
            $"Drill-down took {FormatMs(total)} ms for {_serverName} (server {_serverId}) across {timings.Count} enricher calls, slowest: {slowest}");
    }

    private static string FormatMs(TimeSpan elapsed) =>
        ((long)elapsed.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);
}
