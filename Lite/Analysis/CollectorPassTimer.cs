using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Times each fact collector of one analysis pass (#9195). The pass awaits its collectors one after another, and a field
/// log could only say the whole pass was slow (get_analysis_facts took 8.5 s), never which collectors the time went to.
/// Each collector gets one Debug line with its own elapsed time, and a pass that takes longer than
/// <see cref="SlowPassThreshold"/> gets one Info line naming its three slowest collectors, which is the line a default-level
/// log carries. Nothing here runs collectors concurrently or touches what they read. A compare runs one collector beside
/// the others of its pass (#9994), so the timings are kept under a lock. The anomaly detector times its parts the same way
/// (#11246), under its own pass name, part word and log source.
/// </summary>
internal sealed class CollectorPassTimer
{
    /// <summary>A pass longer than this logs its slowest collectors at Info.</summary>
    internal static readonly TimeSpan SlowPassThreshold = TimeSpan.FromSeconds(2);

    private const string FactPassLogSource = "DuckDbFactCollector";
    private const int SlowestShown = 3;

    private readonly string _serverName;
    private readonly int _serverId;
    private readonly string _passName;
    private readonly string _partWord;
    private readonly string _logSource;
    private readonly TimeSpan _slowPassThreshold;
    private readonly long _passStarted = Stopwatch.GetTimestamp();
    private readonly List<(string Name, TimeSpan Elapsed)> _timings = [];
    internal string ProbeTag { get; set; } = "";

    internal CollectorPassTimer(
        string serverName, int serverId, TimeSpan? slowPassThreshold = null,
        string passName = "Fact collection", string partWord = "collectors", string logSource = FactPassLogSource)
    {
        _serverName = serverName;
        _serverId = serverId;
        _slowPassThreshold = slowPassThreshold ?? SlowPassThreshold;
        _passName = passName;
        _partWord = partWord;
        _logSource = logSource;
    }

    /// <summary>Runs one collector and logs how long it took. A collector that throws (the pass was cancelled) logs nothing and rethrows.
    /// A step that is not one of the pass's parts (the detector's baseline gate and archive read plan) passes <paramref name="isPart"/>
    /// false: it gets its Debug line and is left out of the part count and the slowest list (#11246).</summary>
    internal async Task RunAsync(string collectorName, Func<Task> collect, bool isPart = true)
    {
        var started = Stopwatch.GetTimestamp();
        await collect();
        var elapsed = Stopwatch.GetElapsedTime(started);
        PerfProbe.Span(ProbeTag + ":" + collectorName, started);

        if (isPart)
            lock (_timings) _timings.Add((collectorName, elapsed));
        AppLogger.Debug(_logSource,
            $"{collectorName} took {FormatMs(elapsed)} ms for {_serverName} (server {_serverId})");
    }

    /// <summary>Ends the pass: one Info line naming the slowest collectors when the pass was slow, nothing otherwise. A non-empty
    /// <paramref name="archiveFiles"/> (#11657) is the archive files the pass's opted-in reads kept, and ends the line.</summary>
    internal void Finish(string archiveFiles = "")
    {
        var total = Stopwatch.GetElapsedTime(_passStarted);
        if (total <= _slowPassThreshold)
        {
            return;
        }

        List<(string Name, TimeSpan Elapsed)> timings;
        lock (_timings) timings = [.. _timings];
        var slowest = string.Join(", ", timings
            .OrderByDescending(t => t.Elapsed)
            .Take(SlowestShown)
            .Select(t => $"{t.Name} {FormatMs(t.Elapsed)} ms"));
        AppLogger.Info(_logSource,
            $"{_passName} took {FormatMs(total)} ms for {_serverName} (server {_serverId}) across {timings.Count} {_partWord}, slowest: {slowest}"
            + (archiveFiles.Length == 0 ? "" : $", archive files kept: {archiveFiles}"));
    }

    private static string FormatMs(TimeSpan elapsed) =>
        ((long)elapsed.TotalMilliseconds).ToString(CultureInfo.InvariantCulture);
}
