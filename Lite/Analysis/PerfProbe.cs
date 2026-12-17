using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO;

namespace PerformanceMonitorLite.Analysis;

/// <summary>MEASUREMENT ONLY (#11985): spans of one analyze_server call, written to the file PM_PROBE_OUT names. Not part of the fix.</summary>
internal static class PerfProbe
{
    internal static readonly string? Path = Environment.GetEnvironmentVariable("PM_PROBE_OUT");
    internal static readonly string Toggle = Environment.GetEnvironmentVariable("PM_PROBE_TOGGLE") ?? "none";
    internal static bool On => !string.IsNullOrEmpty(Path);
    private static long _t0;
    private static TimeSpan _cpu0;
    private static readonly ConcurrentQueue<string> Lines = new();

    internal static void Begin()
    {
        if (!On || _t0 != 0) return;
        _t0 = Stopwatch.GetTimestamp();
        _cpu0 = Process.GetCurrentProcess().TotalProcessorTime;
    }

    internal static long Now() => Stopwatch.GetTimestamp();

    private static double Ms(long ts) => Stopwatch.GetElapsedTime(_t0, ts).TotalMilliseconds;

    internal static void Span(string label, long startTs)
    {
        if (!On || _t0 == 0) return;
        var now = Stopwatch.GetTimestamp();
        Lines.Enqueue(string.Create(CultureInfo.InvariantCulture, $"SPAN\t{label}\t{Ms(startTs):0}\t{Ms(now):0}\t{Stopwatch.GetElapsedTime(startTs, now).TotalMilliseconds:0}"));
    }

    internal static void Note(string text)
    {
        if (!On) return;
        Lines.Enqueue("NOTE\t" + text);
    }

    internal static void Dump(string tryLabel)
    {
        if (!On) return;
        var cpu = (Process.GetCurrentProcess().TotalProcessorTime - _cpu0).TotalMilliseconds;
        Lines.Enqueue(string.Create(CultureInfo.InvariantCulture, $"CPU\tcall cpu {cpu:0} ms cores {Environment.ProcessorCount}"));
        var all = new System.Collections.Generic.List<string>();
        foreach (var l in Lines) all.Add(tryLabel + "\t" + l);
        File.AppendAllLines(Path!, all);
    }
}
