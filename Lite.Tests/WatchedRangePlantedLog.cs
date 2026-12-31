/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;
using Xunit;

namespace PerformanceMonitor.WatchedRangeTests;

/// <summary>
/// One planted <c>collection_log</c> and what it must be judged as (#12948). Lite.Tests and Darling.Tests compile the same file, so the
/// DuckDB and the PostgreSQL read are held to one answer.
/// </summary>
internal static class WatchedRangePlantedLog
{
    internal const string AbandonedNote = "wall-clock budget (60s) reached; cycle abandoned";

    internal const string ThresholdOffNote = "blocked_process_threshold_off=1";

    internal const string LossUnknownNote = "shred_gated=0 ring_buffer_loss_unknown=1 ring_buffer_loss_window_s=60";

    internal const string SessionRestartedNote = "xe_session_restarted=1 shred_gated=0";

    internal const string ServerRestartedNote = "sql_server_restarted=1";

    /// <summary>One run, with its age in hours at the end of the range.</summary>
    internal sealed record Run(string Collector, double HoursBefore, string Status = "SUCCESS", string? Note = null);

    internal static readonly IReadOnlyList<Run> Runs =
    [
        .. Hourly("waiting_tasks", 24, 0),
        .. Hourly("query_snapshots", 24, 12),
        .. Hourly("dmv_blocking_snapshot", 24, 14),
        .. Hourly("dmv_blocking_snapshot", 8, 0),
        .. Hourly("memory_clerks", 24, 0).Select(r => r with { Status = "ERROR" }),
        .. Hourly("latch_stats", 24, 0).Select(r => r with { Note = AbandonedNote }),
        .. Hourly("blocked_process_report", 24, 0).Select(r => r with { Note = ThresholdOffNote }),
        .. Hourly("tempdb_stats", 3, 0),
        .. Hourly("perfmon_stats", 24, 0).Where(r => r.HoursBefore % 4 == 0),
        new("trace_flags", 20),
        /* Catching-up collectors (#12948). The two rules read a run's status and note, so any collector can carry the threshold note. */
        .. Hourly("job_history", 24, 15),
        .. Hourly("job_history", 14, 9).Select(r => r with { Note = ThresholdOffNote }),
        .. Hourly("job_history", 8, 0),
        /* A session that could not be created or is not running records nothing. One whose read was refused still records (#12948). */
        .. Hourly("deadlocks", 24, 15),
        .. Hourly("deadlocks", 14, 9).Select(r => r with { Status = "PERMISSIONS", Note = "Failed to ensure deadlock XE session: denied" }),
        .. Hourly("deadlocks", 8, 0),
        .. Hourly("attention", 24, 15),
        .. Hourly("attention", 14, 9).Select(r => r with { Status = "ERROR", Note = "Failed to read client timeout XE session: XE session [Own] is not running" }),
        .. Hourly("attention", 8, 0),
        .. Hourly("long_query_completions", 24, 15),
        .. Hourly("long_query_completions", 14, 9).Select(r => r with { Status = "PERMISSIONS", Note = "The XE session could not be created because the monitoring login lacks the permission" }),
        .. Hourly("long_query_completions", 8, 0),
        .. Hourly("default_trace_events", 24, 15),
        .. Hourly("default_trace_events", 14, 9).Select(r => r with { Status = "PERMISSIONS", Note = "Failed to read deadlock XE session: VIEW SERVER STATE permission was denied" }),
        .. Hourly("default_trace_events", 8, 0),
        new("system_health_events", 26),
        .. Hourly("system_health_events", 20, 0),
        new("cpu_utilization", 26),
        new("cpu_utilization", 25.75, "SESSION_MISSING"),
        .. Hourly("cpu_utilization", 20, 0),
        new("query_store", 26),
        .. Hourly("query_store", 20, 0),
        /* A session created or restarted in a pause (#13020): in the middle after a longer pause that was caught up, before the first
           run, before the run after the end, and with no pause before it. */
        .. Hourly("memory_pressure_events", 24, 22),
        .. Hourly("memory_pressure_events", 14, 12),
        new("memory_pressure_events", 6, Note: LossUnknownNote),
        .. Hourly("memory_pressure_events", 5, 0),
        new("pg_instance_events", 26),
        new("pg_instance_events", 20, Note: SessionRestartedNote),
        .. Hourly("pg_instance_events", 19, 0),
        .. Hourly("pg_wait_insights", 24, 8),
        new("pg_wait_insights", -0.25, Note: SessionRestartedNote),
        /* SQL Server restarted in the pause (#13026). system_health_events has the same runs without the note. */
        new("pg_cron_job_runs", 26),
        new("pg_cron_job_runs", 20, Note: ServerRestartedNote),
        .. Hourly("pg_cron_job_runs", 19, 0),
        .. Hourly("ssrs_execution_log", 24, 15),
        .. Hourly("ssrs_execution_log", 8, 4),
        new("ssrs_execution_log", 3, Note: LossUnknownNote),
        .. Hourly("ssrs_execution_log", 2, 0),
    ];

    private static IEnumerable<Run> Hourly(string collector, int from, int to) =>
        Enumerable.Range(to, from - to + 1).Select(h => new Run(collector, h));

    /// <summary>Ranges with no good run in them, by their ends in hours before the planted end. The next run that reads back covers one however
    /// late it came (#12948, #13645), but not when nothing was recorded until then.</summary>
    internal static readonly IReadOnlyList<(string Collector, double From, double To, WatchKind Kind)> InsideAPause =
    [
        ("deadlocks", 7.7, 7.1, WatchKind.AllClear),
        ("ssrs_execution_log", 14, 11.5, WatchKind.AllClear),
        ("default_trace_events", 13.5, 11.5, WatchKind.AllClear),
        ("query_snapshots", 11, 9, WatchKind.NotWatched),
        /* A lost run after the range, one before it, and a session that restarted in the pause. */
        ("attention", 14.95, 14.05, WatchKind.NotWatched),
        ("cpu_utilization", 24, 22, WatchKind.NotWatched),
        ("pg_instance_events", 24, 22, WatchKind.NotWatched),
        /* No run was due between two daily ones, so nothing looked (#13645). */
        ("trace_flags", 10, 9.75, WatchKind.NotWatched),
    ];

    internal static void CheckInsideAPause(string collector, WatchKind kind, WatchedRange? range)
    {
        Assert.NotNull(range);
        Assert.Equal(0, range.OkRuns);
        var verdict = range.Judge();
        Assert.True(kind == verdict.Kind, $"{collector}: expected {kind}, got {verdict.Kind}: {verdict.Sentence} from {range}");
    }

    internal static void Check(Func<string, int, WatchedRange?> read, DateTime end)
    {
        void Expect(string collector, int hours, WatchKind kind, double? fromHours = null, double? toHours = null, (double From, double To)? hole = null)
        {
            var range = read(collector, hours);
            Assert.NotNull(range);
            var verdict = range.Judge();
            Assert.True(kind == verdict.Kind, $"{collector} over {hours}h: expected {kind}, got {verdict.Kind}: {verdict.Sentence} from {range}");
            if (fromHours is { } f) Assert.Equal(end.AddHours(-f), verdict.FromUtc);
            if (toHours is { } t) Assert.Equal(end.AddHours(-t), verdict.ToUtc);
            if (hole is { } h)
            {
                Assert.Equal(end.AddHours(-h.From), range.HoleFromUtc);
                Assert.Equal(end.AddHours(-h.To), range.HoleToUtc);
                Assert.Contains($"{WatchedRange.DefaultTime(end.AddHours(-h.From))} to {WatchedRange.DefaultTime(end.AddHours(-h.To))}", verdict.Sentence!, StringComparison.Ordinal);
            }
        }

        Expect("waiting_tasks", 24, WatchKind.AllClear);
        Expect("query_snapshots", 24, WatchKind.PartlyWatched, 24, 12);
        Expect("dmv_blocking_snapshot", 24, WatchKind.PartlyWatched, 24, 0, (14, 8));
        Expect("memory_clerks", 24, WatchKind.EveryRunFailed);
        Expect("latch_stats", 24, WatchKind.EveryRunFailed);
        Expect("blocked_process_report", 24, WatchKind.EveryRunFailed);
        /* #13750: a range that is over tells the setting in the past. */
        foreach (var (to, setting) in new[] { (DateTime.UtcNow, "is 0 on this server"), (DateTime.UtcNow.AddHours(-1), "was 0 in this range") })
        {
            Assert.Equal($"The blocked process threshold {setting}, so no blocked process report was raised and nothing was watched.",
                (read("blocked_process_report", 24)! with { StartUtc = to.AddHours(-24), EndUtc = to }).Judge().Sentence);
        }

        Assert.Contains("no run finished its read (last: at ", read("latch_stats", 24)!.Judge().Sentence!, StringComparison.Ordinal);
        Expect("memory_grant_stats", 24, WatchKind.NotWatched);
        Expect("tempdb_stats", 24, WatchKind.PartlyWatched, 3, 0);
        Expect("perfmon_stats", 24, WatchKind.AllClear);
        Expect("trace_flags", 4, WatchKind.NotWatched);
        Expect("job_history", 24, WatchKind.PartlyWatched, 24, 0, (15, 8));
        Expect("system_health_events", 24, WatchKind.AllClear, 24, 0);
        Expect("deadlocks", 24, WatchKind.PartlyWatched, 24, 0, (15, 8));
        Expect("attention", 24, WatchKind.PartlyWatched, 24, 0, (15, 8));
        Expect("long_query_completions", 24, WatchKind.PartlyWatched, 24, 0, (15, 8));
        Expect("default_trace_events", 24, WatchKind.AllClear, 24, 0);
        Expect("cpu_utilization", 24, WatchKind.PartlyWatched, 20, 0);
        Expect("query_store", 24, WatchKind.PartlyWatched, 20, 0);
        Expect("memory_pressure_events", 24, WatchKind.PartlyWatched, 24, 0);
        Assert.Contains(" 12 to 6",
            read("memory_pressure_events", 24)!.Judge(t => $"{(end - t).TotalHours:0}").Sentence, StringComparison.Ordinal);
        Expect("pg_instance_events", 24, WatchKind.PartlyWatched, 20, 0);
        Expect("pg_wait_insights", 24, WatchKind.PartlyWatched, 24, 8);
        Expect("pg_cron_job_runs", 24, WatchKind.PartlyWatched, 20, 0);
        Expect("ssrs_execution_log", 24, WatchKind.AllClear, 24, 0);
    }
}
