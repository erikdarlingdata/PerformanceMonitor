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

using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The PostgreSQL Timeline tab's strips and mark rows from the reads' answers (#12805), the Viewer's twin of the web's
/// <c>pg-timeline-model.js</c>. All times are UTC. Each strip and row keeps its own sentence.
/// </summary>
internal static class PgTimelineModel
{
    /// <summary>One read's answer. <paramref name="Status"/> is the sentence that stands in for it (null when the read has rows, or has
    /// nothing to say beyond the row's own quiet line). <paramref name="Truncated"/> means rows were cut by the read's cap.
    /// <paramref name="SamplerChangedAtUtc"/> is where the wait sampler changed inside the window, which is where the wait load starts.
    /// <paramref name="Sampled"/> means a wait sampler fed the read; false while it is not known.</summary>
    internal sealed record Read<T>(IReadOnlyList<T> Rows, string? Status = null, bool Truncated = false, DateTime? SamplerChangedAtUtc = null,
        bool Sampled = false);

    internal sealed record Reads(
        Read<DarlingPgTrendReader.PgWaitLoadBucket> Waits,
        Read<DarlingPgCpuUtilizationReader.CpuSample> Cpu,
        Read<DarlingPgTrendReader.PgServerTrendPoint> Server,
        Read<DarlingPgWriteStatsReader.PgCheckpointTrendPoint> Checkpoints,
        Read<DarlingPgBlockingReader.PgBlockingChainRow> Blocking,
        Read<DarlingPgDeadlockReader.PgDeadlockRow> Deadlocks,
        Read<DarlingPgServerConfigReader.PgConfigChangeRow> Config,
        Read<DarlingPgSchemaChangesReader.PgSchemaChangeRow> Schema,
        Read<DarlingPgLogEventReader.PgLogEventRow> Logs,
        Read<DarlingPgLogEventReader.PgLogEventRow> Vacuum,
        Read<DarlingPgInstanceEventsReader.PgInstanceEventRow> Events,
        Read<ViewerAlertRow> Alerts);

    internal sealed record Point(DateTime TimeUtc, double Value);

    internal sealed record Series(string Label, string Color, IReadOnlyList<Point> Points);

    /// <summary><paramref name="Note"/> replaces the chart when no series has a point.</summary>
    internal sealed record Strip(string Key, string Title, string Unit, IReadOnlyList<Series> Series, double? Max, bool Bytes, string? Note,
        DateTime? SamplerChangedAtUtc = null);

    internal sealed record Mark(DateTime TimeUtc, string Text);

    /// <summary><paramref name="Note"/> replaces the marks when there are none.</summary>
    internal sealed record Row(string Key, string Title, string Color, IReadOnlyList<Mark> Marks, string? Note, string? CapNote);

    internal sealed record Model(IReadOnlyList<Strip> Strips, IReadOnlyList<Row> Rows);

    internal const int BlockingLimit = 50;
    internal const int DeadlockLimit = 25;
    internal const int ConfigLimit = ViewerDataService.PgConfigChangesRowCap;
    internal const int SchemaLimit = 50;
    internal const int LogsLimit = 50;
    internal const int VacuumLimit = 100;
    internal const int EventsLimit = 50;
    internal const int AlertsLimit = 100;

    private static readonly string[] s_classColors = ["#2eaef1", "#ffb74d", "#ef5350", "#81c784", "#ce93d8", "#4db6ac", "#9aa5b1"];

    internal static string Quiet(string label) => $"No {label} in this window.";

    internal const string NoneReported = "None reported in this window.";
    internal const string NoneLogged = "None logged in this window.";

    public static Model Build(Reads reads, DateTime startUtc, DateTime endUtc)
    {
        /* The busiest few classes are lines; the rest stay off the chart. */
        var totals = reads.Waits.Rows
            .SelectMany(b => b.Classes)
            .Where(c => c.WaitMsPerSecond is not null)
            .GroupBy(c => c.WaitClass, StringComparer.Ordinal)
            .Select(g => (Name: g.Key, Total: g.Sum(c => c.WaitMsPerSecond!.Value)))
            .OrderByDescending(x => x.Total)
            .Take(s_classColors.Length - 1)
            .ToList();
        var waits = totals.Select((x, i) => new Series(x.Name, s_classColors[i], Timed(
            reads.Waits.Rows, b => b.BucketStartUtc,
            /* The read leaves out a class with no wait in the bucket. A null total means nothing watched it. */
            b => b.Classes.FirstOrDefault(c => c.WaitClass == x.Name) is { } found ? found.WaitMsPerSecond
                : b.TotalWaitMsPerSecond is null ? (double?)null : 0))).ToList();

        var server = reads.Server.Rows;
        var checkpoints = reads.Checkpoints.Rows;
        var strips = new List<Strip>
        {
            MakeStrip("waits", reads.Waits.Sampled ? "Sampled wait load by class" : "Wait load by class", "ms/sec", reads.Waits.Status, "wait load", waits)
                with { SamplerChangedAtUtc = reads.Waits.SamplerChangedAtUtc },
            MakeStrip("cpu", "CPU", "%", reads.Cpu.Status, "instance CPU",
                [new("CPU", "#2eaef1", Timed(reads.Cpu.Rows, r => r.SampleTimeUtc, r => r.CpuPercent))], max: 100),
            MakeStrip("tps", "Transactions per second", "tx/sec", reads.Server.Status, "server transactions",
                [new("Transactions", "#81c784", Timed(server, p => p.CollectionTimeUtc, p => p.TransactionsPerSecond))]),
            MakeStrip("temp", "Temp spill", "per second", reads.Server.Status, "temp-file spill",
                [new("Temp bytes", "#ffb74d", Timed(server, p => p.CollectionTimeUtc, p => p.TempBytesPerSecond))], bytes: true),
            MakeStrip("checkpoints", "Checkpoints", $"per {CountText.Plural(ViewerDataService.PgTrendBucketMinutes(startUtc, endUtc), "minute")}", reads.Checkpoints.Status, "checkpoints",
            [
                new("Timed", "#9aa5b1", Timed(checkpoints, p => p.CollectionTimeUtc, p => p.CheckpointsTimed)),
                new("Requested", "#ef5350", Timed(checkpoints, p => p.CollectionTimeUtc, p => p.CheckpointsRequested)),
                /* Only a standby makes restart points, so a primary gets no flat third line. */
                .. checkpoints.Any(p => p.Restartpoints > 0)
                    ? new Series[] { new("Restart points", "#81c784", Timed(checkpoints, p => p.CollectionTimeUtc, p => p.Restartpoints)) } : [],
            ]),
        };

        /* Only the checkpoint read can say "None". A clean restart resets no statistics, and a cloud's event list leaves out crashes. */
        var restarts = checkpoints.Where(p => p.Restart).Select(p => new Mark(p.CollectionTimeUtc, "Postmaster restart"))
            .Concat(server.Where(p => p.CounterReset).Select(p => new Mark(p.CollectionTimeUtc, "Stats reset or crash restart")))
            .Concat(reads.Events.Rows.Where(e => e.EventKind is "restart" or "failover").Select(e => new Mark(e.EventTimeUtc, PgDisplay.EventWords(e.EventKind) + " (instance event)")))
            .ToList();
        var restartStatus = checkpoints.Count == 0 ? reads.Checkpoints.Status ?? "Restarts were not measured in this window." : null;

        var rows = new List<Row>
        {
            MakeRow("blocking", "Blocking roots", "#ef5350", reads.Blocking.Status, NoneReported,
                reads.Blocking.Rows.Select(r => new Mark(r.CapturedAt, (r.RootPid == 0 ? "Prepared transaction" : $"Root PID {r.RootPid}") + $", {r.TotalVictims} blocked")),
                reads.Blocking.Truncated ? BlockingLimit : 0, capOrder: "worst"),
            MakeRow("deadlocks", "Deadlocks", "#ab47bc", reads.Deadlocks.Status, NoneReported,
                reads.Deadlocks.Rows.Select(r => new Mark(r.OccurredAtUtc, "Deadlock")),
                reads.Deadlocks.Truncated ? DeadlockLimit : 0),
            MakeRow("config", "Config changes", "#ffb74d", reads.Config.Status, NoneReported,
                reads.Config.Rows.Select(r => new Mark(r.ChangedAtUtc, r.Name + (r.NewValue is null ? "" : " = " + r.NewValue))),
                reads.Config.Truncated ? ConfigLimit : 0),
            MakeRow("schema", "Schema changes", "#64b5f6", reads.Schema.Status, NoneReported,
                reads.Schema.Rows.Select(r => new Mark(r.DetectedAt, $"{PgDisplay.SchemaChangeKind(r.ChangeKind)} {PgDisplay.SchemaChangeObject(r)}".Trim())),
                reads.Schema.Truncated ? SchemaLimit : 0),
            MakeRow("restarts", "Restarts", "#ef5350", restartStatus, "None in this window.", restarts),
            MakeRow("logs", "Log errors", "#ef5350", reads.Logs.Status, NoneReported,
                reads.Logs.Rows.Select(r => new Mark(r.OccurredAtUtc, r.Severity + " " + PgDisplay.LogFamily(r.Family))),
                reads.Logs.Truncated ? LogsLimit : 0),
            MakeRow("autovacuum", "Autovacuum runs", "#4db6ac", reads.Vacuum.Status, NoneLogged,
                reads.Vacuum.Rows.Select(r => new Mark(r.OccurredAtUtc, AutovacuumText(r))),
                reads.Vacuum.Truncated ? VacuumLimit : 0),
            MakeRow("events", "Instance events", "#ce93d8", reads.Events.Status, NoneReported,
                reads.Events.Rows.Select(r => new Mark(r.EventTimeUtc, PgDisplay.EventWords(r.EventKind))),
                reads.Events.Truncated ? EventsLimit : 0),
            MakeRow("alerts", "Alerts", "#ff7043", reads.Alerts.Status, NoneReported,
                reads.Alerts.Rows.Where(a => a.AlertTime > startUtc && a.AlertTime <= endUtc)
                    .Select(a => new Mark(a.AlertTime, $"{a.MetricName} ({a.SeverityDisplay})")),
                reads.Alerts.Truncated ? AlertsLimit : 0),
        };

        return new Model(strips, rows);
    }

    private static string AutovacuumText(DarlingPgLogEventReader.PgLogEventRow r) =>
        r.Metrics.RelationName is null
            ? "Autovacuum run"
            : (r.DatabaseName is null ? "" : r.DatabaseName + ".") + r.Metrics.RelationName + (r.Metrics.IsAnalyze == true ? " (analyze)" : "");

    private static List<Point> Timed<T>(IEnumerable<T> rows, Func<T, DateTime> time, Func<T, double?> value) =>
        rows.Select(r => (Time: time(r), Value: value(r)))
            .Where(x => x.Value is { } v && double.IsFinite(v))
            .Select(x => new Point(x.Time, x.Value!.Value))
            .OrderBy(p => p.TimeUtc)
            .ToList();

    private static Strip MakeStrip(string key, string title, string unit, string? status, string label, IReadOnlyList<Series> series,
        double? max = null, bool bytes = false) =>
        new(key, title, unit, series, max, bytes, series.Any(s => s.Points.Count > 0) ? null : status ?? Quiet(label));

    private static Row MakeRow(string key, string title, string color, string? status, string quiet, IEnumerable<Mark> marks, int cappedAt = 0,
        string capOrder = "newest")
    {
        var ordered = marks.OrderBy(m => m.TimeUtc).ToList();
        return new(key, title, color, ordered, ordered.Count > 0 ? null : status ?? quiet, cappedAt > 0 ? $"{capOrder} {cappedAt} shown" : null);
    }
}
