/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 3, part V: the reads behind the first open of the Viewer tabs Overview, Wait Stats, Queries and Daily Summary, each timed as the
/// first call of a fresh process after a cold store start, held to the same budget as the MCP tools and the Web pages
/// (<see cref="DarlingFirstCallBudgetHarness.BudgetMs"/>). It is a Windows-only class: the Viewer is a WPF project, so the Linux job's build leaves
/// this file out and the <c>darling-first-call-budget-viewer</c> job (windows-latest) runs it.
///
/// <para>The child builds a <see cref="ViewerDataService"/> the way the Viewer does at start (the store's connection string and the saved connection
/// timeout, 5 seconds by default) over the seeded store and makes ONE call, so the clock holds the connection open and the read, and nothing a tab
/// does in client code. The page list is data, taken from the tabs' own code (<c>ViewerServerTab.xaml.cs</c> RefreshActiveInnerTabAsync,
/// <c>CorrelatedTimelineLanesControl.RefreshAsync</c>, <c>ViewerServerTab.Waits.cs</c>, <c>ViewerServerTab.QueryTrends.cs</c>,
/// <c>ViewerServerTab.DailySummary.cs</c>, <c>ViewerServerTab.QueriesComparison.cs</c>): the default range of the last 24 hours, the live window's
/// tier clock, no database filter. It does not time a tab's reads together with the tab's own concurrency (the Overview's ten reads at once, the
/// Queries trends' three), only each read alone.</para>
///
/// <para>The cold step is the job's own PostgreSQL: <c>pg_ctl stop</c>, then the operating system's standby list is purged with our own code
/// (<see cref="StandbyList"/>), then <c>pg_ctl start</c>. The report says COLD only when every purge worked.</para>
/// </summary>
/* #1776 own-store: the live part runs on its own seeded database inside this class's pass; the tests below touch no store. #11715 phase 3. */
[Collection("darling-config-env")]
public sealed class DarlingFirstCallBudgetHarnessViewer
{
    internal const string ReadEnv = "PM_FIRSTCALL_VIEWER_READ";
    private const string WaitsEnv = "PM_FIRSTCALL_VIEWER_WAITS";
    private const string ServerEnv = "PM_FIRSTCALL_VIEWER_SERVER";
    private const string BinEnv = "PM_FIRSTCALL_PG_BIN";
    private const string DataEnv = "PM_FIRSTCALL_PG_DATA";
    private const string ChildMethod = "*" + nameof(DarlingFirstCallBudgetHarnessViewer) + "." + nameof(ViewerReadChildBody);

    /// <summary>The Viewer's saved connection timeout default (<c>ViewerAppSettings.ConnectionTimeoutSeconds</c>), which MainWindow hands the service.</summary>
    private const int ConnectionTimeoutSeconds = 5;

    /// <summary>The Wait Stats tab plots at most this many of the picked waits (<c>UpdateWaitStatsChartFromPickerAsync</c>: <c>PickerLimits.WaitTypes</c>).</summary>
    internal const int MaxPickedWaits = PerformanceMonitor.Common.PickerLimits.WaitTypes;

    /// <summary>The Query Store comparison's "Compare to" pick: the box opens on None, which reads nothing, so the first real pick, Yesterday.</summary>
    internal const int CompareToYesterday = 1;

    /// <summary>One read of a tab's first open: the tab, the data service method (also the key PM_FIRSTCALL_ONLY names), and what tells two calls of one method apart.</summary>
    internal sealed record ViewerRead(string Tab, string Method, string Detail = "")
    {
        public string Label => "Viewer " + Tab + ": " + Method + (Detail.Length == 0 ? "" : " (" + Detail + ")");
        public string Key => Method + (Detail.Length == 0 ? "" : ":" + Detail);
    }

    /// <summary>What the Viewer's own answers decide: the picked waits of the Wait Stats tab.</summary>
    internal sealed record ViewerFacts(IReadOnlyList<string> PickedWaits);

    private const string EveryTab = "Every tab open";

    /* ═══════════════════════════ the read list ═══════════════════════════ */

    /// <summary>The waits the Wait Stats tab ticks by default and plots: <see cref="ViewerServerTab.GetDefaultWaitTypes"/>, checked items first and by name, at most <see cref="MaxPickedWaits"/>.</summary>
    internal static List<string> PickWaits(List<string> available) =>
        ViewerServerTab.GetDefaultWaitTypes(available).OrderBy(w => w, StringComparer.CurrentCulture).Take(MaxPickedWaits).ToList();

    /// <summary>The reads in tab order. <paramref name="only"/> keeps those whose method name is listed (PM_FIRSTCALL_ONLY).</summary>
    internal static List<ViewerRead> Plan(string[]? only)
    {
        var reads = new List<ViewerRead>
        {
            new(EveryTab, nameof(ViewerDataService.GetServerClockAsync)),
            new(EveryTab, nameof(ViewerDataService.GetServerDataStartAsync)),
            new(EveryTab, nameof(ViewerDataService.GetPickerDataStartAsync)),
            new(EveryTab, nameof(ViewerDataService.GetServerCollectionStateAsync)),
            new(EveryTab, nameof(ViewerDataService.GetPermissionDeniedCollectorCountAsync)),
            new(EveryTab, nameof(ViewerDataService.GetCollectorSchedulesWithRunTimesAsync), "the schedule overrides"),
            new("Overview", nameof(ViewerDataService.GetCpuUtilizationAsync)),
            new("Overview", nameof(ViewerDataService.GetTotalWaitTrendAsync)),
            new("Overview", nameof(ViewerDataService.GetBlockingTrendAsync)),
            new("Overview", nameof(ViewerDataService.GetDeadlockTrendAsync)),
            new("Overview", nameof(ViewerDataService.GetMemoryTrendAsync)),
            new("Overview", nameof(ViewerDataService.GetFileIoOverviewLatencyTrendAsync)),
            new("Overview", nameof(ViewerDataService.GetBaselineStepsForLaneAsync), MetricNames.Cpu),
            new("Overview", nameof(ViewerDataService.GetBaselineStepsForLaneAsync), MetricNames.WaitMsPerSec),
            new("Overview", nameof(ViewerDataService.GetBaselineStepsForLaneAsync), MetricNames.IoLatencyChart),
            new("Overview", nameof(ViewerDataService.GetBaselineStepsForLaneAsync), MetricNames.BlockingPerMinute),
            new("Overview", nameof(ViewerDataService.GetBlockingChartDataStartAsync)),
            new("Overview", nameof(ViewerDataService.GetDeadlocksDataStartAsync)),
            new("Wait Stats", nameof(ViewerDataService.GetDistinctWaitTypesAsync)),
            new("Wait Stats", nameof(ViewerDataService.GetWaitStatsTrendsByTypesAsync), "the default-picked waits"),
            new("Queries", nameof(ViewerDataService.GetQueryDurationAndExecutionCountTrendsAsync)),
            new("Queries", nameof(ViewerDataService.GetProcedureDurationTrendAsync)),
            new("Queries", nameof(ViewerDataService.GetQueryStoreDurationTrendAsync)),
            new("Queries", nameof(ViewerDataService.GetBaselineDiscontinuitiesAsync)),
            new("Daily Summary", nameof(ViewerDataService.GetDailySummaryRangeAsync), "the displayed month"),
            new("Queries", nameof(ViewerDataService.GetQueryStoreComparisonAsync), "compared to Yesterday"),
        };
        return only is { Length: > 0 } ? reads.Where(r => only.Contains(r.Method, StringComparer.Ordinal)).ToList() : reads;
    }

    /// <summary>The calendar's first open: the current UTC month, [first of the month, first of the next).</summary>
    internal static (DateTime From, DateTime To) DisplayedMonth(DateTime nowUtc)
    {
        var first = new DateTime(nowUtc.Year, nowUtc.Month, 1, 0, 0, 0, DateTimeKind.Unspecified);
        return (first, first.AddMonths(1));
    }

    /* ═══════════════════════════ the call ═══════════════════════════ */

    /// <summary>The answer of one call as the report needs it: how many rows it holds, and whether it holds none.</summary>
    internal sealed record Shape(long Rows, bool Empty);

    /// <summary>Counts what a data service answer holds: a list or dictionary by its items (a dictionary of lists by their items), a series by its points, a date by being there.</summary>
    internal static Shape ShapeOf(object? answer)
    {
        switch (answer)
        {
            case null: return new Shape(0, true);
            case string: return new Shape(1, false);
            case QueryTrendSeries q: return new Shape(q.Points.Count, q.Points.Count == 0);
            case QueryStoreTrendSeries s: return new Shape(s.Points.Count, s.Points.Count == 0);
            case IDictionary d:
            {
                long total = 0;
                foreach (DictionaryEntry e in d) total += e.Value is IEnumerable inner and not string ? inner.Cast<object?>().LongCount() : 1;
                return new Shape(total, total == 0);
            }
            case IEnumerable list:
            {
                var count = list.Cast<object?>().LongCount();
                return new Shape(count, count == 0);
            }
            default: return new Shape(1, false);
        }
    }

    private static async Task<object?> CallAsync(ViewerDataService data, ViewerRead read, int serverId, IReadOnlyList<string> waits, DateTime nowUtc, CancellationToken ct)
    {
        var end = nowUtc;
        var start = nowUtc.AddHours(-DarlingFirstCallBudgetHarnessPages.Hours);
        var tierNow = ViewerTimeRangeWindow.TierNowUtc(isLive: true, end);
        return read.Method switch
        {
            nameof(ViewerDataService.GetServerClockAsync) => await data.GetServerClockAsync(serverId, ct),
            nameof(ViewerDataService.GetServerDataStartAsync) => await data.GetServerDataStartAsync(serverId, isPostgres: false, ct),
            nameof(ViewerDataService.GetPickerDataStartAsync) => await data.GetPickerDataStartAsync(serverId, isPostgres: false, dataStart: null, ct),
            nameof(ViewerDataService.GetServerCollectionStateAsync) => await data.GetServerCollectionStateAsync(ct),
            nameof(ViewerDataService.GetPermissionDeniedCollectorCountAsync) => new[] { await data.GetPermissionDeniedCollectorCountAsync(serverId, ct) },
            nameof(ViewerDataService.GetCollectorSchedulesWithRunTimesAsync) => await data.GetCollectorSchedulesWithRunTimesAsync(ct),
            nameof(ViewerDataService.GetCpuUtilizationAsync) => await data.GetCpuUtilizationAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetTotalWaitTrendAsync) => await data.GetTotalWaitTrendAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetBlockingTrendAsync) => await data.GetBlockingTrendAsync(serverId, start, end, null, ct),
            nameof(ViewerDataService.GetDeadlockTrendAsync) => await data.GetDeadlockTrendAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetMemoryTrendAsync) => await data.GetMemoryTrendAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetFileIoOverviewLatencyTrendAsync) => await data.GetFileIoOverviewLatencyTrendAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetBaselineStepsForLaneAsync) => await data.GetBaselineStepsForLaneAsync(serverId, read.Detail, start, end),
            nameof(ViewerDataService.GetBlockingChartDataStartAsync) => await data.GetBlockingChartDataStartAsync(serverId, start, end, null, ct),
            nameof(ViewerDataService.GetDeadlocksDataStartAsync) => await data.GetDeadlocksDataStartAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetDistinctWaitTypesAsync) => await data.GetDistinctWaitTypesAsync(serverId, start, end, null, ct),
            nameof(ViewerDataService.GetWaitStatsTrendsByTypesAsync) => await data.GetWaitStatsTrendsByTypesAsync(serverId, waits.ToList(), start, end, ct),
            nameof(ViewerDataService.GetQueryDurationAndExecutionCountTrendsAsync) =>
                (await data.GetQueryDurationAndExecutionCountTrendsAsync(serverId, start, end, null, tierNow, ct)).Duration,
            nameof(ViewerDataService.GetProcedureDurationTrendAsync) => await data.GetProcedureDurationTrendAsync(serverId, start, end, null, tierNow, ct),
            nameof(ViewerDataService.GetQueryStoreDurationTrendAsync) => await data.GetQueryStoreDurationTrendAsync(serverId, start, end, null, null, ct),
            nameof(ViewerDataService.GetBaselineDiscontinuitiesAsync) => await data.GetBaselineDiscontinuitiesAsync(serverId, start, end, ct),
            nameof(ViewerDataService.GetDailySummaryRangeAsync) => await CalendarAsync(data, serverId, nowUtc, ct),
            nameof(ViewerDataService.GetQueryStoreComparisonAsync) => await CompareAsync(data, serverId, start, end, ct),
            _ => throw new InvalidOperationException(read.Method + " has no call in the Viewer first-call pass"),
        };
    }

    private static async Task<object?> CalendarAsync(ViewerDataService data, int serverId, DateTime nowUtc, CancellationToken ct)
    {
        var (from, to) = DisplayedMonth(nowUtc);
        return await data.GetDailySummaryRangeAsync(serverId, from, to, ct);
    }

    private static async Task<object?> CompareAsync(ViewerDataService data, int serverId, DateTime start, DateTime end, CancellationToken ct)
    {
        var baseline = ViewerServerTab.ShiftComparisonRange(CompareToYesterday, start, end)!.Value;
        return await data.GetQueryStoreComparisonAsync(serverId, start, end, baseline.From, baseline.To, null, ct);
    }

    /* ═══════════════════════════ the child ═══════════════════════════ */

    /// <summary>The body each child process runs. A normal run skips it: nothing sets <see cref="ReadEnv"/>.</summary>
    [Fact]
    public async Task ViewerReadChildBody()
    {
        var key = Environment.GetEnvironmentVariable(ReadEnv);
        Assert.SkipWhen(string.IsNullOrEmpty(key), "runs only as the child of the #11715 Viewer first-call pass");
        var ct = TestContext.Current.CancellationToken;
        var resultFile = Environment.GetEnvironmentVariable(DarlingFirstCallBudgetHarness.ResultEnv)!;
        var read = Plan(null).First(r => r.Key == key);
        var waits = (Environment.GetEnvironmentVariable(WaitsEnv) ?? "").Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var serverId = int.Parse(Environment.GetEnvironmentVariable(ServerEnv)!, CultureInfo.InvariantCulture);
        var store = Environment.GetEnvironmentVariable(DarlingFirstCallBudgetHarness.StoreEnv)!;
        var tool = Environment.GetEnvironmentVariable("PM_FIRSTCALL_TOOL")!;

        DarlingFirstCallBudgetHarness.Row row;
        try
        {
            /* How MainWindow builds it: the store's string and the saved connection timeout. Built before the clock starts, as the Viewer builds it at start. */
            await using var data = new ViewerDataService(store, ConnectionTimeoutSeconds);
            var startedUtc = DateTime.UtcNow;
            var watch = Stopwatch.StartNew();
            object? answer = null;
            string? error = null;
            try { answer = await CallAsync(data, read, serverId, waits, startedUtc, ct); }
            catch (Exception ex) { error = DarlingFirstCallBudgetHarness.Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400); }
            watch.Stop();
            var endedUtc = DateTime.UtcNow;
            var shape = ShapeOf(answer);
            row = error is not null
                ? new DarlingFirstCallBudgetHarness.Row(tool, read.Label, watch.Elapsed.TotalMilliseconds, "exception", 0, error, null, false, [], startedUtc, endedUtc)
                : new DarlingFirstCallBudgetHarness.Row(tool, read.Label, watch.Elapsed.TotalMilliseconds, "data", 0, null,
                    shape.Rows.ToString(CultureInfo.InvariantCulture) + " rows", shape.Empty, [], startedUtc, endedUtc);
        }
        catch (Exception ex)
        {
            row = new DarlingFirstCallBudgetHarness.Row(tool, read.Label, 0, "crashed", 0,
                DarlingFirstCallBudgetHarness.Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400), null, false);
        }

        await File.WriteAllTextAsync(resultFile, JsonSerializer.Serialize(row, new JsonSerializerOptions { PropertyNameCaseInsensitive = true }), ct);
    }

    /* ═══════════════════════════ the cold step ═══════════════════════════ */

    /// <summary>
    /// Empties the operating system's file cache so the next read of the store's files comes from disk: flush the modified page list (a stopped
    /// store leaves its written pages there), then purge the standby list. Both are <c>NtSetSystemInformation</c> calls with
    /// <c>SystemMemoryListInformation</c> and need <c>SeProfileSingleProcessPrivilege</c>, which an administrator holds and has to enable first.
    /// Says why when it could not, and the report then says WARM.
    /// </summary>
    internal static class StandbyList
    {
        private const int SystemMemoryListInformation = 80;
        private const int MemoryFlushModifiedList = 3;
        private const int MemoryPurgeStandbyList = 4;
        private const int TokenAdjustPrivileges = 0x20;
        private const int TokenQuery = 0x8;
        private const int PrivilegeEnabled = 2;

        [StructLayout(LayoutKind.Sequential, Pack = 4)]
        private struct TokenPrivileges
        {
            public int Count;
            public long Luid;
            public int Attributes;
        }

        [DllImport("ntdll.dll")] private static extern int NtSetSystemInformation(int informationClass, ref int information, int length);
        [DllImport("advapi32.dll", SetLastError = true)] private static extern bool OpenProcessToken(IntPtr process, int access, out IntPtr token);
        [DllImport("advapi32.dll", SetLastError = true, CharSet = CharSet.Unicode)] private static extern bool LookupPrivilegeValue(string? system, string name, out long luid);
        [DllImport("advapi32.dll", SetLastError = true)] private static extern bool AdjustTokenPrivileges(IntPtr token, bool disableAll, ref TokenPrivileges state, int length, IntPtr previous, IntPtr returnLength);
        [DllImport("kernel32.dll")] private static extern IntPtr GetCurrentProcess();
        [DllImport("kernel32.dll")] private static extern bool CloseHandle(IntPtr handle);

        /// <summary>Null when the cache was purged, else why not.</summary>
        public static string? TryPurge()
        {
            if (!OperatingSystem.IsWindows()) return "not Windows";
            if (!OpenProcessToken(GetCurrentProcess(), TokenAdjustPrivileges | TokenQuery, out var token)) return "OpenProcessToken failed, error " + Marshal.GetLastWin32Error();
            try
            {
                if (!LookupPrivilegeValue(null, "SeProfileSingleProcessPrivilege", out var luid)) return "LookupPrivilegeValue failed, error " + Marshal.GetLastWin32Error();
                var state = new TokenPrivileges { Count = 1, Luid = luid, Attributes = PrivilegeEnabled };
                if (!AdjustTokenPrivileges(token, false, ref state, 0, IntPtr.Zero, IntPtr.Zero)) return "AdjustTokenPrivileges failed, error " + Marshal.GetLastWin32Error();
                /* AdjustTokenPrivileges returns true when the privilege is not held and sets ERROR_NOT_ALL_ASSIGNED (1300). */
                if (Marshal.GetLastWin32Error() == 1300) return "this account does not hold SeProfileSingleProcessPrivilege (not an administrator)";
                var flush = MemoryFlushModifiedList;
                var status = NtSetSystemInformation(SystemMemoryListInformation, ref flush, sizeof(int));
                if (status != 0) return "flush of the modified page list returned NTSTATUS 0x" + status.ToString("X8", CultureInfo.InvariantCulture);
                var purge = MemoryPurgeStandbyList;
                status = NtSetSystemInformation(SystemMemoryListInformation, ref purge, sizeof(int));
                return status == 0 ? null : "purge of the standby list returned NTSTATUS 0x" + status.ToString("X8", CultureInfo.InvariantCulture);
            }
            finally
            {
                CloseHandle(token);
            }
        }
    }

    /// <summary>Stops the store, purges the file cache, starts the store and waits until it accepts connections. Returns why the cache was not purged, or null.</summary>
    internal static async Task<string?> ColdStepAsync(string bin, string data, string log, string connectionString, CancellationToken ct)
    {
        var pgCtl = Path.Combine(bin, "pg_ctl.exe");
        using (var stop = Process.Start(new ProcessStartInfo(pgCtl, $"-D \"{data}\" -m fast -w stop") { UseShellExecute = false, CreateNoWindow = true, RedirectStandardOutput = true, RedirectStandardError = true })!)
        {
            var output = stop.StandardOutput.ReadToEndAsync(ct);
            var errors = stop.StandardError.ReadToEndAsync(ct);
            await stop.WaitForExitAsync(ct);
            if (stop.ExitCode != 0) Assert.Fail($"pg_ctl stop exited {stop.ExitCode}: {DarlingFirstCallBudgetHarness.Truncate(await output + await errors, 400)}");
        }

        var notPurged = StandbyList.TryPurge();

        /* The server must not inherit this process's output pipes (a server holding them keeps the run's output from ever ending), so it starts through the shell, hidden. */
        using (var start = Process.Start(new ProcessStartInfo(pgCtl, $"-D \"{data}\" -l \"{log}\" -w start") { UseShellExecute = true, WindowStyle = ProcessWindowStyle.Hidden })!)
        {
            await start.WaitForExitAsync(ct);
            if (start.ExitCode != 0) Assert.Fail($"pg_ctl start exited {start.ExitCode}, see {log}");
        }

        var unpooled = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false, Timeout = 5 }.ConnectionString;
        var deadline = DateTime.UtcNow.AddMinutes(3);
        while (true)
        {
            try
            {
                await using var connection = new NpgsqlConnection(unpooled);
                await connection.OpenAsync(ct);
                return notPurged;
            }
            catch (Exception ex) when (ex is NpgsqlException or SocketException or IOException or TimeoutException && DateTime.UtcNow < deadline)
            {
                await Task.Delay(500, ct);
            }
        }
    }

    /* ═══════════════════════════ the report ═══════════════════════════ */

    /// <summary>The markdown and JSON of the Viewer pass: every row with its tab, time, budget verdict and hollow flag, and the COLD or WARM line with its reason.</summary>
    internal static (string Markdown, string Json) BuildReport(IReadOnlyList<DarlingFirstCallBudgetHarness.Row> rows, string coldLine, bool cold, double scale)
    {
        var sorted = rows.OrderByDescending(r => r.Ms).ToList();
        var misses = sorted.Where(DarlingFirstCallBudgetHarness.IsMiss).Select(r => r.Label).ToList();
        var hollow = sorted.Where(r => DarlingFirstCallBudgetHarness.HollowReason(r) is not null).Select(r => r.Label).ToList();
        var text = new StringBuilder();
        text.AppendLine(string.Create(CultureInfo.InvariantCulture,
            $"First call of each read behind the first open of the Viewer tabs Overview, Wait Stats, Queries and Daily Summary, fresh process, seeded 7-day store at scale {scale}. Budget {DarlingFirstCallBudgetHarness.BudgetMs:0} ms."));
        text.AppendLine();
        text.AppendLine(coldLine);
        text.AppendLine();
        text.AppendLine($"Viewer reads: {rows.Count}. Misses: {misses.Count}. Re-timed once because the first call missed: {rows.Count(r => r.Retry is not null)}. Hollow answers (a gap in the seed): {hollow.Count}.");
        if (hollow.Count > 0) text.AppendLine("Hollow: " + string.Join(", ", hollow));
        text.AppendLine();
        text.AppendLine("| Read | Tab | ms | Budget | Rows | Note |");
        text.AppendLine("|---|---|---:|---|---:|---|");
        foreach (var r in sorted)
        {
            var notes = new List<string>();
            if (r.Error is not null) notes.Add(r.Error);
            if (DarlingFirstCallBudgetHarness.HollowReason(r) is { } reason) notes.Add("HOLLOW: " + reason);
            if (r.Jobs is { Count: > 0 }) notes.Add("TimescaleDB job ran during the call: " + string.Join(", ", r.Jobs));
            if (r.Autovacuum is { Count: > 0 }) notes.Add("autovacuum or autoanalyze finished during the call: " + string.Join(", ", r.Autovacuum));
            if (DarlingFirstCallBudgetHarness.RetryNote(r) is { } retried) notes.Add(retried);
            text.AppendLine(string.Create(CultureInfo.InvariantCulture,
                $"| {r.Label} | {r.Page} | {r.Ms:0} | {(DarlingFirstCallBudgetHarness.IsMiss(r) ? "MISS" : "ok")} | {r.Note} | {string.Join(". ", notes).Replace('|', '/').Replace('\n', ' ')} |"));
        }

        var json = JsonSerializer.Serialize(new
        {
            budget_ms = DarlingFirstCallBudgetHarness.BudgetMs,
            cold,
            scale,
            runs = rows.Count,
            misses = misses.Count,
            miss_runs = misses,
            hollow = hollow.Count,
            hollow_runs = hollow,
            rows = sorted.Select(r => new
            {
                r.Label, r.Page, ms = Math.Round(r.Ms, 1), r.Status, rows = r.Note, r.Error, miss = DarlingFirstCallBudgetHarness.IsMiss(r),
                hollow = DarlingFirstCallBudgetHarness.HollowReason(r), jobs = r.Jobs, autovacuum = r.Autovacuum,
                retry_ms = r.Retry is null ? (double?)null : Math.Round(r.Retry.Ms, 1), retry_status = r.Retry?.Status,
            }),
        }, new JsonSerializerOptions { WriteIndented = true });
        return (text.ToString(), json);
    }

    /* ═══════════════════════════ the parent ═══════════════════════════ */

    [Fact]
    public async Task EveryViewerFirstOpenRead_FirstCallInAFreshProcess_IsTimedAgainstTheSeededStore()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 to run the #11715 Viewer first-call pass.");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.False(string.IsNullOrWhiteSpace(admin), "DARLING_TEST_PG names the PostgreSQL cluster the pass seeds into.");
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") is { Length: > 0 } s ? s : "1.0", CultureInfo.InvariantCulture);
        var only = Environment.GetEnvironmentVariable("PM_FIRSTCALL_ONLY")?.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var bin = Environment.GetEnvironmentVariable(BinEnv);
        var dataDir = Environment.GetEnvironmentVariable(DataEnv);
        var restart = !string.IsNullOrWhiteSpace(bin) && !string.IsNullOrWhiteSpace(dataDir);

        var root = Path.Combine(Path.GetTempPath(), "pm-darling-firstcall-viewer-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(root);
        var endAgoMinutes = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_END_AGO_MIN") is { Length: > 0 } ago ? ago : "0", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow.AddMinutes(-endAgoMinutes);
        var seedWatch = Stopwatch.StartNew();
        var state = new DarlingSpeedBudgetState();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin!, end, scale, state, ct);
        Console.WriteLine(FormattableString.Invariant($"Seeded {seeded.DatabaseName} at scale {scale} in {seedWatch.Elapsed.TotalSeconds:0} s."));

        var bodySucceeded = false;
        try
        {
            var server = seeded.Servers.First(x => x.Kind == DarlingSeededServerKind.Busy);
            /* The picked waits are settled BEFORE the first cold step, as the page facts are: no child then finds a page this read warmed. */
            List<string> picked;
            await using (var asker = new ViewerDataService(seeded.ConnectionString, ConnectionTimeoutSeconds))
            {
                var nowUtc = DateTime.UtcNow;
                picked = PickWaits(await asker.GetDistinctWaitTypesAsync(server.ServerId, nowUtc.AddHours(-DarlingFirstCallBudgetHarnessPages.Hours), nowUtc, null, ct));
            }

            var rows = new List<DarlingFirstCallBudgetHarness.Row>();
            var notPurged = new List<string>();
            var topUp = new DarlingSpeedBudgetTopUp();
            /* #11715: the call of each read, kept to time again after the pass if the read misses: a fresh cold start with the same arguments. */
            var again = new Dictionary<string, Func<Task<DarlingFirstCallBudgetHarness.Row>>>(StringComparer.Ordinal);
            foreach (var read in Plan(only))
            {
                async Task<DarlingFirstCallBudgetHarness.Row> TimeOnce()
                {
                    if (await topUp.TopUpIfDueAsync(seeded.ConnectionString, end, ct))
                        Console.WriteLine(FormattableString.Invariant($"Top-up {topUp.Runs} before {read.Label}."));

                    if (restart)
                    {
                        if (await ColdStepAsync(bin!, dataDir!, Path.Combine(root, "pg-start.log"), seeded.ConnectionString, ct) is { } why) notPurged.Add(why);
                    }

                    var timed = await DarlingFirstCallBudgetHarness.RunChildAsync(
                        read.Method, read.Label, [], [], seeded.ConnectionString, root, ct, ChildMethod,
                        new Dictionary<string, string>
                        {
                            [ReadEnv] = read.Key,
                            [WaitsEnv] = string.Join('\n', picked),
                            [ServerEnv] = server.ServerId.ToString(CultureInfo.InvariantCulture),
                        });
                    return await DarlingFirstCallBudgetHarness.WithBackgroundWorkAsync(seeded.ConnectionString, timed with { Page = read.Tab }, ct);
                }

                rows.Add(await TimeOnce());
                again[read.Label] = TimeOnce;
            }

            /* #11715: a read that missed is timed once more, and misses only if it misses both times. */
            rows = await DarlingFirstCallBudgetHarness.RetimeMissesAsync(rows, r => again.TryGetValue(r.Label, out var call) ? call() : null);

            var cold = restart && notPurged.Count == 0;
            var coldLine = !restart
                ? "WARM: PM_FIRSTCALL_PG_BIN and PM_FIRSTCALL_PG_DATA were not set, so no call started from a cold store."
                : cold
                    ? "COLD: before each call the store was stopped, the operating system's modified and standby page lists were purged, and the store was started."
                    : "WARM: the store was restarted before each call, but the operating system's file cache was not purged (" + notPurged[0] + "), so its pages may still be warm.";
            var (markdown, json) = BuildReport(rows, coldLine, cold, scale);
            Console.WriteLine(markdown);
            if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outDir)
            {
                Directory.CreateDirectory(outDir);
                File.WriteAllText(Path.Combine(outDir, "darling-first-call-budget-viewer.md"), markdown);
                File.WriteAllText(Path.Combine(outDir, "darling-first-call-budget-viewer.json"), json);
            }

            var crashed = rows.Where(r => r.Status is "crashed" or "timeout").Select(r => $"{r.Label}: {r.Error}").ToArray();
            Assert.True(crashed.Length == 0, "a child process crashed or timed out:" + Environment.NewLine + string.Join(Environment.NewLine, crashed));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
            try { Directory.Delete(root, recursive: true); }
            catch (IOException) { /* best-effort cleanup of the temp folder */ }
            catch (UnauthorizedAccessException) { /* best-effort */ }
        }
    }

    /* ═══════════════════════════ tests of the read list, the shapes and the report ═══════════════════════════ */

    [Fact]
    public void ThePlan_HasEveryReadOfTheFourTabsTheirFirstOpenAndTheComparison_AndOnlyKeepsTheNamedMethods()
    {
        var all = Plan(null);
        Assert.Equal(all.Count, all.Select(r => r.Key).Distinct().Count());
        Assert.Equal(4, all.Count(r => r.Method == nameof(ViewerDataService.GetBaselineStepsForLaneAsync)));
        Assert.Equal(new[] { "Every tab open", "Overview", "Wait Stats", "Queries", "Daily Summary" }, all.Select(r => r.Tab).Distinct().ToArray());
        Assert.Contains(all, r => r.Method == nameof(ViewerDataService.GetQueryStoreComparisonAsync) && r.Tab == "Queries");

        var one = Plan([nameof(ViewerDataService.GetBaselineStepsForLaneAsync)]);
        Assert.Equal(4, one.Count);
        Assert.All(one, r => Assert.Equal(nameof(ViewerDataService.GetBaselineStepsForLaneAsync), r.Method));
        Assert.Empty(Plan(["GetNothingAsync"]));
    }

    [Fact]
    public void ThePickedWaits_AreTheTabsDefaultsByNameWithinTheLimit_AndAShortListKeepsAllItsDefaults()
    {
        var available = new List<string> { "THREADPOOL", "WRITELOG", "ASYNC_NETWORK_IO" };
        available.AddRange(Enumerable.Range(0, 40).Select(i => "PAGELATCH_" + i.ToString("00", CultureInfo.InvariantCulture)));
        var defaults = ViewerServerTab.GetDefaultWaitTypes(available);
        Assert.Equal(MaxPickedWaits, defaults.Count);
        var picked = PickWaits(available);
        Assert.Equal(MaxPickedWaits, picked.Count);
        Assert.All(picked, w => Assert.Contains(w, defaults));
        Assert.Equal(picked.OrderBy(w => w, StringComparer.CurrentCulture).ToList(), picked);

        Assert.Equal(new[] { "THREADPOOL", "WRITELOG" }, PickWaits(["WRITELOG", "THREADPOOL"]).ToArray());
        Assert.Empty(PickWaits([]));
    }

    [Fact]
    public void TheDisplayedMonth_IsTheCurrentUtcMonthFromItsFirstDayToTheNextMonthsFirst()
    {
        Assert.Equal((new DateTime(2026, 12, 1), new DateTime(2027, 1, 1)), DisplayedMonth(new DateTime(2026, 12, 15, 23, 59, 0, DateTimeKind.Utc)));
        Assert.Equal((new DateTime(2028, 2, 1), new DateTime(2028, 3, 1)), DisplayedMonth(new DateTime(2028, 2, 29, 0, 0, 0, DateTimeKind.Utc)));
    }

    [Fact]
    public void AnAnswer_IsEmptyWhenItHoldsNoRowsAndANullDateOrAnEmptyDictionaryOfListsIsEmptyToo()
    {
        Assert.True(ShapeOf(null).Empty);
        Assert.True(ShapeOf(new List<int>()).Empty);
        Assert.True(ShapeOf(new Dictionary<string, List<int>>()).Empty);
        Assert.True(ShapeOf(new Dictionary<string, List<int>> { ["a"] = [], ["b"] = [] }).Empty);
        Assert.Equal(new Shape(3, false), ShapeOf(new Dictionary<string, List<int>> { ["a"] = [1, 2], ["b"] = [3] }));
        Assert.Equal(new Shape(2, false), ShapeOf(new[] { 1, 2 }));
        Assert.Equal(new Shape(1, false), ShapeOf(new[] { 0 }));
        Assert.Equal(new Shape(1, false), ShapeOf(DateTime.UtcNow));
    }

    [Fact]
    public void TheReport_NamesMissesHollowAnswersAndWhetherTheStoreWasCold()
    {
        var rows = new List<DarlingFirstCallBudgetHarness.Row>
        {
            new("GetCpuUtilizationAsync", "Viewer Overview: GetCpuUtilizationAsync", 2500, "data", 0, null, "40 rows", false, Page: "Overview"),
            new("GetDailySummaryRangeAsync", "Viewer Daily Summary: GetDailySummaryRangeAsync", 100, "data", 0, null, "0 rows", true, Page: "Daily Summary"),
            new("GetMemoryTrendAsync", "Viewer Overview: GetMemoryTrendAsync", 50, "data", 0, null, "9 rows", false, Page: "Overview"),
        };
        var (markdown, json) = BuildReport(rows, "WARM: the standby list was not purged (x).", cold: false, 0.01);
        Assert.Contains("WARM: the standby list was not purged (x).", markdown);
        Assert.Contains("Misses: 1.", markdown);
        Assert.Contains("Hollow answers (a gap in the seed): 1.", markdown);
        Assert.Contains("| Viewer Overview: GetCpuUtilizationAsync | Overview | 2500 | MISS | 40 rows |", markdown);
        using var doc = JsonDocument.Parse(json);
        Assert.False(doc.RootElement.GetProperty("cold").GetBoolean());
        Assert.Equal("Viewer Daily Summary: GetDailySummaryRangeAsync", doc.RootElement.GetProperty("hollow_runs")[0].GetString());
    }

    /// <summary>#11715: the Viewer report keeps a re-timed read's first time, adds the re-time, and counts a miss only when both times miss.</summary>
    [Fact]
    public void AReadThatPassedItsRetime_KeepsItsFirstTime_AndIsNotAMiss()
    {
        var spike = new DarlingFirstCallBudgetHarness.Row("GetQueryStoreComparisonAsync", "Viewer Queries: GetQueryStoreComparisonAsync", 7774, "data", 0, null, "9 rows", false, Page: "Queries");
        var slow = spike with { Label = "Viewer Queries: GetQueryStoreDurationTrendAsync", Ms = 3110 };
        var rows = new List<DarlingFirstCallBudgetHarness.Row>
        {
            spike with { Retry = spike with { Ms = 1290 } },
            slow with { Retry = slow with { Ms = 2600 } },
        };
        var (markdown, json) = BuildReport(rows, "WARM: x.", cold: false, 0.01);
        Assert.Contains("Misses: 1.", markdown);
        Assert.Contains("| Viewer Queries: GetQueryStoreComparisonAsync | Queries | 7774 | ok |", markdown);
        Assert.Contains("| Viewer Queries: GetQueryStoreDurationTrendAsync | Queries | 3110 | MISS |", markdown);
        using var doc = JsonDocument.Parse(json);
        var first = doc.RootElement.GetProperty("rows")[0];
        Assert.Equal(7774, first.GetProperty("ms").GetDouble());
        Assert.Equal(1290, first.GetProperty("retry_ms").GetDouble());
        Assert.False(first.GetProperty("miss").GetBoolean());
        Assert.True(doc.RootElement.GetProperty("rows")[1].GetProperty("miss").GetBoolean());
    }
}
