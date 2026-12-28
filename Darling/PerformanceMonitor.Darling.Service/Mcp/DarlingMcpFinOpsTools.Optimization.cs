/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpFinOpsTools
{
    internal const string OptimizationView = "optimization";

    internal const string OptimizationViewLine =
        "optimization: idle databases, tempdb, waits, costly queries, grants, AWS.";

    internal const string OptimizationViewGuide =
        "optimization answers five sections, each with its own status (ok, empty, unavailable or not_collected, with a message when not collected or unavailable; idle_databases answers unavailable with coverage false when the query stats do not cover each of the 7 complete days before today, and empty only when they do and no database is idle) and its own window, beside server, hours_back, monthly_cost_usd and cost_reason. monthly_cost_usd is the server's registered monthly cost, null with cost_reason 'monthly cost not set' when none is set or it is 0 or less; every est_cost_usd is then null. idle_databases: databases with no query executions in a fixed 7 days (window_days 7; hours_back does not move it), from the latest size snapshot, system databases left out; rows are database_name, total_size_mb, file_count and last_execution_server_local, ordered by total_size_mb descending then database_name; up to 500 rows with database_count and truncated. last_execution_server_local is the monitored server's own clock, not UTC, printed yyyy-MM-ddTHH:mm:ss with no Z, and null when none was recorded. tempdb_pressure: a fixed 24 hours (window_hours 24); rows are metric, current_mb (latest sample), peak_24h_mb and warning, the service's own band text ('' when none), in the fixed order User Objects, Internal Objects, Version Store, Total Reserved. wait_categories: wait time by category over hours_back (categories: CPU is SOS_SCHEDULER_YIELD; Parallelism is the exchange waits CXPACKET, CXCONSUMER, CXSYNC_PORT and CXSYNC_CONSUMER and the hash waits HTDELETE, HTBUILD and HTREPARTITION; Storage, Memory, Network and Locks; Other is everything else); rows are category, total_wait_time_ms, waiting_tasks, pct_of_total (as stored, one decimal), top_wait_type, top_wait_time_ms and est_cost_usd, ordered by total_wait_time_ms descending then category. expensive_queries: the statements with the most CPU over hours_back, clamped to the 3 days of retained query text, with effective_start the UTC start actually read (Z); limit is the top-N here (1-50, default 10; the desktop shows 20) and the only section limit applies to. Rows are database_name, total_cpu_ms, avg_cpu_ms_per_exec, total_reads, avg_reads_per_exec, executions, query_preview (first 200 characters, no full text), has_plan (no plan XML) and est_cost_usd, ordered by total_cpu_ms descending then database_name then query_preview; which of several statements tied at the top-N cut is returned is the engine's choice, since the SQL orders by CPU only. memory_grant_efficiency: a fixed 24 hours (window_hours 24, the desktop's window); one row per UTC day (day yyyy-MM-dd) with avg_granted_mb, avg_used_mb, efficiency_pct, peak_granted_mb, wasted_mb (average granted minus average used, as the desktop), total_grantees, total_waiters, timeout_errors and forced_grants, ordered by day ascending. est_cost_usd is the section's share of the window's monthly budget (monthly cost x hours_back / 730): by wait time among all waits, or by CPU among all queries of the window, listed or not, where the budget covers only the hours from cost_start on (effective_start, or the first good run of the query_stats collector when that is later, or the first stored sample when no run is logged; a gap after it stays in the budget); rounded to 2 places, null when the cost is unset or the rows total 0. est_cost_usd is an attribution of the window's budget, not a measured cost: the wait categories sum to the whole budget, and the expensive_queries rows sum to less when limit leaves queries out. The whole answer is status not_collected only when every section is gated for the server's engine, and status empty only when every section is empty and none is gated; a mix of gated and empty sections returns the payload, each section with its own status. Times are UTC and end in Z except last_execution_server_local. An Aurora or RDS PostgreSQL target answers only server, view, monthly_cost_usd, cost_reason and aws_cost (status, checks and recommendations, as get_finops_recommendations gives them).";

    /// <summary>The fixed ceiling on the idle-database list.</summary>
    internal const int MaxIdleDatabaseRows = 500;

    /// <summary>Test-only: wraps each section read of the optimization view (the section's payload key, then the read to start and
    /// await), so a test can count how many section reads are in flight at once. Held per async flow, as the web dispatch's test entry
    /// is, so only the flow that set it sees it; null in every production run, and the read then runs unwrapped.</summary>
    private static readonly AsyncLocal<Func<string, Func<Task>, Task>?> s_testOnlyOptimizationSectionRead = new();

    internal static Func<string, Func<Task>, Task>? TestOnlyOptimizationSectionRead
    {
        get => s_testOnlyOptimizationSectionRead.Value;
        set => s_testOnlyOptimizationSectionRead.Value = value;
    }

    /// <summary>One section read of the optimization view, through <see cref="TestOnlyOptimizationSectionRead"/> when a test set it.</summary>
    private static async Task<T> SectionAsync<T>(string section, Func<Task<T>> read)
    {
        var wrap = TestOnlyOptimizationSectionRead;
        if (wrap is null)
        {
            return await read();
        }

        Task<T>? started = null;
        await wrap(section, () => started = read());
        return await started!;
    }

    private const int IdleDatabaseWindowDays = 7;
    private const int TempdbWindowHours = 24;
    private const int MemoryGrantWindowHours = 24;

    /// <summary>The idle-database ordering: size descending, then name, so the order is total and a cut never depends on SQL order.</summary>
    internal static List<IdleDatabase> OrderIdleDatabases(IEnumerable<IdleDatabase> rows) =>
        rows.OrderByDescending(r => r.TotalSizeMb)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ToList();

    /// <summary>The wait-category ordering: total wait time descending, then category.</summary>
    internal static List<WaitCategorySummary> OrderWaitCategories(IEnumerable<WaitCategorySummary> rows) =>
        rows.OrderByDescending(r => r.TotalWaitTimeMs)
            .ThenBy(r => r.Category, StringComparer.Ordinal)
            .ToList();

    /// <summary>The expensive-query ordering: CPU descending, then database, then preview.</summary>
    internal static List<ExpensiveQuery> OrderExpensiveQueries(IEnumerable<ExpensiveQuery> rows) =>
        rows.OrderByDescending(r => r.TotalCpuMs)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.QueryPreview, StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// One row's estimated cost, as on the desktop (<see cref="FinOpsCost.Share"/> of <see cref="FinOpsCost.WindowBudget"/>), to 2 places
    /// away from zero. Null when no monthly cost is set or <paramref name="total"/> is 0.
    /// </summary>
    internal static decimal? OptimizationCostShare(decimal part, decimal total, decimal monthly, decimal hoursBack)
    {
        if (monthly <= 0m || total <= 0) return null;
        return FinOpsWireFigures.Clean(Math.Round(FinOpsCost.Share(part, total, FinOpsCost.WindowBudget(monthly, hoursBack)), 2, MidpointRounding.AwayFromZero));
    }

    internal static object IdleDatabaseRow(IdleDatabase r) => new
    {
        database_name = r.DatabaseName,
        total_size_mb = FinOpsWireFigures.Mb(r.TotalSizeMb),
        file_count = r.FileCount,
        /* The monitored server's own clock, read verbatim: no Z, no shifting. */
        last_execution_server_local = r.LastExecutionTime?.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture),
    };

    internal static object TempdbRow(TempdbSummaryMetric r) => new
    {
        metric = r.Metric,
        current_mb = FinOpsWireFigures.Mb(r.CurrentMb),
        peak_24h_mb = FinOpsWireFigures.Mb(r.Peak24hMb),
        warning = r.Warning,
    };

    internal static List<object> WaitCategoryRows(IEnumerable<WaitCategorySummary> rows, decimal monthly, int hoursBack)
    {
        var ordered = OrderWaitCategories(rows);
        var total = ordered.Sum(r => r.TotalWaitTimeMs);
        return ordered.Select(r => (object)new
        {
            category = r.Category,
            total_wait_time_ms = r.TotalWaitTimeMs,
            waiting_tasks = r.WaitingTasks,
            pct_of_total = FinOpsWireFigures.Pct(r.PctOfTotal),
            top_wait_type = r.TopWaitType,
            top_wait_time_ms = r.TopWaitTimeMs,
            est_cost_usd = OptimizationCostShare(r.TotalWaitTimeMs, total, monthly, hoursBack),
        }).ToList();
    }

    internal static List<object> ExpensiveQueryRows(IEnumerable<ExpensiveQuery> rows, decimal monthly, int hoursBack, DateTime nowUtc)
    {
        var ordered = OrderExpensiveQueries(rows);
        return ordered.Select(r => (object)new
        {
            database_name = r.DatabaseName,
            total_cpu_ms = r.TotalCpuMs,
            avg_cpu_ms_per_exec = FinOpsWireFigures.Clean(r.AvgCpuMsPerExec),
            total_reads = r.TotalReads,
            avg_reads_per_exec = TrendPayloads.RoundRate(r.AvgReadsPerExec, 2),
            executions = r.Executions,
            /* #5320: judged on the whole statement, then cut to the 200 characters the SQL preview carries. */
            query_preview = McpHelpers.StatementPreview(r.FullQueryText?.TrimStart(), 200),
            has_plan = r.QueryPlanXml != null,
            query_hash = r.QueryHash,
            est_cost_usd = OptimizationCostShare(r.TotalCpuMs, r.WindowCpuMs, monthly, FinOpsCost.QueryBudgetHours(hoursBack, nowUtc, r.FirstCollectionUtc)),
        }).ToList();
    }

    internal static List<object> MemoryGrantRows(IEnumerable<MemoryGrantEfficiencyDto> rows) =>
        rows.OrderBy(r => r.Day).Select(r => (object)new
        {
            day = r.Day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            avg_granted_mb = FinOpsWireFigures.Mb(r.AvgGrantedMb),
            avg_used_mb = FinOpsWireFigures.Mb(r.AvgUsedMb),
            efficiency_pct = FinOpsWireFigures.Pct(r.EfficiencyPct),
            peak_granted_mb = FinOpsWireFigures.Mb(r.PeakGrantedMb),
            wasted_mb = FinOpsWireFigures.Mb(r.AvgGrantedMb - r.AvgUsedMb),
            total_grantees = r.TotalGrantees,
            total_waiters = r.TotalWaiters,
            timeout_errors = r.TimeoutErrors,
            forced_grants = r.ForcedGrants,
        }).ToList();

    /// <summary>The message inside a not-collected status envelope.</summary>
    private static string? NotCollectedMessage(string status)
    {
        using var doc = JsonDocument.Parse(status);
        return doc.RootElement.GetProperty("message").GetString();
    }

    private static async Task<string> ReadOptimizationAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, int limit, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var (textStart, _) = RetentionTierRouter.ClampToTextHorizon(now, now.AddHours(-hoursBack));
        var timeout = McpCommandDeadlines.ReadSeconds;

        /* An Aurora or RDS PostgreSQL target has one section of its own, answered before any SQL Server read. */
        if (await DarlingMcpPgAwsCost.ReadIfAwsAsync(postgres, resolved.ServerId, resolved.DisplayName, ct) is var (aws, awsMonthly))
        {
            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                view = OptimizationView,
                monthly_cost_usd = awsMonthly > 0m ? awsMonthly : (decimal?)null,
                cost_reason = awsMonthly > 0m ? null : "monthly cost not set",
                aws_cost = new
                {
                    status = DarlingMcpPgAwsCost.SectionStatus(aws),
                    checks = DarlingMcpPgAwsCost.Checks(aws),
                    recommendations = aws.Recommendations.Select(DarlingMcpFinOpsRecommendationsTools.RecommendationRow).ToList(),
                },
            }, McpHelpers.JsonOptions);
        }

        /* The same 7-day coverage rule the recommendation row and the Server Inventory count use: an idle claim needs a query-stats
           sample on each of the last 7 UTC days, else the list is empty and the section says why. */
        var idleRead = await SectionAsync("idle_databases", () =>
            DarlingFinOpsOptimizationReader.GetIdleDatabaseReadAsync(postgres, resolved.ServerId, now.AddDays(-IdleDatabaseWindowDays), timeout, ct));
        var idle = idleRead.Rows;
        /* The 24 hours of wait and query rows are the two largest raw scans the FinOps views make, and a server's first visit pays them
           cold; neither depends on the other, so the two run together and the read takes as long as the slower of them. Only those two:
           each section read holds a pooled connection while it runs, the read pool is bounded (DarlingManagedPostgres.DefaultMaxPoolSize,
           24), and nothing bounds how many first visits run at once, so one read never holds more than two connections. The three cheap
           sections run one at a time around them. */
        var waitsTask = SectionAsync("wait_categories", () =>
            DarlingFinOpsOptimizationReader.GetWaitCategorySummaryAsync(postgres, resolved.ServerId, now.AddHours(-hoursBack), timeout, ct));
        var queriesTask = SectionAsync("expensive_queries", () =>
            DarlingFinOpsOptimizationReader.GetExpensiveQueriesAsync(postgres, resolved.ServerId, textStart, limit, timeout, ct));
        await Task.WhenAll(waitsTask, queriesTask);
        var waits = await waitsTask;
        var queries = await queriesTask;
        var tempdb = await SectionAsync("tempdb_pressure", () =>
            DarlingFinOpsOptimizationReader.GetTempdbSummaryAsync(postgres, resolved.ServerId, now.AddHours(-TempdbWindowHours), timeout, ct));
        var grants = await SectionAsync("memory_grant_efficiency", () =>
            DarlingFinOpsUtilizationReader.GetMemoryGrantEfficiencyAsync(postgres, resolved.ServerId, MemoryGrantWindowHours, timeout, ct));

        /* A gated section is asked only when it came back empty, as every capability check is. */
        var idleGate = idle.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "database_size_stats", ct) : null;
        var tempdbGate = tempdb.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", ct) : null;
        var waitGate = waits.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", ct) : null;
        var queryGate = queries.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", ct) : null;
        var grantGate = grants.Count == 0 ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", ct) : null;

        var gates = new[] { idleGate, tempdbGate, waitGate, queryGate, grantGate };
        if (gates.All(g => g != null))
            return idleGate!;
        var counts = new[] { idle.Count, tempdb.Count, waits.Count, queries.Count, grants.Count };
        /* #7010: the hours_back window reads wait_stats (wait categories) and query_stats (expensive queries); the other sections read their own fixed
           spans (7 days, the tempdb and memory-grant hours) and say so in their window fields. The notice is the LATEST of the two floors. The
           not_collected answer above stays bare. */
        string[] windowedTables = ["wait_stats", "query_stats"];
        if (IsBareEmpty(counts, gates))
        {
            var noRows = await ViewWindowNoticeAsync(postgres, resolved.ServerName, hoursBack, windowedTables, "wait_stats and query_stats", true, ct);
            /* #7459: with idle coverage missing, nothing read every day of the span, so the answer is unavailable, the word the idle_databases section
               gives on the path below. A covered server with nothing to show stays empty. */
            return await DarlingServerOfflineNote.UnavailableOrEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, DateTime.UtcNow,
                DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status(idleRead.Covered ? "empty" : "unavailable",
                    "No idle-database, tempdb, wait, query or memory-grant data was found for this server in the windows read, so there is no optimization data to show.", noRows.AsHints()), noRows), ct);
        }

        var notice = await ViewWindowNoticeAsync(postgres, resolved.ServerName, hoursBack, windowedTables, "wait_stats and query_stats", false, ct);

        var monthly = await FinOpsUtilizationFigures.GetMonthlyCostUsdAsync(postgres, resolved.ServerId, timeout, ct);
        var hasCost = monthly > 0m;

        var idleOrdered = OrderIdleDatabases(idle);
        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
        {
            server = resolved.DisplayName,
            view = OptimizationView,
            hours_back = hoursBack,
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            monthly_cost_usd = hasCost ? monthly : (decimal?)null,
            cost_reason = hasCost ? null : "monthly cost not set",
            idle_databases = new
            {
                status = IdleSectionStatus(idleGate, idle.Count, idleRead.Covered),
                message = idleGate != null ? NotCollectedMessage(idleGate) : idleRead.Covered ? null : DarlingFinOpsOptimizationReader.IdleDatabasesEmptyText(false),
                coverage = idleRead.Covered,
                window_days = IdleDatabaseWindowDays,
                database_count = idleOrdered.Count,
                truncated = idleOrdered.Count > MaxIdleDatabaseRows,
                rows = idleOrdered.Take(MaxIdleDatabaseRows).Select(IdleDatabaseRow).ToList(),
            },
            tempdb_pressure = new
            {
                status = SectionStatus(tempdbGate, tempdb.Count),
                message = tempdbGate == null ? null : NotCollectedMessage(tempdbGate),
                window_hours = TempdbWindowHours,
                rows = tempdb.Select(TempdbRow).ToList(),
            },
            wait_categories = new
            {
                status = SectionStatus(waitGate, waits.Count),
                message = waitGate == null ? null : NotCollectedMessage(waitGate),
                window_hours = hoursBack,
                rows = WaitCategoryRows(waits, monthly, hoursBack),
            },
            expensive_queries = new
            {
                status = SectionStatus(queryGate, queries.Count),
                message = queryGate == null ? null : NotCollectedMessage(queryGate),
                window_hours = hoursBack,
                effective_start = McpHelpers.FormatEffectiveStart(textStart),
                cost_start = hasCost && queries.Count > 0 ? McpHelpers.FormatEffectiveStart(FinOpsCost.QueryBudgetStart(hoursBack, now, queries[0].FirstCollectionUtc)) : null,
                rows = ExpensiveQueryRows(queries, monthly, hoursBack, now),
            },
            memory_grant_efficiency = new
            {
                status = SectionStatus(grantGate, grants.Count),
                message = grantGate == null ? null : NotCollectedMessage(grantGate),
                window_hours = MemoryGrantWindowHours,
                rows = MemoryGrantRows(grants),
            },
        }, McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// Bare empty is for a server where no section has rows and none is gated. When some sections are gated and the
    /// rest are empty, the payload goes out so each section carries its own status and message.
    /// </summary>
    internal static bool IsBareEmpty(IReadOnlyCollection<int> rowCounts, IReadOnlyCollection<string?> gates) =>
        rowCounts.All(c => c == 0) && gates.All(g => g == null);

    private static string SectionStatus(string? gate, int rowCount) =>
        gate != null ? "not_collected" : rowCount == 0 ? "empty" : "ok";

    /// <summary>
    /// #7459: the idle_databases word. Without seven days of query-stats coverage the section cannot say which databases are idle, so it
    /// answers <c>unavailable</c> (its message says why) and not <c>empty</c>, which is reserved for a look that found no idle database.
    /// </summary>
    internal static string IdleSectionStatus(string? gate, int rowCount, bool covered) =>
        gate == null && rowCount == 0 && !covered ? "unavailable" : SectionStatus(gate, rowCount);
}
