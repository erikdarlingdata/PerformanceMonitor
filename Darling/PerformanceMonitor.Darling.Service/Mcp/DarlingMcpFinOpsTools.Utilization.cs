/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpFinOpsTools
{
    internal const string UtilizationView = "utilization";

    internal const string UtilizationViewLine =
        "utilization: fixed 24h verdict, health score, cost, 7-day trend.";

    internal const string UtilizationViewGuide =
        "utilization reads a fixed 24-hour window and a fixed 7-day trend; hours_back other than 24 and limit other than 10 are refused. verdict is RIGHT_SIZED, OVER_PROVISIONED, UNDER_PROVISIONED, NOT_ENOUGH_DATA (fewer than 12 CPU samples in the window), NOT_APPLICABLE, NOT_JUDGED_SECONDARY (a secondary replica) or NOT_JUDGED_ROLE_CHANGED (a secondary replica for only a part of the window), and null when the window holds no CPU sample. The 24 hours and each provisioning_trend day take their replica roles from the availability group snapshots, else from the server properties rows of that span, else from the newest row before it. Stolen memory at or above 60% is UNDER_PROVISIONED (memory pressure), never OVER_PROVISIONED, but only when total server memory is at least 90% of target (or target is unknown), and stolen_memory_note says why a high stolen_memory_pct is flagged. health_score is 0-100: CPU 40%, memory 30%, storage 30% (health_score is null when the window holds no CPU sample or no memory sample, with health_score_note saying which; cpu.avg_cpu_pct, p95_cpu_pct and max_cpu_pct are null without a CPU sample, never 0; memory.in_window false means the newest memory reading, taken at memory.collected_utc, is older than the 24 hours and decides neither the verdict nor the score); health_band is good at 80 and above, fair at 60 and above, else poor. stolen_memory_pct is (total server memory - buffer pool) / total server memory; buffer_pool_pct is buffer pool / physical memory. free_space_pct is the latest database-size snapshot's free share, 100 when none exists. monthly_cost_usd comes from the server's registered monthly cost and annual_cost_usd is 12 times it; both are null when no cost is set or it is 0 or less. In every view, percentages are rounded to 0.1, ratios (memory_ratio) to 3 places and megabyte figures to 2 places (a nonzero value under 0.01 MB keeps two significant digits), unless a view's own guide gives another precision; no figure carries trailing zeros, so a zero is 0. provisioning_trend holds at most trend_days rows, one per UTC calendar day that has a CPU sample: the six whole days before today, then today so far. part_day is true on today's row only: its UTC day has not ended, so its figures and verdict cover only the hours collected so far. A server with no memory sample answers status unavailable (or not_collected when its engine cannot supply one) instead of this payload. On engine edition 5 memory_basis is memory_limit and cpu_count is the vCore count (null when the service objective names none). Text numbers use the invariant culture. Times are UTC.";

    /// <summary>The calendar days the utilization trend lists, today included; the payload's <c>trend_days</c> and the most rows
    /// <c>provisioning_trend</c> holds (<see cref="ProvisioningTrendWindow"/>).</summary>
    internal const int UtilizationTrendDays = ProvisioningTrendWindow.Days;

    /// <summary>
    /// The utilization view: a fixed 24-hour verdict window and a fixed <see cref="UtilizationTrendDays"/>-day trend. The wider trend span is
    /// noted on the <see cref="ReadScope"/> for its slow-read row (#5814).
    /// </summary>
    internal static async Task<string> ReadUtilizationAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, int limit, CancellationToken ct)
    {
        if (hoursBack != 24)
            return McpHelpers.Refusal("hours_back",
                $"Invalid hours_back value '{hoursBack}': view utilization reads a fixed 24-hour window and a 7-day trend; hours_back does not apply. Omit it or pass 24.");
        if (limit != DefaultLimit)
            return McpHelpers.Refusal("limit",
                $"Invalid limit value '{limit}': view utilization reads a fixed 24-hour window and a 7-day trend; limit does not apply. Omit it or pass {DefaultLimit}.");

        var now = DateTime.UtcNow;
        ReadScope.NoteWindow(now.AddDays(-UtilizationTrendDays), now);

        var dto = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(
            postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, ct);
        if (dto == null)
        {
            return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_stats", ct)
                ?? McpHelpers.Status("unavailable",
                    "No memory statistics were collected for this server in the last 24 hours, so there is no utilization summary. Check get_collection_health for the memory_stats collector.");
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(
            postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, ct);
        var totals = await FinOpsUtilizationFigures.GetLatestStorageTotalsAsync(
            postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, ct);
        var monthly = await FinOpsUtilizationFigures.GetMonthlyCostUsdAsync(
            postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, ct);

        var hasCpu = FinOpsUtilizationFigures.HasCpuSample(dto);
        var freePct = totals is { } t ? FinOpsUtilizationFigures.FreeSpacePct(t.AllocatedMb, t.FreeMb) : 100m;
        var score = FinOpsUtilizationFigures.HealthScoreOrNull(dto, freePct);
        var vcoreEdition = ServerHardwareScope.HardwareIsTheHosts(dto.EngineEdition);
        var noVcores = vcoreEdition && dto.CpuCount <= 0;
        var hasCost = monthly > 0m;
        /* #7906: the read leaves all four grant figures null when the window holds no memory grant sample. */
        var hasGrants = dto.MaxGrantWaiters is not null || dto.GrantTimeouts is not null || dto.ForcedGrants is not null || dto.GrantUtilizationPct is not null;

        return JsonSerializer.Serialize(new
        {
            server = resolved.DisplayName,
            view = UtilizationView,
            window_hours = 24,
            trend_days = UtilizationTrendDays,
            engine_edition = dto.EngineEdition > 0 ? dto.EngineEdition : (int?)null,
            verdict = hasCpu ? dto.ProvisioningStatus : null,
            verdict_reason = hasCpu
                ? FinOpsUtilizationFigures.Explanation(dto, CultureInfo.InvariantCulture)
                : (FinOpsUtilizationFigures.Explanation(dto, CultureInfo.InvariantCulture) + " No CPU sample in the last 24 hours, so there is no verdict.").TrimStart(),
            health_score = score,
            health_band = score is int scoreValue ? FinOpsUtilizationFigures.HealthBand(scoreValue) : null,
            health_score_note = !hasCpu ? FinOpsHealthCalculator.NoScoreNote : dto.MemoryIsStale ? ProvisioningVerdict.NoMemorySampleNote + "." : null,
            free_space_pct = FinOpsWireFigures.Pct(freePct),
            free_space_pct_reason = totals is null ? "no database size snapshot" : null,
            cpu = new
            {
                /* With no CPU sample in the window the three figures are null, never the 0 the read returns for nothing. */
                avg_cpu_pct = hasCpu ? FinOpsWireFigures.Pct(dto.AvgCpuPct) : (decimal?)null,
                p95_cpu_pct = hasCpu ? FinOpsWireFigures.Pct(dto.P95CpuPct) : (decimal?)null,
                max_cpu_pct = hasCpu ? dto.MaxCpuPct : (int?)null,
                cpu_samples = dto.CpuSamples,
                cpu_count = noVcores ? (int?)null : dto.CpuCount,
                cpu_count_reason = noVcores ? "service objective names no vCores" : null,
                cpu_count_unit = vcoreEdition ? "vcores" : "cpus",
                max_workers = dto.MaxWorkersCount,
                current_workers = dto.CurrentWorkersCount,
            },
            memory = new
            {
                collected_utc = dto.MemoryCollectedUtc is DateTime collected ? McpHelpers.FormatEffectiveStart(collected) : null,
                in_window = !dto.MemoryIsStale,
                memory_basis = vcoreEdition ? "memory_limit" : "physical",
                physical_memory_mb = dto.PhysicalMemoryMb,
                target_memory_mb = dto.TargetMemoryMb,
                total_memory_mb = dto.TotalMemoryMb,
                buffer_pool_mb = dto.BufferPoolMb,
                memory_ratio = FinOpsWireFigures.Ratio(dto.MemoryRatio),
                buffer_pool_pct = FinOpsWireFigures.Pct(FinOpsUtilizationFigures.BufferPoolPct(dto.BufferPoolMb, dto.PhysicalMemoryMb)),
                stolen_memory_pct = FinOpsWireFigures.Pct(FinOpsUtilizationFigures.StolenMemoryPct(dto.TotalMemoryMb, dto.BufferPoolMb)),
                /* The Viewer's tooltip text for an amber or red figure (#6139); null while the figure is not memory pressure. */
                stolen_memory_note = dto.MemoryIsStale ? null : StolenMemoryNoteOrNull(FinOpsUtilizationFigures.StolenMemoryOf(dto), dto.EngineEdition),
                /* #7906: null, with grant_reason saying why, when no memory grant sample was collected in the window (the collector off,
                   gated by the engine edition or not yet run); never the 0 waiters and 0% utilization an idle server reads. */
                max_grant_waiters = dto.MaxGrantWaiters,
                grant_timeouts = dto.GrantTimeouts,
                forced_grants = dto.ForcedGrants,
                grant_utilization_pct = FinOpsWireFigures.Pct(dto.GrantUtilizationPct),
                grant_reason = hasGrants ? null : "no memory grant sample in the last 24 hours",
            },
            monthly_cost_usd = hasCost ? monthly : (decimal?)null,
            annual_cost_usd = hasCost ? FinOpsCost.Annual(monthly) : (decimal?)null,
            cost_reason = hasCost ? null : "monthly cost not set",
            provisioning_trend = trend.Select(d => new
            {
                day = d.Day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
                avg_cpu_pct = FinOpsWireFigures.Pct(d.AvgCpuPct),
                p95_cpu_pct = FinOpsWireFigures.Pct(d.P95CpuPct),
                max_cpu_pct = d.MaxCpuPct,
                memory_ratio = FinOpsWireFigures.Ratio(d.MemoryRatio),
                verdict = d.Status,
                /* True on today's row: the UTC day has not ended, so it is judged on the hours collected so far. The key says
                   which day the row is, since a bare "partial" reads to an MCP client as a payload that was cut. */
                part_day = d.IsPartial,
            }).ToList(),
        }, McpHelpers.JsonOptions);
    }

    /// <summary>The Stolen Mem % note (<see cref="ProvisioningVerdict.StolenMemoryNote"/>), or null while the figure is not memory pressure, so the field is absent rather than empty.</summary>
    internal static string? StolenMemoryNoteOrNull(StolenMemory stolen, int? engineEdition)
    {
        var note = ProvisioningVerdict.StolenMemoryNote(stolen, engineEdition, System.Globalization.CultureInfo.InvariantCulture);
        return note.Length == 0 ? null : note;
    }
}
