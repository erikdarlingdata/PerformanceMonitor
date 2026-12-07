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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10528: the tenants section of <c>get_headroom_projection</c>, "add N databases like the ones I have". The store read is
/// <see cref="DarlingPerfCastTenantReader"/> under its own deadline, and the pure <see cref="TenantGrowthEngine"/> picks the tenant (the
/// median database by CPU, or the template), the busiest tenth's for the band's upper edge, the share of server CPU tied to databases and
/// the per-server check. The tool applies its CPU multipliers through <see cref="CpuHeadroomEngine"/> and its storage additions through
/// <see cref="StorageHeadroomProjection"/>. A read that does not finish leaves every other section at today's queries.
/// </summary>
internal static class DarlingMcpHeadroomTenants
{
    /// <summary>The tenant read's own deadline in seconds.</summary>
    internal const int ReadSeconds = 15;

    /// <summary>The most database names each storage list in the section names. Every count is kept.</summary>
    internal const int NamesShown = 10;

    internal const string StateOk = "ok";
    internal const string StateNotCollected = "not_collected";
    internal const string StateEmpty = "empty";
    internal const string StateFailed = "failed";
    internal const string StateInvalid = "invalid";

    /// <summary>The one sentence on IO in the section.</summary>
    internal const string IoSentence =
        "IO is not projected per tenant: the file IO collected per database file is not tied to a growth line yet, so the added databases move only CPU and storage.";

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static readonly HashSet<string> SystemDatabases = new(StringComparer.OrdinalIgnoreCase) { "master", "model", "msdb", "tempdb" };

    /// <summary>The tenant read and engine for one server. <see cref="Status"/> is ok with <see cref="Result"/>, else not_collected (a
    /// PostgreSQL target), empty (the read found no tenant database) or failed (the read threw or passed its deadline) with
    /// <see cref="Note"/> saying why the tenants were not applied, or invalid with <see cref="Refusal"/> set, the answer instead (a
    /// template that matches no tenant database, on a server that has one).</summary>
    internal sealed record TenantAnswer(string Status, TenantGrowthResult? Result, PerfCastTenantRead? Read, string? Note, string? Refusal);

    /// <summary>
    /// Reads the server's databases' hourly CPU and sizes over the lookback ending at <paramref name="windowEnd"/> and runs the engine with
    /// the server's hourly CPU and CPU counts from <paramref name="cpuRead"/>. A PostgreSQL target is not_collected and nothing is read. A
    /// read past <paramref name="deadline"/>, or one that fails, is unavailable with a note. A caller's cancel propagates.
    /// </summary>
    internal static async Task<TenantAnswer> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, HeadroomCpuRead cpuRead, DateTime windowEnd, int lookbackDays,
        int tenantsToAdd, string? template, TimeSpan deadline, ILogger? logger, CancellationToken cancellationToken)
    {
        int seconds = Math.Max(1, (int)Math.Ceiling(deadline.TotalSeconds));
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        linked.CancelAfter(deadline);
        try
        {
            string? engineKind;
            await using (var command = postgres.CreateCommand(DarlingSqlLimitsReader.EngineKindSql))
            {
                command.CommandTimeout = seconds;
                command.Parameters.AddWithValue(serverId);
                var value = await command.ExecuteScalarAsync(linked.Token);
                engineKind = value is null or DBNull ? null : (string)value;
            }

            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                return new(StateNotCollected, null, null,
                    $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server database CPU or file sizes, so the tenants were not applied and every section answers at today's queries. This is a permanent engine gap, not a collection outage.",
                    null);
            }

            var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
            var lookback = TimeSpan.FromDays(lookbackDays);
            var read = await DarlingPerfCastTenantReader.ReadAsync(postgres, serverId, lookback, asOf, deadline, linked.Token);
            var templateName = string.IsNullOrWhiteSpace(template) ? null : template.Trim();

            // #10893: the window the database CPU read takes, (as_of minus the lookback, as_of], so a partial edge hour's CPU is put in
            // percent of its part inside the window.
            var result = TenantGrowthEngine.Project(new TenantGrowthRequest(
                Inputs(read), cpuRead.CpuHours, cpuRead.CpuCounts, asOf, tenantsToAdd, templateName, read.SizeInventory,
                WindowStartUtc: asOf - lookback, WindowEndUtc: asOf));
            if (result.RefusalReason is { } reason)
            {
                // Only a template that matches no tenant database is the request's fault. A server with no tenant database is empty, template or not.
                return result.TemplateMismatch && templateName is not null
                    ? new(StateInvalid, null, read, null, McpHelpers.Refusal("tenant_template", $"Invalid tenant_template value '{templateName}'. {reason}"))
                    : new(StateEmpty, null, read, $"The tenants were not applied, so every section answers at today's queries: {reason}", null);
            }

            return new(StateOk, result, read, null, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the tenant read for server {ServerId} failed; the answer goes at today's queries.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(StateFailed, null, null, timedOut
                ? string.Create(Inv, $"The tenants were not applied, because their read did not finish within {seconds} s, so every section answers at today's queries.")
                : $"The tenants were not applied, because their read failed ({ex.GetType().Name}), so every section answers at today's queries.",
                null);
        }
    }

    /// <summary>The read's databases as the engine takes them: each database's hourly CPU on the read's hour axis, its size now and growth
    /// per day in bytes. master, model, msdb and tempdb, and statement CPU with no database name (read as ''), count toward the CPU tied to
    /// databases and are never a tenant.</summary>
    internal static List<TenantDatabaseInput> Inputs(PerfCastTenantRead read)
    {
        var sizes = new Dictionary<string, PerfCastTenantDatabaseSize>(StringComparer.Ordinal);
        foreach (var s in read.DatabaseSizes)
            sizes.TryAdd(s.DatabaseName, s);
        var cpu = new Dictionary<string, PerfCastTenantDatabaseCpu>(StringComparer.Ordinal);
        foreach (var c in read.DatabaseCpu)
            cpu.TryAdd(c.DatabaseName, c);

        return cpu.Keys.Union(sizes.Keys, StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .Select(name =>
            {
                IReadOnlyList<TenantDatabaseCpuHour> hours = cpu.TryGetValue(name, out var c)
                    ? read.HoursUtc.Select((h, i) => new TenantDatabaseCpuHour(h, i < c.QueryStatsCpuMs.Count ? c.QueryStatsCpuMs[i] : null)).ToList()
                    : [];
                sizes.TryGetValue(name, out var s);
                return new TenantDatabaseInput(
                    name,
                    name.Length == 0 || SystemDatabases.Contains(name),
                    hours,
                    Bytes(s?.SizeBytes ?? s?.DataUsedBytes),
                    s?.DataGrowthBytesPerDay is { } g && double.IsFinite(g) ? g : null,
                    s is null || s.LogFiles > 0);
            })
            .ToList();
    }

    private static long? Bytes(double? value) =>
        value is { } v && double.IsFinite(v) ? (long)Math.Clamp(Math.Round(v), 0, long.MaxValue) : null;

    private const double BytesPerMb = 1048576.0;

    /// <summary>The storage addition the tenants make for the answer (the median tenant, or the template), or null when no database has
    /// a size or growth.</summary>
    internal static StorageVolumeAddition? Addition(TenantStorageGrowth? storage) =>
        storage is null || (storage.AddedSizeBytes is null && storage.AddedGrowthBytesPerDay is null)
            ? null
            : new StorageVolumeAddition((decimal)((storage.AddedSizeBytes ?? 0) / BytesPerMb), (storage.AddedGrowthBytesPerDay ?? 0) / BytesPerMb, storage.SizeIncludesLog);

    /// <summary>The storage addition for the band's upper edge (the busiest tenth, or the template).</summary>
    internal static StorageVolumeAddition? UpperAddition(TenantStorageGrowth? storage) =>
        storage is null || (storage.UpperAddedSizeBytes is null && storage.UpperAddedGrowthBytesPerDay is null)
            ? null
            : new StorageVolumeAddition((decimal)((storage.UpperAddedSizeBytes ?? 0) / BytesPerMb), (storage.UpperAddedGrowthBytesPerDay ?? 0) / BytesPerMb, storage.UpperSizeIncludesLog);

    /// <summary>The tenants applied to CPU: the projection at the tenant multiplier and at the upper multiplier, or null with the reason
    /// CPU is not offered (the tenant check, or the CPU engine's own check on the CPU tied to databases).</summary>
    internal sealed record TenantCpuApplied(CpuProjectionRequest Request, CpuProjection Projection, CpuProjection Upper, bool Clamped, bool UpperClamped);

    /// <summary>Projects the CPU with the tenants, or gives the reason CPU is not offered. Offered only when the tenant check passes
    /// (<see cref="TenantGrowthResult.Cpu"/> set) and the CPU engine's own multiplier check on the CPU tied to databases passes too.</summary>
    internal static (TenantCpuApplied? Applied, string? NotOffered) ApplyCpu(TenantGrowthResult result, CpuProjectionRequest today)
    {
        if (result.Cpu is not { } cpu)
            return (null, $"The tenants are not offered for CPU, because the tenant check did not pass: {result.CpuNotOfferedReason}");

        var request = today with { LoadHours = cpu.LoadHours, QueriesMultiplier = cpu.Multiplier, LoadLabel = CpuLoadLabel.DatabaseCpu };
        var projection = CpuHeadroomEngine.Project(request);
        if (projection.Multiplier is not { Passed: true })
            return (null, $"The tenants are not offered for CPU, because the CPU engine's own check on the CPU tied to databases did not pass: {projection.Multiplier?.Sentence ?? "it has no load hours."}");

        var upper = CpuHeadroomEngine.Project(request with { QueriesMultiplier = cpu.UpperMultiplier });
        return (new TenantCpuApplied(request, projection, upper,
            projection.QueriesMultiplierApplied < cpu.Multiplier - 1e-9,
            upper.QueriesMultiplierApplied < cpu.UpperMultiplier - 1e-9), null);
    }

    /// <summary>The CPU assumptions the tenants add: applied (the share, the check and the growth, and the clamp when the multiplier
    /// stopped at the highest load shown), or not applied with why.</summary>
    internal static List<PerfCastAssumption> CpuAssumptions(TenantAnswer? answer, TenantCpuApplied? applied, string? notOffered)
    {
        var list = new List<PerfCastAssumption>();
        if (answer is null)
            return list;
        if (answer.Result is null)
        {
            list.Add(new("tenants_not_applied", answer.Note ?? "The tenants were not applied, so CPU is at today's queries."));
            return list;
        }

        if (applied is null)
        {
            list.Add(new("tenants_not_applied", Addition(answer.Result.Storage) is null
                ? $"{notOffered} CPU is projected at today's queries. Storage does not use the tenants either: no tenant database has a size or growth measured."
                : $"{notOffered} CPU is projected at today's queries. Storage still uses the tenants."));
            return list;
        }

        var cpu = answer.Result.Cpu!;
        list.Add(new("tenants", cpu.Sentence));
        if (answer.Result.Share is { } share)
            list.Add(new("tenants_attributed_share", share.Sentence));
        if (applied.Clamped)
        {
            list.Add(new("tenants_clamped", string.Create(Inv,
                $"The tenants ask {cpu.Multiplier:0.00}x the CPU tied to databases, past the highest load the server has shown, so they were projected only to that edge, at {applied.Projection.QueriesMultiplierApplied:0.00}x.")));
        }
        return list;
    }

    /// <summary>The tenants section, bounded: every list names at most <see cref="NamesShown"/> databases and counts the rest.</summary>
    internal static object? Node(
        TenantAnswer? answer, int tenantsToAdd, string? template, TenantCpuApplied? applied, string? notOffered,
        StorageHeadroomResult? storageAtTenants, StorageHeadroomResult? storageAtUpper)
    {
        if (answer?.Result is not { } r)
            return null;

        object? Profile(TenantProfile? p) => p is null ? null : new
        {
            database = p.DatabaseName,
            mean_cpu_percent = Math.Round(p.MeanCpuPercent, 4),
            counted_hours = p.CountedHours,
        };

        object Names(IReadOnlyList<string> names) => new
        {
            count = names.Count,
            first = names.Take(NamesShown).ToList(),
        };

        object? Nearest(StorageHeadroomResult? result)
        {
            var f = result?.Files
                .Where(x => x.Status is StorageProjectionStatus.AtLimit or StorageProjectionStatus.FullBy)
                .OrderBy(x => x.Status == StorageProjectionStatus.AtLimit ? DateTime.MinValue : x.FullByUtc ?? DateTime.MaxValue)
                .ThenBy(x => x.DatabaseName, StringComparer.Ordinal)
                .ThenBy(x => x.FileId)
                .FirstOrDefault();
            return f is null ? null : new
            {
                database = f.DatabaseName,
                file_name = f.FileName,
                state = Snake(f.Headroom.State.ToString()),
                reached_at_utc = Format(f.Headroom.ReachedAtUtc),
            };
        }

        var collector = answer.Read?.Collector;
        var upperHeadroom = applied?.Upper.Summary.Headroom;
        return new
        {
            tenants_to_add = tenantsToAdd,
            template = template,
            tenant = Profile(r.Tenant),
            upper_tenant = Profile(r.UpperTenant),
            attributed_share = r.Share is not { } s ? null : new
            {
                share_percent = s.SharePercent,
                counted_hours = s.CountedHours,
                server_cpu_not_counted_hours = s.ServerCpuNotCountedHours,
                database_cpu_not_collected_hours = s.DatabaseCpuNotCollectedHours,
                sentence = s.Sentence,
            },
            collector = collector is null ? null : new
            {
                cpu_source = answer.Read!.CpuSource,
                runs_cut = collector.RunsCut,
                rows_cut = collector.RowsCut,
                runs_at_candidate_cap = collector.RunsAtCandidateCap,
                runs_without_drain_count = collector.RunsWithoutDrainCount,
                baseline_rows = collector.BaselineRows,
                gap_hours = collector.GapHoursUtc.Count,
                excluded_databases = Names(collector.ExcludedDatabases ?? []),
                legacy_hourly_hours = collector.LegacyHourlyHoursUtc.Count,
                sentence = CollectorSentence(collector),
            },
            check = r.Check is not { } c ? null : new
            {
                passed = c.Passed,
                hours = c.Hours,
                slope = Math.Round(c.Slope, 4),
                in_sample_fit_error_points = Math.Round(c.InSampleError, 2),
                busy_hour_fit_error_points = Math.Round(c.BusyHourError, 2),
                sentence = c.Sentence,
            },
            cpu = applied is null
                ? (object)new { offered = false, reason = notOffered }
                : new
                {
                    offered = true,
                    multiplier = Math.Round(r.Cpu!.Multiplier, 4),
                    upper_multiplier = Math.Round(r.Cpu.UpperMultiplier, 4),
                    multiplier_applied = applied.Projection.QueriesMultiplierApplied,
                    upper_multiplier_applied = applied.Upper.QueriesMultiplierApplied,
                    clamped = applied.Clamped,
                    upper_clamped = applied.UpperClamped,
                    upper_state = upperHeadroom is null ? null : Snake(upperHeadroom.State.ToString()),
                    upper_reached_at_utc = Format(upperHeadroom?.ReachedAtUtc),
                    upper_projected_weekly_peak_percent = applied.Upper.ProjectedWeeklyPeak,
                    sentence = r.Cpu.Sentence,
                },
            storage = r.Storage is not { } st ? null : new
            {
                added_size_mb = Mb(st.AddedSizeBytes),
                upper_added_size_mb = Mb(st.UpperAddedSizeBytes),
                added_growth_mb_per_day = Mb(st.AddedGrowthBytesPerDay),
                upper_added_growth_mb_per_day = Mb(st.UpperAddedGrowthBytesPerDay),
                // True only when the tenants moved a file: its first limit with them is not its first limit without them.
                applied = storageAtTenants is { FilesMovedByAddition: > 0 },
                nearest_at_tenants = Nearest(storageAtTenants),
                nearest_at_upper = Nearest(storageAtUpper),
                databases_without_size = Names(st.DatabasesWithoutSize),
                databases_without_growth = Names(st.DatabasesWithoutGrowth),
                sentence = st.Sentence,
            },
            io = IoSentence,
        };
    }

    /// <summary>What the attributed share cannot see, or null when the collector excludes no database and no hour came from the legacy
    /// hourly. Names are cut as the section's lists are: <see cref="NamesShown"/>, then how many more.</summary>
    internal static string? CollectorSentence(PerfCastTenantCollectorFacts collector)
    {
        var parts = new List<string>();
        if (collector.ExcludedDatabases is { Count: > 0 } excluded)
        {
            string names = excluded.Count <= NamesShown
                ? string.Join(", ", excluded)
                : string.Create(Inv, $"{string.Join(", ", excluded.Take(NamesShown))} and {excluded.Count - NamesShown} more");
            parts.Add(string.Create(Inv, $"The share leaves out the server's excluded databases, which the collector never reads ({names})."));
        }

        int legacy = collector.LegacyHourlyHoursUtc.Count;
        if (legacy > 0)
        {
            parts.Add(string.Create(Inv, $"{legacy} hour{(legacy == 1 ? "" : "s")} came from the legacy hourly, whose sums may include baseline rows, so the CPU tied to databases in {(legacy == 1 ? "it" : "them")} may run high."));
        }

        return parts.Count == 0 ? null : string.Join(" ", parts);
    }

    private static double? Mb(double? bytes) => bytes is { } b && double.IsFinite(b) ? Math.Round(b / BytesPerMb, 1) : null;

    private static double? Mb(long? bytes) => bytes is { } b ? Math.Round(b / BytesPerMb, 1) : null;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;
}
