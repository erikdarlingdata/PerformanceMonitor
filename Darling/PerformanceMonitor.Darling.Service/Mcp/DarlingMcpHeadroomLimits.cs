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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The limits section of <c>get_headroom_projection</c>: its status word, the section or null, and the note when it is null.</summary>
internal sealed record HeadroomLimitsSection(string Status, object? Limits, string? Note)
{
    /// <summary>
    /// The files, databases and identity columns <see cref="Limits"/> lists, each at most its cap. Zero on a section that is null.
    /// </summary>
    internal HeadroomLimitsListing Listed { get; init; }

    /// <summary>The section listing at most the counts given, for a reply whose sections would not fit beside the CPU days.</summary>
    internal Func<HeadroomLimitsListing, object>? Relist { get; init; }
}

/// <summary>How many file, database size and identity column findings a limits section lists.</summary>
internal readonly record struct HeadroomLimitsListing(int Files, int Databases, int IdentityColumns);

/// <summary>
/// #10526: the SQL Server and edition limits section of <c>get_headroom_projection</c>. The facts are read through
/// <see cref="DarlingSqlLimitsReader"/> at the tool's as_of over its lookback, judged by the pure <see cref="SqlLimitsEngine"/> with the
/// CPU slice's cores needed and queries check, and mapped through <see cref="SqlLimitsSummaries"/>. The section is built once and is the
/// same in every page, so its size is bounded here: files, databases and identity columns each list a fixed number, crossed first, and
/// fewer when the reply's storage and limits sections together would pass <see cref="DarlingMcpHeadroomTools.SectionsBytes"/>.
/// </summary>
internal static class DarlingMcpHeadroomLimits
{
    /// <summary>The most file size findings listed. Every one is counted in findings_total and findings_crossed.</summary>
    internal const int FilesListed = 10;

    /// <summary>The most database size findings listed.</summary>
    internal const int DatabasesListed = 5;

    /// <summary>The most identity column findings listed.</summary>
    internal const int IdentityColumnsListed = 5;

    /// <summary>The status word of a limits read that threw or timed out.</summary>
    internal const string StatusFailed = "failed";

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;

    private static string Snake(string name) => JsonNamingPolicy.SnakeCaseLower.ConvertName(name);

    /// <summary>
    /// The cores the CPU slice needs at the multiplier it applied: its projected weekly 95th percentile peak in percent of today's CPU
    /// count, times that count, over 100. Null when there is no projection or no CPU count today.
    /// </summary>
    internal static double? CoresNeeded(CpuProjection projection) =>
        projection.NoProjectionReason is null && projection.TodayCpuCount is { } count && double.IsFinite(projection.ProjectedWeeklyPeak)
            ? projection.ProjectedWeeklyPeak * count / 100d
            : null;

    /// <summary>
    /// Reads and builds the section. A read that throws or times out answers <see cref="StatusFailed"/> with a null section and a note,
    /// so the CPU answer beside it still returns. Only the caller's own cancellation propagates.
    /// </summary>
    internal static async Task<HeadroomLimitsSection> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays,
        CpuProjectionRequest cpuRequest, CpuProjection projection, string? databaseName, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            var facts = await DarlingSqlLimitsReader.ReadAsync(
                postgres, serverId, serverName, windowEnd, lookbackDays * 24, McpCommandDeadlines.ReadSeconds, logger, cancellationToken);
            return Build(facts, cpuRequest, projection, databaseName);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the limits read for server {ServerId} failed; the answer goes without its limits section.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException;
            return new HeadroomLimitsSection(StatusFailed, null, timedOut
                ? string.Create(Inv, $"The SQL Server and edition limits are not stated: the store read timed out after {McpCommandDeadlines.ReadSeconds} s. The CPU section is unaffected.")
                : $"The SQL Server and edition limits are not stated: the store read failed ({ex.GetType().Name}). The CPU section is unaffected.");
        }
    }

    /// <summary>The section from the facts read, pure apart from the CPU re-projection at today's queries when growth was applied.</summary>
    internal static HeadroomLimitsSection Build(SqlLimitsStoreFacts facts, CpuProjectionRequest cpuRequest, CpuProjection projection, string? databaseName)
    {
        ArgumentNullException.ThrowIfNull(facts);
        ArgumentNullException.ThrowIfNull(projection);

        var check = projection.Multiplier;
        var passed = check?.Passed == true;
        var applied = projection.QueriesMultiplierApplied;
        var request = facts.ToRequest(applied, passed, CoresNeeded(projection));
        if (request is null)
        {
            return new HeadroomLimitsSection(facts.Status == DarlingSqlLimitsReader.StatusOk ? DarlingSqlLimitsReader.StatusUnavailable : facts.Status, null,
                facts.Reason ?? "The store holds no edition for this server, so no SQL Server limit is stated.");
        }

        // The engine gives a finding for every file, so findings_total counts each file evaluated and findings_note is the one count of
        // the files this section leaves out.
        request = request with { ListEveryFile = true };

        // database_name narrows the file, database size and identity column findings. Worker threads, cores, sockets, memory and the
        // databases per instance are the server's and stay, and the database count stays the whole instance's. The name is matched
        // trimmed, as the storage section and the reply's database field read it, and then exactly: on an MCP call
        // McpDatabaseNameFilter has already resolved the caller's spelling to the stored one.
        var narrowed = !string.IsNullOrWhiteSpace(databaseName);
        var extra = new List<SqlLimitAssumption>();
        if (narrowed)
        {
            databaseName = databaseName!.Trim();
            var files = request.Files.Where(f => string.Equals(f.DatabaseName, databaseName, StringComparison.Ordinal)).ToList();
            var identity = request.IdentityColumns.Where(c => string.Equals(c.DatabaseName, databaseName, StringComparison.Ordinal)).ToList();
            if (files.Count == 0 && request.Files.Count > 0)
            {
                extra.Add(new("database_not_in_files",
                    $"The newest database file snapshot holds no file of {databaseName}, so no file or database size is checked for it."));
            }

            request = request with { Files = files, IdentityColumns = identity };
        }

        var result = SqlLimitsEngine.Evaluate(request);
        if (extra.Count > 0)
        {
            // The engine's files_not_collected says no snapshot was collected at all, which is not so when only the database is missing.
            result = result with { Assumptions = result.Assumptions.Where(a => a.Key != "files_not_collected").Concat(extra).ToList() };
        }

        // A limit the multiplier scales is judged at today's queries too, so one already crossed today never reads as reached with growth.
        SqlLimitsResult? today = null;
        if (applied > 1d)
        {
            var todayProjection = CpuHeadroomEngine.Project(cpuRequest with { QueriesMultiplier = 1d });
            today = SqlLimitsEngine.Evaluate(request with { QueriesMultiplier = 1d, CoresNeeded = CoresNeeded(todayProjection) });
        }

        var growthHolds = passed && check!.P95FitHolds;
        var highest = passed ? check!.HighestMultiplier : 1d;
        var summaries = SqlLimitsSummaries.Map(result, applied, highest, growthHolds, today);

        var groups = summaries
            .GroupBy(s => s.Finding.Kind)
            .Select(group => (Kind: group.Key, Ordered: group
                .Select((s, i) => (s, i))
                .OrderByDescending(x => x.s.Finding.Crossed)
                .ThenBy(x => x.s.Finding.UseUnknown)
                .ThenByDescending(x => x.s.Finding.Limit.Value > 0 ? x.s.Finding.Used / x.s.Finding.Limit.Value : 0d)
                .ThenBy(x => x.i)
                .Select(x => x.s)
                .ToList()))
            .ToList();
        int Available(SqlLimitKind kind) => groups.Where(g => g.Kind == kind).Sum(g => g.Ordered.Count);
        var full = new HeadroomLimitsListing(
            Math.Min(FilesListed, Available(SqlLimitKind.FileSize)),
            Math.Min(DatabasesListed, Available(SqlLimitKind.DatabaseSize)),
            Math.Min(IdentityColumnsListed, Available(SqlLimitKind.IdentityColumn)));
        var total = summaries.Count;
        var row = result.EditionRow;

        object Section(HeadroomLimitsListing listing)
        {
            var listed = new List<SqlLimitSummary>();
            var cuts = new List<string>();
            foreach (var (kind, ordered) in groups)
            {
                var cap = kind switch
                {
                    SqlLimitKind.FileSize => listing.Files,
                    SqlLimitKind.DatabaseSize => listing.Databases,
                    SqlLimitKind.IdentityColumn => listing.IdentityColumns,
                    _ => int.MaxValue,
                };
                listed.AddRange(ordered.Take(cap));
                var rest = ordered.Skip(cap).ToList();
                if (rest.Count > 0)
                {
                    var crossedRest = rest.Count(s => s.Finding.Crossed);
                    cuts.Add(string.Create(Inv, $"{rest.Count:N0} more {Noun(kind, rest.Count)} ({crossedRest:N0} crossed)"));
                }
            }

            // Fewer than the caps are listed only when the reply's storage and limits sections would not fit beside the CPU days.
            var budgetCut = listing != full;
            string? findingsNote = cuts.Count == 0
                ? null
                : string.Create(Inv,
                    $"{listed.Count:N0} of {total:N0} findings {(listed.Count == 1 ? "is" : "are")} listed: at most {FilesListed} files, {DatabasesListed} databases and {IdentityColumnsListed} identity columns, crossed first, then nearest their limit{(budgetCut ? $", and fewer here, because the storage and limits sections together would pass {DarlingMcpHeadroomTools.SectionsBytes:N0} bytes of the reply" : "")}. Not listed: {string.Join(", ", cuts)}. database_name narrows them to one database, get_database_sizes lists every file and get_identity_capacity every identity column.");

            return Render(listed, findingsNote);
        }

        object Render(List<SqlLimitSummary> listed, string? findingsNote) => new
        {
            edition = row is null ? null : new
            {
                product = row.ProductName,
                source_url = row.SourceUrl,
                checked_on = row.CheckedOn.ToString("yyyy-MM-dd", Inv),
            },
            findings_total = total,
            findings_crossed = summaries.Count(s => s.Finding.Crossed),
            findings_note = findingsNote,
            findings = listed.Select(s => new
            {
                kind = Snake(s.Finding.Kind.ToString()),
                subject = s.Finding.Subject,
                subject_kind = s.Summary.Subject.Kind,
                used = s.Summary.TodayUse,
                limit = new { resource = s.Finding.Limit.Resource, value = s.Finding.Limit.Value, unit = s.Finding.Limit.Unit, basis = s.Finding.Limit.Basis },
                crossed = s.Finding.Crossed,
                untested = s.Untested,
                state = Snake(s.Summary.Headroom.State.ToString()),
                reached_at_multiplier = s.Summary.Headroom.ReachedAtMultiplier,
                sentence = s.Finding.Sentence,
                source_url = s.Finding.SourceUrl,
                checked_on = s.Finding.CheckedOn?.ToString("yyyy-MM-dd", Inv),
                reached_at_utc = Format(s.Finding.ReachedAtUtc),
            }).ToList(),
            assumptions = result.Assumptions.Select(a => new { key = a.Key, sentence = a.Sentence }).ToList(),
        };

        return new HeadroomLimitsSection(DarlingSqlLimitsReader.StatusOk, Section(full), null) { Listed = full, Relist = Section };
    }

    private static string Noun(SqlLimitKind kind, int count) => (kind, count == 1) switch
    {
        (SqlLimitKind.FileSize, true) => "file",
        (SqlLimitKind.FileSize, false) => "files",
        (SqlLimitKind.DatabaseSize, true) => "database",
        (SqlLimitKind.DatabaseSize, false) => "databases",
        (_, true) => "identity column",
        _ => "identity columns",
    };
}
