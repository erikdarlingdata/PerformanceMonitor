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

    /// <summary>The engine kind the read found (#10677), which the ceilings section takes instead of reading it again. Null when the kind
    /// was not read: the read failed before it, or the section was built from facts.</summary>
    internal EngineKindRead? EngineKind { get; init; }
}

/// <summary>How many file, database size and identity column findings a limits section lists.</summary>
internal readonly record struct HeadroomLimitsListing(int Files, int Databases, int IdentityColumns);

/// <summary>
/// #10526: the SQL Server and edition limits section of <c>get_headroom_projection</c>. Facts come from <see cref="DarlingSqlLimitsReader"/>,
/// judged by <see cref="SqlLimitsJudge"/> (the pure <see cref="SqlLimitsEngine"/>, mapped through <see cref="SqlLimitsSummaries"/>), the same
/// step the Viewer's PerfCast limits table takes. The section is the same in every page, so files, databases and identity columns each list a
/// fixed number, crossed first, and fewer when the storage and limits sections together would pass <see cref="DarlingMcpHeadroomTools.SectionsBytes"/>.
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
    internal static double? CoresNeeded(CpuProjection projection) => SqlLimitsJudge.CoresNeeded(projection);

    /// <summary>
    /// Reads and builds the section. A read that throws or times out answers <see cref="StatusFailed"/> with a null section and a note,
    /// so the CPU answer beside it still returns. Only the caller's own cancellation propagates.
    /// </summary>
    internal static async Task<HeadroomLimitsSection> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays,
        CpuProjectionRequest cpuRequest, CpuProjection projection, string? databaseName, ILogger? logger, CancellationToken cancellationToken)
    {
        var kind = await ReadKindAsync(postgres, serverId, cancellationToken);
        return await ReadFactsAsync(kind, postgres, serverId, serverName, windowEnd, lookbackDays, cpuRequest, projection, databaseName, logger, cancellationToken);
    }

    /// <summary>The first step of <see cref="ReadAsync"/>: the engine kind, or the failure that stopped its read. Only the caller's own
    /// cancellation propagates.</summary>
    internal readonly record struct KindStep(EngineKindRead? Kind, Exception? Failure);

    /// <summary>#11212: the engine kind read on its own, so the sections that take the kind (ceilings, resize, plan_risk) start as soon as
    /// it is in, beside <see cref="ReadFactsAsync"/>, not after the whole limits inventory.</summary>
    internal static async Task<KindStep> ReadKindAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        try
        {
            return new KindStep(new EngineKindRead(await DarlingSqlLimitsReader.ReadEngineKindAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken)), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return new KindStep(null, ex);
        }
    }

    /// <summary>Test seam (#11212): runs at the start of the limits facts read, after the engine kind, with the token the read takes, so a
    /// test can hold it. Unset in production.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeFactsRead = new();

    /// <summary>The second step of <see cref="ReadAsync"/>: the facts for the engine kind <paramref name="kind"/> holds, built into the
    /// section. A kind read that failed answers <see cref="StatusFailed"/> as a facts read that fails does.</summary>
    internal static async Task<HeadroomLimitsSection> ReadFactsAsync(
        KindStep kind, NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays,
        CpuProjectionRequest cpuRequest, CpuProjection projection, string? databaseName, ILogger? logger, CancellationToken cancellationToken)
    {
        if (kind.Failure is { } kindFailure)
            return Failed(kindFailure, null, serverId, logger);
        var engineKind = kind.Kind;
        var beforeFactsRead = TestOnlyBeforeFactsRead.Value;
        try
        {
            if (beforeFactsRead is not null)
                await beforeFactsRead(cancellationToken);
            var facts = await DarlingSqlLimitsReader.ReadForEngineKindAsync(
                postgres, serverId, serverName, engineKind!.Value.Kind, windowEnd, lookbackDays * 24, McpCommandDeadlines.ReadSeconds, logger, cancellationToken);
            return Build(facts, cpuRequest, projection, databaseName) with { EngineKind = engineKind };
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return Failed(ex, engineKind, serverId, logger);
        }
    }

    private static HeadroomLimitsSection Failed(Exception ex, EngineKindRead? engineKind, int serverId, ILogger? logger)
    {
        logger?.LogWarning(ex, "get_headroom_projection: the limits read for server {ServerId} failed; the answer goes without its limits section.", serverId);
        var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException;
        // A read that failed after the engine kind still hands the kind on, so the ceilings section does not read it again.
        return new HeadroomLimitsSection(StatusFailed, null, timedOut
            ? string.Create(Inv, $"The SQL Server and edition limits are not stated: the store read timed out after {McpCommandDeadlines.ReadSeconds} s. The CPU section is unaffected.")
            : $"The SQL Server and edition limits are not stated: the store read failed ({ex.GetType().Name}). The CPU section is unaffected.")
        {
            EngineKind = engineKind,
        };
    }

    /// <summary>The section from the facts read, pure apart from the CPU re-projection at today's queries when growth was applied.</summary>
    internal static HeadroomLimitsSection Build(SqlLimitsStoreFacts facts, CpuProjectionRequest cpuRequest, CpuProjection projection, string? databaseName)
    {
        ArgumentNullException.ThrowIfNull(facts);
        ArgumentNullException.ThrowIfNull(projection);

        // The judging step is SqlLimitsJudge's, shared with the Viewer's PerfCast limits table (#10529).
        var judged = SqlLimitsJudge.Judge(facts, cpuRequest, projection, databaseName);
        if (judged.Result is not { } result)
        {
            return new HeadroomLimitsSection(judged.Status, null, judged.Reason);
        }

        var summaries = judged.Summaries;

        // Crossed first, then nearest the limit, within each kind: SqlLimitsJudge's order, which the Viewer's PerfCast table lists in too.
        var groups = SqlLimitsJudge.Ordered(summaries);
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
                    $"{listed.Count:N0} of {total:N0} findings {(listed.Count == 1 ? "is" : "are")} listed: at most {FilesListed} files, {DatabasesListed} databases and {IdentityColumnsListed} identity columns, crossed first, then nearest their limit{(budgetCut ? $", and fewer here, because the storage and limits sections together would pass their share of the reply, at most {DarlingMcpHeadroomTools.SectionsBytes:N0} bytes and less beside long cpu, maintenance and ceilings sections" : "")}. Not listed: {string.Join(", ", cuts)}.");
            // #13191: findings_note and the findings are printed to a reader, so the tools and arguments an MCP client can use are named here.
            string? nextCall = cuts.Count > 0
                ? "database_name narrows the findings to one database, get_database_sizes lists every file and get_identity_capacity every identity column."
                : listed.Any(s => s.Finding.Kind == SqlLimitKind.IdentityColumn)
                    ? "get_identity_capacity gives the identity columns' growth and projection."
                    : null;

            return Render(listed, findingsNote, nextCall);
        }

        object Render(List<SqlLimitSummary> listed, string? findingsNote, string? nextCall) => new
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
            next_call = nextCall,
            findings = listed.Select(s => new
            {
                kind = Snake(s.Finding.Kind.ToString()),
                subject = s.Finding.Subject,
                subject_kind = s.Summary.Subject.Kind,
                /* A worker threads finding reads as its sentence shows it, a whole count (UsedShown), and the summaries keep the unrounded
                   projection (#11073). A finding reached at today's queries already carries today's whole count there. Any other finding
                   reads today's use, and one whose use is unknown reads none. */
                used = s.Finding.UseUnknown ? null : s.Finding.UsedShown ?? s.Summary.TodayUse,
                // A file withheld as another database's gives no limit value: its limit is withheld with its size (#11008).
                limit = new { resource = s.Finding.Limit.Resource, value = s.Finding.LimitUnknown ? (double?)null : s.Finding.Limit.Value, unit = s.Finding.Limit.Unit, basis = s.Finding.Limit.Basis },
                crossed = s.Finding.Crossed,
                untested = s.Untested,
                /* Why a row reads "not checked", or why cores needed have no use (#12805). The Viewer words the same cases. */
                use_note = s.Finding.Unverified ? "not_checked"
                    : s.Finding.UseUnknown && s.Finding.Kind == SqlLimitKind.EditionCores
                        ? (s.Finding.Limit.Unit == "logical CPUs" ? "socket_size_unknown" : "not_in_limit_unit")
                        : null,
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
