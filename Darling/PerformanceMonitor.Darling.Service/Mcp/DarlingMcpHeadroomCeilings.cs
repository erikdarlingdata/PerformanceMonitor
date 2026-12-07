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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10533: the ceilings section of <c>get_headroom_projection</c>. The CPU projection's headroom hours (the hours cpu.headroom judged,
/// so the ceilings' crossing is its reached_at_utc) go to the pure <see cref="CeilingsEngine"/> with the lookback's CPU split and query and
/// procedure CPU at the crossing hours of the week, read through <see cref="DarlingHeadroomReader.ReadCeilingsAsync"/>. The store is read
/// only when a projected hour reaches the limit.
/// </summary>
internal static class DarlingMcpHeadroomCeilings
{
    /// <summary>A PostgreSQL target: no query or procedure CPU is collected, and the engine is not called.</summary>
    internal const string StateNotCollected = "not_collected";

    /// <summary>The ceilings read threw or ran past its own deadline, as limits_status names a failed limits read. The rest of the answer
    /// is complete.</summary>
    internal const string StateFailed = "failed";

    /// <summary>The ceilings read's own deadline in seconds (#10686): one bound over every statement the section runs, well under the
    /// caller's, so a blocked optional read leaves the rest of the answer its time.</summary>
    internal const int ReadSeconds = 15;

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;

    /// <summary>
    /// The section for one projection. A PostgreSQL target answers <see cref="StateNotCollected"/>, a read that throws or runs past
    /// <paramref name="commandTimeoutSeconds"/> (one deadline over all of the section's statements) answers <see cref="StateFailed"/>, and
    /// only the caller's own cancellation propagates.
    /// </summary>
    internal static async Task<object> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, int lookaheadDays,
        CpuProjection projection, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken, int? engineEdition = null) =>
        (await ReadSectionAsync(postgres, serverId, serverName, windowEnd, lookbackDays, lookaheadDays, projection, commandTimeoutSeconds, logger, cancellationToken, engineEdition)).Node;

    /// <summary>The section as <see cref="ReadAsync"/> reads it, and the engine's answer it was fitted from (null on a state the engine did
    /// not answer), so the reply can list fewer consumers when the page of one day passes its budget (#10677).</summary>
    internal sealed record CeilingsSection(object Node, CeilingsResult? Result);

    /// <summary><see cref="ReadAsync"/> with the engine's answer kept beside the node.</summary>
    internal static async Task<CeilingsSection> ReadSectionAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, int lookaheadDays,
        CpuProjection projection, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken, int? engineEdition = null)
    {
        ArgumentNullException.ThrowIfNull(projection);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(commandTimeoutSeconds));
        var token = deadline.Token;
        try
        {
            string? engineKind;
            await using (var command = postgres.CreateCommand(DarlingSqlLimitsReader.EngineKindSql))
            {
                command.CommandTimeout = commandTimeoutSeconds;
                command.Parameters.AddWithValue(serverId);
                var value = await command.ExecuteScalarAsync(token);
                engineKind = value is null or DBNull ? null : (string)value;
            }

            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                return new(Status(StateNotCollected,
                    $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server query or procedure CPU, so no ceilings are given. This is a permanent engine gap, not a collection outage."), null);
            }

            var hours = projection.HeadroomHours;
            if (hours.Count == 0)
            {
                return new(Status(CeilingsEngine.StateProjectionUnavailable, "The CPU projection has no hours, so no ceilings are given."), null);
            }

            double limit = projection.Summary.Limit.Value;
            // Edition 5 is an Azure SQL Database: its CPU percent is of the database's quota, and its other-process CPU is a placeholder.
            var request = new CeilingsRequest(hours, limit, [], [], projection.HeadroomMultiplier, lookaheadDays, projection.HourOfWeek,
                CpuCount: projection.TodayCpuCount, DatabaseQuota: engineEdition == 5);
            var weekHours = hours.Where(h => h.CpuPercent >= limit).Select(h => projection.HourOfWeek(h.HourUtc)).ToHashSet();
            if (weekHours.Count > 0)
            {
                // The lookback's UTC hours at the crossing hours of the week, keyed on the projection's clock, and only the hours the fit
                // used (#10686): with level_shift exclude an incident the fit left out does not lead the attribution.
                var end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
                var start = end.AddDays(-lookbackDays);
                var fit = projection.FitHoursUtc;
                var lookbackHours = Enumerable.Range(0, lookbackDays * 24 + 1)
                    .Select(i => CpuHeadroomEngine.HourOf(start).AddHours(i))
                    .Where(h => h < end && weekHours.Contains(projection.HourOfWeek(h)) && (fit is null || fit.Contains(h)))
                    .ToList();
                var read = await DarlingHeadroomReader.ReadCeilingsAsync(
                    postgres, serverId, start, end, lookbackHours, DarlingHeadroomReader.CeilingsConsumersPerKind, commandTimeoutSeconds, token);
                request = request with { Split = read.Split, Consumers = read.Consumers };
            }

            var result = CeilingsEngine.Compute(request);
            return new(Fitted(result, SectionBytes), result);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the ceilings read for server {ServerId} failed; the answer goes without its ceilings.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(Status(StateFailed, timedOut
                ? string.Create(Inv, $"The ceilings read timed out after {commandTimeoutSeconds} s, so no ceilings are given. The CPU answer is complete.")
                : $"The ceilings read failed ({ex.GetType().Name}), so no ceilings are given. The CPU answer is complete."), null);
        }
    }

    /// <summary>A section the engine did not answer, in <see cref="Node"/>'s shape: nothing judged, so no crossing, split or consumer. The
    /// saved projection's section (<see cref="DarlingMcpSavedCeilings"/>) answers its own states in this shape too.</summary>
    internal static object Status(string state, string sentence) => new
    {
        state,
        nothing_to_recommend = false,
        crossing_utc = (string?)null,
        crossing_hours = (int?)null,
        attribution_unknown_hours_of_week = (int?)null,
        sentence,
        split = (object?)null,
        consumers = Array.Empty<object>(),
        consumers_left_off = 0,
        consumers_note = (string?)null,
    };

    /// <summary>The most the ceilings section takes in the reply, in bytes (#10686). It is the same in every page, so with long escaped labels
    /// it lists fewer consumers, and the storage and limits sections are cut by what it leaves the page of one day short of the reply
    /// budget.</summary>
    internal const int SectionBytes = 6 * 1024;

    /// <summary><paramref name="result"/>'s node cut to <paramref name="maxBytes"/>: while it passes them it lists one fewer consumer (the
    /// last listed, the smallest ceiling), down to <paramref name="floor"/> (one under its own cap, none when the reply cuts it last, after
    /// storage and limits list nothing, #10677), and consumers_left_off and consumers_note count the ones the cut left off.</summary>
    internal static object Fitted(CeilingsResult result, int maxBytes, int floor = 1)
    {
        ArgumentNullException.ThrowIfNull(result);
        int shown = result.Consumers.Count;
        var node = Node(result, shown);
        while (shown > floor && JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length > maxBytes)
        {
            shown--;
            node = Node(result, shown);
        }

        return node;
    }

    /// <summary>The engine's answer as the reply carries it.</summary>
    internal static object Node(CeilingsResult result) => Node(result, result.Consumers.Count);

    /// <summary>The engine's answer with its first <paramref name="shown"/> consumers listed.</summary>
    private static object Node(CeilingsResult result, int shown) => new
    {
        state = result.State,
        nothing_to_recommend = result.NothingToRecommend,
        crossing_utc = Format(result.CrossingUtc),
        crossing_hours = result.CrossingHours,
        attribution_unknown_hours_of_week = result.AttributionUnknownHoursOfWeek,
        sentence = shown < result.Consumers.Count ? WithoutLeftOffClause(result) : result.Sentence,
        split = result.Split is not { } s ? null : new
        {
            cpu_scope = s.DatabaseQuota ? "database_quota" : "box",
            sqlserver_percent_of_box = s.SqlServerSharePercent,
            other_process_percent_of_box = s.OtherProcessSharePercent,
            hours = s.MatchedHours,
            box_busier = s.BoxBusier,
            sentence = s.Sentence,
        },
        consumers = result.Consumers.Take(shown).Select(c => new
        {
            kind = c.Kind,
            key = c.Key,
            label = c.Label,
            cpu_ms = c.CpuMs,
            share_of_kind_cpu_percent = c.ShareOfConsumerCpuPercent,
            crossing_utc = Format(c.CrossingUtc),
            clears = c.Clears,
            sentence = c.Sentence,
        }).ToList(),
        consumers_left_off = result.ConsumersLeftOff + result.Consumers.Count - shown,
        consumers_note = shown < result.Consumers.Count
            ? string.Create(Inv, $"The reply budget listed {shown} of the {result.Consumers.Count} consumers the section shows, so consumers_left_off counts {result.ConsumersLeftOff + result.Consumers.Count - shown} consumers left off the list.")
            : null,
    };

    /// <summary>The engine's sentence without its count of the consumers the display cap left off, for a node that lists fewer: the
    /// sentence's count would be the one before the cut, so consumers_note gives the only count (#10677). The clause is the engine's own
    /// text, and only engine text follows it, so its last match is the clause.</summary>
    private static string WithoutLeftOffClause(CeilingsResult result)
    {
        if (result.ConsumersLeftOff <= 0)
        {
            return result.Sentence;
        }

        string clause = CeilingsEngine.LeftOffClause(result.ConsumersLeftOff);
        int at = result.Sentence.LastIndexOf(clause, StringComparison.Ordinal);
        return at < 0 ? result.Sentence : result.Sentence.Remove(at, clause.Length);
    }
}
