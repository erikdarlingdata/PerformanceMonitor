/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12052: <c>get_pg_sequence_capacity</c>, how close each PostgreSQL sequence and the key column it feeds are to the end of their range, the twin of
/// <c>get_identity_capacity</c>. A STORED read of the daily <c>pg_sequence_capacity</c> collector through <see cref="DarlingPgSequenceCapacityReader"/>. The
/// figures are <see cref="PgSequenceHeadroom.Evaluate"/>, computed here and never stored.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgSequenceCapacityTools
{
    /// <summary>The most sequences one call lists (the summary counts every one).</summary>
    internal const int MaxListed = 200;

    /// <summary>The window the rate is judged over: seven days of daily captures.</summary>
    internal const int DefaultHoursBack = 168;

    /// <summary>The longest window: the collector's 90-day retention.</summary>
    internal const int MaxHoursBack = 2160;

    /// <summary>The percent below which a sequence is left out of <c>sequences[]</c> by default.</summary>
    internal const double DefaultMinPercentUsed = 10;

    /// <summary>The collector table the window notice probes.</summary>
    private const string CollectorTable = "pg_sequence_capacity";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_sequence_capacity"), Description(
        "How full each PostgreSQL sequence and the key column it feeds are, and how long until one runs out. <<GUIDE>> " +
        "A sequence that reaches its maximum stops every insert that draws from it, and a serial or identity column stops earlier when its own type is narrower: an int4 key ends at 2,147,483,647 whatever the sequence allows. " +
        "The pg_sequence_capacity collector (daily, per database) stores each sequence's last value, bounds, increment, cycle flag and owning column. sequences[] lists them fullest first: percent_used, values_remaining (draws left, as text because bigint values exceed what a JSON number holds exactly), limited_by (sequence or column), band (the worse of percent used, warning from 85 and critical from 95, and days_to_exhaustion, warning under 30 days and critical under 7) and band_reason (percent or days). " +
        "rate_per_day and days_to_exhaustion come from the sequence's newest and oldest stored values in the window (hours_back, default 168) and are null with one sample, a value that did not move, or captures under 12 hours apart. min_percent_used (default 10) hides the emptier sequences from sequences[], and summary counts all of them. " +
        "Cycling sequences wrap and are not at risk: they are counted, not graded. A sequence the monitoring login cannot read (no SELECT or USAGE) is listed in not_readable[] with the grant that fixes it and is never graded healthy. A sequence nobody has drawn from reads 0 percent. " +
        "Percent is of the range from the sequence's minimum (maximum when descending) to the nearer end of its own bound and its owning column's type. Reads the pg_sequence_capacity collector, never a monitored server. Status words: empty (nothing at or above min_percent_used), unavailable (no capture in the window), precondition (the collector's latest run was refused or denied), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgSequenceCapacity(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of captures ending at as_of (default 168). The rate compares each sequence's newest value with its oldest in this window.")] int hours_back = DefaultHoursBack,
        [Description("Hide sequences below this percent used from sequences[] (default 10, 0 lists every sequence). A sequence in the warning or critical band is always listed.")] double min_percent_used = DefaultMinPercentUsed,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum sequences to list, fullest first. Default and most 200.")] int limit = MaxListed,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");
        if (double.IsNaN(min_percent_used) || min_percent_used < 0 || min_percent_used > 100)
            return McpHelpers.Refusal("min_percent_used", $"Invalid min_percent_used value '{min_percent_used}'. Must be 0-100.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var stored = await DarlingPgSequenceCapacityReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, database_name, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            /* #12052: rate_per_day and days_to_exhaustion are measured between a sequence's oldest and newest capture inside the window, so a
               store that starts after the window's start leaves them blank or short. The notice names where the store's coverage starts. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "rate_per_day and days_to_exhaustion cover only effective_start onward, so a short history leaves them blank or understated.",
                emptyAnswer: stored.Count == 0, cancellationToken: cancellationToken);

            var where = string.IsNullOrEmpty(database_name) ? "" : $" for database '{database_name}'";
            if (stored.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_sequence_capacity", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_sequence_capacity", cancellationToken);
                if (unmet is not null) return unmet;

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No sequence capture{where} in the {hours_back}-hour window ending {Format(windowEnd)}. The pg_sequence_capacity collector runs daily per database, " +
                        "so a window under a day can be empty on a healthy server, and a database the collector has not reached yet has no capture.",
                        notice.AsHints()),
                    cancellationToken, start);
            }

            var graded = stored.Select(r => new
            {
                Row = r,
                Result = PgSequenceHeadroom.Evaluate(
                    r.LastValue, r.MinValue, r.MaxValue, r.IncrementBy, r.Cycle, r.Readable, r.ColumnType,
                    r.FirstValue, r.FirstAt, r.CapturedAt),
            }).ToList();

            var ok = graded.Where(g => g.Result.Status == "ok").ToList();
            var notReadable = graded.Where(g => g.Result.Status == "not_readable").ToList();
            var cycling = graded.Count(g => g.Result.Status == "cycling");
            var ungraded = graded.Count(g => g.Result.Status == "unbounded");

            var ranked = ok
                .OrderByDescending(g => PgSequenceHeadroom.Rank(g.Result.Band))
                .ThenByDescending(g => g.Result.PercentUsed)
                .ThenBy(g => g.Row.DatabaseName, StringComparer.Ordinal)
                .ThenBy(g => g.Row.SchemaName, StringComparer.Ordinal)
                .ThenBy(g => g.Row.SequenceName, StringComparer.Ordinal)
                .ToList();
            /* #12052: a sequence in the warning or critical band is always listed. A young smallint sequence can be critical by its days to
               exhaustion at a percent under the threshold, and the summary counts it, so hiding the row would leave a count with nothing behind it. */
            var shown = ranked.Where(g => PgSequenceHeadroom.Rank(g.Result.Band) >= 1 || g.Result.PercentUsed >= min_percent_used).ToList();
            var listed = shown.Take(limit).ToList();

            var soonest = ok.Select(g => g.Result.DaysToExhaustion).Min();
            var summary = new
            {
                sequences_captured = graded.Count,
                sequences_graded = ok.Count,
                critical = ok.Count(g => g.Result.Band == PgSequenceHeadroom.BandCritical),
                warning = ok.Count(g => g.Result.Band == PgSequenceHeadroom.BandWarning),
                worst_band = ok.Select(g => g.Result.Band).OrderByDescending(PgSequenceHeadroom.Rank).FirstOrDefault() ?? PgSequenceHeadroom.BandOk,
                worst_percent_used = ok.Count == 0 ? (double?)null : Math.Round(ok.Max(g => g.Result.PercentUsed) ?? 0, 4),
                soonest_exhaustion_days = soonest is double sd ? Math.Round(sd, 1) : (double?)null,
                cycling,
                not_readable = notReadable.Count,
                not_graded = ungraded,
                hidden_below_min_percent_used = ok.Count - shown.Count,
            };

            var notReadableNodes = notReadable.Take(MaxListed).Select(g => new
            {
                database = g.Row.DatabaseName,
                schema = g.Row.SchemaName,
                sequence = g.Row.SequenceName,
                owner_table = g.Row.OwnerTable,
                owner_column = g.Row.OwnerColumn,
                fix = $"GRANT SELECT ON SEQUENCE {QuoteIdent(g.Row.SchemaName)}.{QuoteIdent(g.Row.SequenceName)} TO <the monitoring login>; (USAGE also works)",
            }).ToList();

            if (listed.Count == 0 && notReadableNodes.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
                    {
                        server = resolved.DisplayName,
                        status = "empty",
                        message = $"{CountText.Plural(graded.Count, "sequence")}{where} captured in the window and none is at or above {min_percent_used.ToString(CultureInfo.InvariantCulture)} percent used. " +
                                  (cycling == 0 ? "" : $"{CountText.Plural(cycling, "cycling sequence")} counted but not graded. "),
                        as_of = Format(windowEnd),
                        hours_back,
                        effective_start = notice.EffectiveStart,
                        window_truncated = notice.WindowTruncated,
                        truncation_note = notice.TruncationNote,
                        summary,
                    }, McpHelpers.JsonOptions), notice),
                    cancellationToken, start);
            }

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                min_percent_used,
                summary,
                sequences_returned = listed.Count,
                truncated = listed.Count < shown.Count,
                sequences = listed.Select(g => new
                {
                    database = g.Row.DatabaseName,
                    schema = g.Row.SchemaName,
                    sequence = g.Row.SequenceName,
                    owner_table = g.Row.OwnerTable is null ? null : $"{g.Row.OwnerSchema}.{g.Row.OwnerTable}",
                    owner_column = g.Row.OwnerColumn,
                    owner_kind = g.Row.OwnerKind,
                    column_type = g.Row.ColumnType,
                    sequence_type = g.Row.DataType,
                    percent_used = g.Result.PercentUsed is double p ? Math.Round(p, 4) : (double?)null,
                    band = g.Result.Band,
                    band_reason = g.Result.BandReason,
                    limited_by = g.Result.LimitedBy,
                    values_remaining = g.Result.ValuesRemaining?.ToString(CultureInfo.InvariantCulture),
                    last_value = g.Row.LastValue?.ToString(CultureInfo.InvariantCulture),
                    max_value = g.Row.MaxValue?.ToString(CultureInfo.InvariantCulture),
                    increment_by = g.Row.IncrementBy?.ToString(CultureInfo.InvariantCulture),
                    rate_per_day = g.Result.RatePerDay is double r ? Math.Round(r, 1) : (double?)null,
                    days_to_exhaustion = g.Result.DaysToExhaustion is double d ? Math.Round(d, 1) : (double?)null,
                    sampled_from = Format(g.Result.DaysToExhaustion is null ? null : g.Row.FirstAt),
                    sampled_to = Format(g.Result.DaysToExhaustion is null ? null : g.Row.CapturedAt),
                    captured_at = Format(g.Row.CapturedAt),
                }),
                not_readable = notReadableNodes,
                note = "Times are UTC. last_value, max_value, increment_by and values_remaining are text. limited_by column means the owning column's type ends before the sequence does, and both means they end at the same value, so widening only one of them leaves the other as the limit. " +
                       "days_to_exhaustion assumes the rate between the two samples holds. A sequence in not_readable[] has an unknown last value: it is not healthy until the grant is given. " +
                       "Percent is measured from the sequence's minimum (maximum when descending), not from its START value, which the collector does not store.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_sequence_capacity", ex);
        }
    }

    /// <summary>A name as a PostgreSQL identifier, quoted when it is not plain lowercase, so the grant in <c>fix</c> runs as written.</summary>
    private static string QuoteIdent(string? name)
    {
        var n = name ?? "";
        var plain = n.Length > 0 && (char.IsAsciiLetterLower(n[0]) || n[0] == '_') && n.All(c => char.IsAsciiLetterLower(c) || char.IsAsciiDigit(c) || c == '_');
        return plain ? n : "\"" + n.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }
}
