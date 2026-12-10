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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #6875: <c>get_identity_capacity</c>, how full each identity column is and how long until it runs out. A STORED read of the
/// <c>identity_capacity</c> collector through <see cref="DarlingIdentityCapacityReader"/>. The rate and the days left are the pure
/// <see cref="IdentityCapacityMath.EstimateExhaustion"/> over the column's newest and oldest stored values in the window, so the Viewer
/// can say the same figures.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpIdentityCapacityTools
{
    /// <summary>The most columns one call lists (the totals above count every column).</summary>
    internal const int MaxListed = 200;

    /// <summary>The window the rate is judged over by default: seven days, so a quiet weekend and a busy weekday both count.</summary>
    internal const int DefaultHoursBack = 168;

    /// <summary>The longest window: the collector's 90-day retention.</summary>
    internal const int MaxHoursBack = 2160;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_identity_capacity"), Description(
        "How full each identity column is, and how long until it runs out. <<GUIDE>> " +
        "An identity column that reaches the end of its type stops every insert into its table. The identity_capacity collector (every 6 hours, per user database) keeps the 20 fullest columns above 10 percent used per database, plus one marker per database it scanned. " +
        "columns[] lists them fullest first: percent_used, band (the worse of two grades: percent used, ok under 70, warning from 70, critical from 90, and days_to_exhaustion, warning under 30 days, critical under 7; band_reason says which one set it, percent or days, null when ok), values_remaining (inserts left, as text because bigint and decimal values exceed what a JSON number holds exactly), last_value, seed_value, increment_value, data_type. " +
        "excluded is true for a column an Identity Capacity exclusion covers (get_identity_capacity_exclusions; exclusion_id and exclusion_reason say which and why): an operator manages it by hand, so its band is shown but not counted, summary's critical, warning, worst_band, worst_percent_used and soonest_exhaustion_days leave it out, and neither the server's card nor the Identity Capacity alert counts it. " +
        "Percent is of the values from the seed to the end the increment moves to (the type's maximum for a positive increment, its minimum for a negative one), not of the whole type range. " +
        "rate_per_day is identity values issued per day and days_to_exhaustion the days until values_remaining is issued at that rate. Both come from the column's newest stored value and its oldest stored value in the window (hours_back, default 168), and are null when the window holds one sample of the column, when the value did not move, or when it moved backwards (the column was reseeded). " +
        "columns[] holds at most limit columns (default and most 200), fullest first: truncated is true when more exist, and summary counts them all. databases[] lists each database scanned in the window and when. A scanned database with no column in columns[] has nothing above 10 percent: that is clean, not missing. An online database of the server (from its newest database config capture) with no scan in the window is listed in databases[] with scanned false and last_scanned_at (its last scan before the window, null when none): it is NOT clean, it is not yet scanned (the pass budget has not reached it yet) when skip_reason is null, and skipped on purpose when skip_reason is secondary, snapshot or no_access (scan_note says why). A database that is offline, restoring, system, vendor, left out by the server's database filter or left out of the identity_capacity collector's own database scope is in neither list. " +
        "Reads the identity_capacity collector, never a monitored server. Status words: empty (databases were scanned, none has a column above 10 percent and none is waiting to be scanned), unavailable (no database was scanned in the window: the collector has not run in it, or has not reached the database yet), precondition (the collector's latest run was refused or denied on the monitored server, with its own sentence), not_collected (the engine has no such data).")]
    public static Task<string> GetIdentityCapacity(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of scans ending at as_of (default 168). The rate compares each column's newest value with its oldest in this window.")] int hours_back = DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum columns to list, fullest first. Default and most 200.")] int limit = MaxListed,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetIdentityCapacity(postgres, server_name, hours_back, as_of, DatabaseFilter.One(database_name), limit, logger, cancellationToken);

    /// <summary>
    /// <c>get_identity_capacity</c> over a SET of databases (<see cref="DatabaseFilter.All"/> = every database): the web server page's
    /// database filter (#5244) sends the chosen databases, and the MCP tool sends the one it was given.
    /// </summary>
    public static async Task<string> GetIdentityCapacity(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases, int limit,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var read = await DarlingIdentityCapacityReader.ReadAsync(
                postgres, resolved.ServerId, databases, start, windowEnd, McpCommandDeadlines.ReadSeconds, logger: logger, cancellationToken: cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            /* #7010: the window is a data window here (each column's rate runs from its oldest stored value in it), so a window that reaches past
               the store's identity_capacity data says so. The refused, denied and unmet-engine answers below say their own cause and stay bare;
               a failed probe costs the notice, never the answer. */
            Task<McpWindowNotice> NoticeAsync(bool emptyAnswer) => DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "identity_capacity", resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, "identity_capacity", emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken);

            var scope = databases.Describe();
            var where = scope is null ? "" : $" for database '{scope}'";
            var unscanned = read.Unscanned;
            var skipped = read.Skipped;
            if (!read.HasScan)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "identity_capacity", cancellationToken)
                    /* A refused or denied run says so in the monitored server's own words, as the Viewer's tab does. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "identity_capacity", cancellationToken);
                if (unmet is not null) return unmet;

                /* #10202: every database waiting on a scan was skipped because the monitoring login lacks VIEW DEFINITION there. Waiting does not
                   change that, and the grant is the monitored server's to give, so this is a precondition that names it. */
                if (unscanned.Count == 0 && skipped.Count > 0 && skipped.All(sk => sk.Reason == IdentityCapacityCollector.SkipNoViewDefinition))
                {
                    return McpHelpers.Status("precondition",
                        $"No identity capacity scan{where} in the {hours_back}-hour window ending {Format(windowEnd)}: the monitoring login has no VIEW DEFINITION in " +
                        $"{CountText.Plural(skipped.Count, "database")} ({string.Join(", ", skipped.Take(10).Select(u => u.DatabaseName))}{(skipped.Count > 10 ? ", ..." : "")}), " +
                        "and without it SQL Server hides identity columns instead of refusing the read. " + IdentityCapacityCollector.NoViewDefinitionFix +
                        " The next scan uses it.");
                }

                var noScan = await NoticeAsync(emptyAnswer: true);

                return DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status("unavailable",
                        $"No identity capacity scan{where} in the {hours_back}-hour window ending {Format(windowEnd)}" +
                        (unscanned.Count == 0 ? "" : $", and {CountText.Plural(unscanned.Count, "database")} not yet scanned ({string.Join(", ", unscanned.Take(10).Select(u => u.DatabaseName))}{(unscanned.Count > 10 ? ", ..." : "")})") +
                        (skipped.Count == 0 ? "" : $", and {CountText.Plural(skipped.Count, "database")} skipped on purpose ({string.Join("; ", skipped.Take(10).Select(u => $"{u.DatabaseName} - {u.Text}"))}{(skipped.Count > 10 ? "; ..." : "")})") +
                        ". The identity_capacity collector has not run in it, " +
                        "or has not reached the database yet (it runs every 6 hours, stops a pass after 5 minutes and starts the next one where the last stopped). " +
                        "A snapshot, a readable secondary or a database the monitoring login cannot enter is skipped on purpose and listed with its reason. " +
                        "A database that is offline, restoring, a system or vendor database, or left out by the server's database filter or the collector's database scope is never scanned." +
                        /* #10247: the window holds scans of databases the newest state snapshot records OFFLINE, which the read left out. Say so, and when
                           the snapshot was taken (it can be hours old), so "no scan" is not read as "never scanned". A dropped database adds nothing (#7547). */
                        (read.Offline.Count == 0 ? "" :
                            $" The window also holds scans of {CountText.Plural(read.Offline.Count, "database")} ({string.Join(", ", read.Offline.Take(10))}{(read.Offline.Count > 10 ? ", ..." : "")}) " +
                            $"left out because the server's newest database state snapshot records {(read.Offline.Count == 1 ? "it" : "them")} OFFLINE as of {Format(read.OfflineAsOf)}. " +
                            "The collector scans only online databases, so a scan resumes when they are back online."),
                        noScan.AsHints()), noScan);
            }

            var notice = await NoticeAsync(emptyAnswer: false);

            /* #10154: an excluded column is listed with its true band but counts toward nothing: the summary judges the others. */
            var counted = read.Columns.Where(c => !c.IsExcluded).ToList();
            var worst = counted.Count == 0 ? null : counted[0];
            double? worstPercent = worst?.PercentUsed is double wp ? Math.Round(wp, 4) : null;
            /* #8571: a column with no values left is exhausted now, so it reads 0; it has no projection, and the minimum below skipped it and
               every other column without an issue rate, which reported the one projected column's 5,415 days as the soonest. The columns the
               minimum could not see are counted and named beside it. */
            var anyExhausted = counted.Any(c => c.ValuesRemaining is { } remaining && remaining <= 0);
            var withoutProjection = counted.Count(c => c.Exhaustion is null);
            double? soonestDays = anyExhausted ? 0 : counted.Select(c => c.Exhaustion?.DaysLeft).Min() is double sd ? Math.Round(sd, 1) : null;
            var summary = new
            {
                databases_scanned = read.Databases.Count,
                databases_not_yet_scanned = unscanned.Count,
                databases_skipped = skipped.Count,
                oldest_scan = Format(read.Databases.Min(d => d.ScannedAt)),
                newest_scan = Format(read.Databases.Max(d => d.ScannedAt)),
                columns_above_10_percent = read.Columns.Count,
                critical = counted.Count(c => c.Band == IdentityCapacityMath.BandCritical),
                warning = counted.Count(c => c.Band == IdentityCapacityMath.BandWarning),
                excluded = read.Columns.Count - counted.Count,
                worst_band = counted.Select(c => c.Band).OrderByDescending(IdentityCapacityMath.Rank).FirstOrDefault() ?? IdentityCapacityMath.BandOk,
                worst_percent_used = worstPercent,
                soonest_exhaustion_days = soonestDays,
                columns_without_projection = withoutProjection,
                soonest_exhaustion_note = anyExhausted
                    ? "0 means a column has no values left. " + (withoutProjection == 0 ? "" : $"{CountText.Plural(withoutProjection, "column")} listed {(withoutProjection == 1 ? "has" : "have")} no projection (no issue rate in the window, or no values left): read values_remaining on them.")
                    : withoutProjection == 0
                        ? null
                        : $"{CountText.Plural(withoutProjection, "column")} listed {(withoutProjection == 1 ? "has" : "have")} no projection (no issue rate in the window) and {(withoutProjection == 1 ? "is" : "are")} not counted in soonest_exhaustion_days: read values_remaining on {(withoutProjection == 1 ? "it" : "them")}.",
            };
            var databaseNodes = read.Databases.Select(d => new
            {
                database = d.DatabaseName,
                scanned = true,
                scanned_at = Format(d.ScannedAt),
                last_scanned_at = (string?)null,
                skip_reason = (string?)null,
                scan_note = (string?)null,
                columns_above_10_percent = read.Columns.Count(c => string.Equals(c.DatabaseName, d.DatabaseName, StringComparison.Ordinal)),
            }).Concat(unscanned.Select(u => new
            {
                database = u.DatabaseName,
                scanned = false,
                scanned_at = (string?)null,
                last_scanned_at = Format(u.LastScannedAt),
                skip_reason = (string?)null,
                scan_note = (string?)null,
                columns_above_10_percent = 0,
            })).Concat(skipped.Select(u => new
            {
                database = u.DatabaseName,
                scanned = false,
                scanned_at = (string?)null,
                last_scanned_at = Format(u.LastScannedAt),
                skip_reason = (string?)u.Reason,
                scan_note = (string?)u.Text,
                columns_above_10_percent = 0,
            })).ToList();

            if (read.Columns.Count == 0 && unscanned.Count == 0 && skipped.Count == 0)
            {
                return DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    status = "empty",
                    message = $"{CountText.Plural(read.Databases.Count, "database")}{where} scanned in the window and none has an identity column above 10 percent used.",
                    as_of = Format(windowEnd),
                    hours_back,
                    hints = notice.AsHints(),
                    summary,
                    databases = databaseNodes,
                }, McpHelpers.JsonOptions), notice);
            }

            var listed = read.Columns.Take(limit).ToList();
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                summary,
                databases = databaseNodes,
                columns_returned = listed.Count,
                truncated = listed.Count < read.Columns.Count,
                columns = listed.Select(c => new
                {
                    database = c.DatabaseName,
                    schema = c.SchemaName,
                    table = c.TableName,
                    column = c.ColumnName,
                    data_type = c.DataType,
                    type_precision = c.TypePrecision,
                    percent_used = c.PercentUsed is double cp ? Math.Round(cp, 4) : (double?)null,
                    band = c.Band,
                    band_reason = c.BandReason,
                    excluded = c.IsExcluded,
                    exclusion_id = c.Exclusion?.Id,
                    exclusion_reason = c.Exclusion?.Reason,
                    values_remaining = c.ValuesRemaining?.ToString(CultureInfo.InvariantCulture),
                    last_value = c.LastValue?.ToString(CultureInfo.InvariantCulture),
                    seed_value = c.SeedValue?.ToString(CultureInfo.InvariantCulture),
                    increment_value = c.IncrementValue?.ToString(CultureInfo.InvariantCulture),
                    rate_per_day = c.Exhaustion?.StepsPerDay is double cr ? Math.Round(cr, 1) : (double?)null,
                    days_to_exhaustion = c.Exhaustion?.DaysLeft is double cd ? Math.Round(cd, 1) : (double?)null,
                    sampled_from = Format(c.Exhaustion is null ? null : c.FirstAt),
                    sampled_to = Format(c.Exhaustion is null ? null : c.CapturedAt),
                    scanned_at = Format(c.CapturedAt),
                }),
                note = "Times are UTC. values_remaining, last_value, seed_value and increment_value are text. rate_per_day is identity values issued per day (one step is one increment). " +
                       "days_to_exhaustion assumes the rate between the two samples holds, and is null with one sample, a value that did not move, or one that moved backwards (reseeded). " +
                       "A database in databases[] with columns_above_10_percent 0 was scanned and is clean. The band is the worse of the percent grade (70 and 90 percent) and the days grade (under 30 and under 7 days, from days_to_exhaustion, skipped when it is null). truncated is true when more columns exist than limit allowed: the summary counts them all, and database_name narrows the read. " +
                       "A column with excluded true is covered by an Identity Capacity exclusion: its band is its own grade, and the summary's bands and the server's card do not count it.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_identity_capacity", ex);
        }
    }
}
