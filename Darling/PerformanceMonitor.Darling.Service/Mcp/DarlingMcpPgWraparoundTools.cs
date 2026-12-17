/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for PostgreSQL freeze headroom, paired with the <c>pg_wraparound_stats</c> collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgWraparoundTools
{
    /// <summary>
    /// Severity from the documented escalation ladder rather than from a round number. Each boundary is
    /// a real PostgreSQL behaviour change, which is what makes the label actionable instead of decorative.
    /// </summary>
    internal static string Classify(
        double pctTowardWraparound,
        double pctTowardEmergencyVacuum,
        double pctTowardMultixactWraparound = 0,
        double pctTowardMultixactEmergency = 0)
    {
        /* BOTH counters, graded on the same ladder and the worse label winning. This used to take the XID
           percentage only, so a database at 80% on MultiXacts and 3% on XIDs was labelled "ok" — while the
           tool's own description promises "a server can look fine on transaction IDs and be in trouble on
           MultiXacts". MultiXact exhaustion stops writes exactly as XID exhaustion does, and is burned much
           faster by SELECT FOR UPDATE and foreign-key-heavy workloads, which is precisely the workload that
           gets there first. */
        var xid = Grade(pctTowardWraparound, pctTowardEmergencyVacuum);
        var multi = Grade(pctTowardMultixactWraparound, pctTowardMultixactEmergency);

        /* Rank by how bad the label is, not by which counter it came from. */
        var worst = Rank(multi) > Rank(xid) ? multi : xid;

        /* Name the counter when MultiXacts are the reason, because the remedy differs and the reader would
           otherwise go looking at transaction IDs. */
        return worst != "ok" && Rank(multi) > Rank(xid) ? worst + "_multixact" : worst;
    }

    private static string Grade(double pctTowardWraparound, double pctTowardEmergencyVacuum) =>
        pctTowardWraparound switch
        {
            /* PostgreSQL starts its own "must be vacuumed within N transactions" warnings at
               wrapLimit - 100M for BOTH counters (varsup.c SetTransactionIdLimit, multixact.c
               SetMultiXactIdLimit) = ~95.3% of 2^31 — an earlier draft said 98% ("~40M left"),
               which put this rung ~57M ids AFTER the server began warning. The tool should never
               grade calmer than the engine. */
            >= 95.3 => "critical_wraparound_imminent",
            /* vacuum_failsafe_age (1.6B) — cost limits and index cleanup are abandoned to catch up. */
            >= 74.5 => "critical_failsafe_range",
            >= 50.0 => "warning",
            _ => pctTowardEmergencyVacuum >= 100.0 ? "info_anti_wraparound_vacuum_expected" : "ok",
        };

    private static int Rank(string label) => label switch
    {
        "critical_wraparound_imminent" => 4,
        "critical_failsafe_range" => 3,
        "warning" => 2,
        "info_anti_wraparound_vacuum_expected" => 1,
        _ => 0,
    };

    /// <summary>
    /// Whether freezing is keeping up, in three honest states plus one for a missing setting (#7432).
    /// <para>The age of a database climbs steadily between freezes, so on a healthy server the current age is nearly always
    /// the window peak. "At the peak" only means something once a freeze is due, and PostgreSQL does not force one until the
    /// age reaches <c>autovacuum_freeze_max_age</c> (the same line <c>pct_toward_emergency_vacuum</c> reaches 100 at, and the
    /// line the alert's relative Warning arm starts at). So that setting is the threshold, taken from the same row as the age
    /// so an <c>as_of</c> read judges the window it asked for, not today's setting.</para>
    /// <para>Below it: <c>freeze_not_due</c>, keeping-up null. At or above it: an age under the window peak means the age fell
    /// inside the window, <c>freezing_keeping_up</c> (true). An age equal to the peak means no fall was seen, <c>freeze_due_age_not_falling</c>
    /// (false). The peak is a maximum over the same rows as the age, so it is never below the age, and one sample in the window
    /// always has peak equal to age: with a freeze due that reads as not falling, which is all one sample can say. A setting
    /// of 0 (the collector stored none) cannot be judged and returns <c>setting_not_collected</c>, keeping-up null. Per row: two databases
    /// with the same age are judged by their own peaks.</para>
    /// </summary>
    internal static (string State, string Text, bool? KeepingUp) FreezeState(long age, long windowPeak, long freezeMaxAge)
    {
        if (freezeMaxAge <= 0)
        {
            return ("setting_not_collected", "No autovacuum_freeze_max_age was collected, so a freeze cannot be judged", null);
        }

        if (age < freezeMaxAge)
        {
            return ("freeze_not_due", "No freeze due yet", null);
        }

        return age < windowPeak
            ? ("freezing_keeping_up", "Freezing is keeping up: the age fell in this window", true)
            : ("freeze_due_age_not_falling", "Freeze due and the age has not fallen in this window", false);
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_wraparound_risk"), Description("Gets PostgreSQL transaction ID and MultiXact ID freeze headroom per database - how close the server is to a write outage. This is the highest-consequence PostgreSQL signal and has no SQL Server equivalent. PostgreSQL transaction IDs are 32-bit and wrap; if the oldest unfrozen ID gets too old the server stops accepting new write transactions entirely, and no failover helps because every replica shares the condition. Reports two independent counters, because MultiXact IDs exhaust separately and are burned much faster by SELECT FOR UPDATE and foreign-key-heavy workloads - a server can look fine on transaction IDs and be in trouble on MultiXacts. Also says whether freezing is keeping up, in freeze_state (freezing_is_keeping_up is its true/false/null form): freeze_not_due while the age is under autovacuum_freeze_max_age, which is healthy because the age climbs by design until then and sitting at the window peak means nothing; freezing_keeping_up when a freeze is due and the age fell inside the window; freeze_due_age_not_falling when a freeze is due and the age is still at its window peak, the only state that is a problem; setting_not_collected when no autovacuum_freeze_max_age was collected. One sample in the window with a freeze due reads as not falling. Judged per database on that window (as_of included). The MultiXact counter is not judged this way. Works on any PostgreSQL target, not only Aurora.")]
    public static async Task<string> GetPgWraparoundRisk(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze, used for the peak comparison. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            /* #7910: every capture lists every database, so one missing from the collector's newest run was dropped, and its last
               stored sample is not the present state. The read marks it (DarlingPgWraparoundReader, PgCurrentCapture); it is left
               out of the databases and the worst database, and named in omitted_databases so the drop is visible. measured_at on
               each database is the sample it comes from. */
            var allRows = await DarlingPgWraparoundReader.GetPgWraparoundAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, includeCleared: true, cancellationToken: cancellationToken);
            var rows = allRows.Where(r => r.IsCurrent).ToList();
            var omittedDatabases = allRows.Where(r => !r.IsCurrent).Select(r => r.DatabaseName).OrderBy(n => n, StringComparer.Ordinal).ToList();
            var omittedNote = omittedDatabases.Count == 0
                ? null
                : $"{CountText.Plural(omittedDatabases.Count, "database")} had a stored sample in the window but {(omittedDatabases.Count == 1 ? "is" : "are")} absent from the collector's newest run "
                  + string.Create(System.Globalization.CultureInfo.InvariantCulture, $"({allRows[0].LatestCaptureAt:yyyy-MM-dd HH:mm:ss} UTC), so {(omittedDatabases.Count == 1 ? "it was dropped since and is" : "they were dropped since and are")} not reported as ")
                  + $"current. {(omittedDatabases.Count == 1 ? "Its" : "Their")} last sample is older than that run.";

            if (rows.Count == 0)
            {
                /* This collector has no AppliesTo gate at all, so the capability answer above catches
                   every engine the store can classify (#2532). What is left is a PostgreSQL target that has
                   not collected yet, or a row whose engine_kind is NULL — naming "the server is SQL Server"
                   here would repeat a branch that can no longer reach this line. */
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_wraparound_stats", cancellationToken);
                if (notCollected != null)
                {
                    return notCollected;
                }

                /* #7010: this table gets a row per database every collection, so nothing in the window is the store not reaching it
                   (or the collector not having run), never a quiet window: the window floor rides under hints so the answer says which
                   part of the window the store holds. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_wraparound_risk", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, logger, cancellationToken);
                return await DarlingServerOfflineNote.UnavailableAsync(
                        postgres, resolved.ServerId, resolved.DisplayName,
                        /* W6 (release walk): said in plain words, offline first. An offline server collects nothing, so an
                           empty window is the likeliest reason; the store-internal engine wording is gone. */
                        "No PostgreSQL freeze-headroom data for this server and window. If the server is offline, "
                        + "nothing is being collected from it. Otherwise this collector has not run on it yet, or the "
                        + "store has not yet learned that it is a PostgreSQL server. Check list_servers.", emptyNotice.AsHints(), cancellationToken);
            }

            var databases = rows
                .Select(r =>
                {
                    var freeze = FreezeState(r.FrozenXidAge, r.WindowPeakFrozenXidAge, r.AutovacuumFreezeMaxAge);
                    return new
                    {
                        database_name = r.DatabaseName,
                        severity = Classify(
                            r.PctTowardWraparound,
                            r.PctTowardEmergencyVacuum,
                            r.PctTowardMultixactWraparound,
                            r.PctTowardMultixactEmergency),
                        measured_at = McpHelpers.FormatUtcInstant(r.MeasuredAt),
                        /* Transaction IDs. */
                        frozen_xid_age = r.FrozenXidAge,
                        xids_remaining = r.XidsRemaining,
                        pct_toward_wraparound = Math.Round(r.PctTowardWraparound, 2),
                        pct_toward_emergency_vacuum = Math.Round(r.PctTowardEmergencyVacuum, 1),
                        autovacuum_freeze_max_age = r.AutovacuumFreezeMaxAge,
                        /* MultiXacts - the independently fatal second counter. */
                        min_multixid_age = r.MinMultiXidAge,
                        multixids_remaining = r.MultiXidsRemaining,
                        pct_toward_multixact_wraparound = Math.Round(r.PctTowardMultixactWraparound, 2),
                        pct_toward_multixact_emergency = Math.Round(r.PctTowardMultixactEmergency, 1),
                        /* Is autovacuum winning? Only a question once a freeze is due (#7432): see FreezeState. Below
                           autovacuum_freeze_max_age the age climbs by design, so "at its window peak" is the normal shape of a
                           healthy database and says nothing about autovacuum. */
                        window_peak_frozen_xid_age = r.WindowPeakFrozenXidAge,
                        freeze_state = freeze.State,
                        freeze_state_text = freeze.Text,
                        freezing_is_keeping_up = freeze.KeepingUp,
                        allows_connections = r.AllowsConnections,
                    };
                })
                .OrderByDescending(d => Math.Max(d.pct_toward_wraparound, d.pct_toward_multixact_wraparound))
                .ToList();

            var worst = databases[0];

            /* #7010: window_peak_frozen_xid_age and freezing_is_keeping_up are read over the window, so the answer names where the
               store's coverage of it starts. The table gets a row per database every collection, so the table's own start is the probe. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_wraparound_risk", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, logger, cancellationToken);
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #7010: the window floor, right after hours_back. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* Fleet-triage summary first: the worst database is the server's real state, since one
                   database hitting the wall stops writes for the whole instance. */
                worst_database = worst.database_name,
                worst_severity = worst.severity,
                worst_pct_toward_wraparound = worst.pct_toward_wraparound,
                omitted_databases = omittedDatabases,
                omitted_databases_note = omittedNote,
                thresholds = new
                {
                    anti_wraparound_vacuum_forced_at_pct_of_freeze_max_age = 100,
                    failsafe_engages_around_pct = 74.5,
                    server_warnings_begin_around_pct = 95.3,
                    writes_stop_at_pct = 99.86,
                },
                databases,
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_wraparound_risk", ex);
        }
    }
}
