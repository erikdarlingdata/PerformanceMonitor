/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The severity tokens of the PostgreSQL reads (autovacuum, freeze headroom, replication slots), shared by the MCP tools and the Viewer.
/// A token is a level (<c>ok</c>, <c>info</c>, <c>warning</c>, <c>critical</c>, <c>unknown</c>) and an optional reason after it.
/// </summary>
public static class PgSeverityGrades
{
    public static string Autovacuum(bool autovacuumDisabled, double? thresholdRatio, bool? deadTuplesGrowing)
    {
        /* A configuration finding, and the one case where the count is beside the point: this table will
           never be vacuumed by autovacuum no matter how bad it gets, and it holds back the whole
           database's freeze horizon while it sits there. */
        if (autovacuumDisabled)
        {
            return "critical_autovacuum_disabled_on_table";
        }

        if (thresholdRatio is null)
        {
            return "unknown_no_threshold";
        }

        return thresholdRatio switch
        {
            /* Ten times past the line is not a busy table, it is a stuck one — most often autovacuum
               being cancelled repeatedly by conflicting locks, or starved of workers. */
            >= 10 => "critical_far_past_threshold",
            >= 2 when deadTuplesGrowing == true => "warning_past_threshold_and_growing",
            >= 2 => "warning_past_threshold",
            >= 1 => "info_at_threshold",
            _ => "ok",
        };
    }

    /// <summary>The token of one table, from the worse of its dead-tuple and insert ratios. One sample cannot measure growth.</summary>
    public static string Autovacuum(DarlingPgAutovacuumReader.PgAutovacuumRow row)
    {
        double? dead = row.VacuumThreshold > 0 ? Math.Round((double)row.DeadTuples / row.VacuumThreshold, 2) : null;
        double? insert = row.InsertVacuumThreshold > 0 && row.InsertsSinceVacuum >= 0
            ? Math.Round((double)row.InsertsSinceVacuum / row.InsertVacuumThreshold, 2)
            : null;
        var worst = dead is null ? insert : insert is null ? dead : Math.Max(dead.Value, insert.Value);
        return Autovacuum(row.AutovacuumDisabled, worst, row.FirstSeenAt == row.MeasuredAt ? null : row.DeadTuples > row.FirstDeadTuples);
    }

    public static string Freeze(
        double pctTowardWraparound,
        double pctTowardEmergencyVacuum,
        double pctTowardMultixactWraparound = 0,
        double pctTowardMultixactEmergency = 0)
    {
        /* BOTH counters, graded on the same ladder and the worse label winning. MultiXact exhaustion stops writes exactly as XID exhaustion does, and is burned much
           faster by SELECT FOR UPDATE and foreign-key-heavy workloads, which is precisely the workload that
           gets there first. */
        var xid = Grade(pctTowardWraparound, pctTowardEmergencyVacuum);
        var multi = Grade(pctTowardMultixactWraparound, pctTowardMultixactEmergency);

        /* Rank by how bad the label is, not by which counter it came from. */
        var worst = FreezeRank(multi) > FreezeRank(xid) ? multi : xid;

        /* Name the counter when MultiXacts are the reason, because the remedy differs and the reader would
           otherwise go looking at transaction IDs. */
        return worst != "ok" && FreezeRank(multi) > FreezeRank(xid) ? worst + "_multixact" : worst;
    }

    /// <summary>The token of one database.</summary>
    public static string Freeze(DarlingPgWraparoundReader.PgWraparoundRow row) =>
        Freeze(row.PctTowardWraparound, row.PctTowardEmergencyVacuum, row.PctTowardMultixactWraparound, row.PctTowardMultixactEmergency);

    private static string Grade(double pctTowardWraparound, double pctTowardEmergencyVacuum) =>
        pctTowardWraparound switch
        {
            /* The product's own grade, about 100 million IDs before the limit. No supported major starts its own warnings
               earlier than that (DarlingMcpPgWraparoundTools.ServerWarningsBeginAtPct), so it never grades calmer than the engine. */
            >= 95.3 => "critical_wraparound_imminent",
            /* vacuum_failsafe_age (1.6B) — cost limits and index cleanup are abandoned to catch up. */
            >= 74.5 => "critical_failsafe_range",
            >= 50.0 => "warning",
            _ => pctTowardEmergencyVacuum >= 100.0 ? "info_anti_wraparound_vacuum_expected" : "ok",
        };

    private static int FreezeRank(string label) => label switch
    {
        "critical_wraparound_imminent" => 4,
        "critical_failsafe_range" => 3,
        "warning" => 2,
        "info_anti_wraparound_vacuum_expected" => 1,
        _ => 0,
    };

    public static string Slot(string? walStatus, bool isActive, bool? retainedWalGrowing) =>
        walStatus switch
        {
            /* The slot is already unusable — its consumer cannot resume and needs recreating. */
            "lost" => "critical_slot_lost",
            /* Required WAL goes at the next checkpoint; a consumer that catches up before then can go on. */
            "unreserved" => "critical_wal_removal_due",
            /* WAL is being retained BECAUSE of this slot. Inactive and still growing is the disk bomb. */
            "extended" when !isActive && retainedWalGrowing == true => "critical_orphan_filling_disk",
            "extended" when !isActive && retainedWalGrowing is null => "warning_retaining_wal_growth_unknown",
            "extended" => "warning_retaining_wal",
            _ when !isActive && retainedWalGrowing == true => "warning_inactive_and_growing",
            _ when !isActive && retainedWalGrowing is null => "info_inactive_growth_unknown",
            _ when !isActive => "info_inactive",
            _ => "ok",
        };

    /// <summary>The token of one slot. Growth is known only when both ends of a window that spans time were measured.</summary>
    public static string Slot(DarlingPgSlotReader.PgSlotRow row) =>
        Slot(row.WalStatus, row.IsActive,
            row.MeasuredAt != row.FirstSeenAt && row.RetainedWalBytes >= 0 && row.FirstRetainedWalBytes >= 0
                ? row.RetainedWalBytes > row.FirstRetainedWalBytes
                : null);

    /// <summary>The colour band of a token. Unknown for <c>info</c> and <c>unknown</c>, which carry no colour.</summary>
    public static HealthSeverity Band(string? token) => Level(token) switch
    {
        "ok" => HealthSeverity.Healthy,
        "warning" => HealthSeverity.Warning,
        "critical" => HealthSeverity.Critical,
        _ => HealthSeverity.Unknown,
    };

    /// <summary>The words of a token, as the web page prints them (<c>pgSeverityWord</c> in shared.js).</summary>
    public static string Words(string? token)
    {
        if (string.IsNullOrEmpty(token)) return "";
        var parts = token.Split('_');
        var word = parts[0] == "ok" ? "Healthy" : char.ToUpperInvariant(parts[0][0]) + parts[0][1..];
        return parts.Length == 1 ? word : word + ": " + string.Join(' ', parts.Skip(1).Select(p => p is "wal" or "xid" ? p.ToUpperInvariant() : p));
    }

    private static string Level(string? token) => (token ?? "").Split('_')[0];
}
