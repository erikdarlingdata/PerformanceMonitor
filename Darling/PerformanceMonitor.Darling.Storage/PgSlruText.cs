/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>What the SLRU cache list says about itself (#12136, #13379). get_pg_write_stats and the Viewer's SLRU Caches panel both read the sentences here.</summary>
public static class PgSlruText
{
    public const string NotCollectedStatus = "not_collected";

    /// <summary>True when the server's major is known and has no <c>pg_stat_slru</c>.</summary>
    public static bool NotCollected(int? postgresMajor) => postgresMajor > 0 && postgresMajor < PgSlruStatsCollector.FirstMajor;

    public const string AuroraEngineNote =
        "Aurora keeps almost nothing in pg_stat_slru, so a cache under meets_block_floor here is the engine and not a quiet hour. Subtransaction (Subtrans, subtransaction) and MultiXact (MultiXactOffset, MultiXactMember, multixact_offset, multixact_member) pressure on Aurora shows in the wait reads, get_pg_wait_stats and get_pg_wait_sampling, as SubtransSLRU and MultiXact waits.";

    private const string OkNote =
        "Per SLRU cache over the window: read_pct is blocks_read over hit plus read. A cache with meets_block_floor false saw too few block accesses to judge, which is not the same as healthy. High Subtrans (named subtransaction from PostgreSQL 17) means subtransaction overflow (SAVEPOINT, EXCEPTION blocks), high MultiXactOffset or MultiXactMember (multixact_offset and multixact_member from 17) means many sessions locking the same rows.";

    /// <summary>The <c>slru_note</c> of a <c>slru_status</c>. <paramref name="observedFromKnown"/>: the reply carries <c>slru_observed_from</c>.</summary>
    public static string Note(string status, int? postgresMajor, bool observedFromKnown, bool leftOut) => status switch
    {
        NotCollectedStatus => $"not_collected: pg_stat_slru exists from PostgreSQL 13 (this server runs {postgresMajor}), so no SLRU cache counters are collected here.",
        "no_change" when !observedFromKnown => "no_change: the collector looked at pg_stat_slru in this window, every interval of it was observed and no counter moved, so every cache reads 0 and the figures are not missing. A cache with no stored row is unchanged, not unmeasured.",
        "no_change" => "no_change: the collector looked at pg_stat_slru in this window and no counter moved from slru_observed_from to its end, so every cache reads 0 for that part. A listed cache with no base has no stored row before its own first row, the latest of which is slru_observed_from, so its figures before that row are missing.",
        "no_sample_yet" => "no_sample_yet: the slru list is empty, or no successful collector run lies near the window's end and no cache has two samples to difference, so a listed sample is not known to be current. The collector runs every 5 minutes.",
        _ => OkNote + (leftOut ? " An interval with no logged run is left out of the figures, so a movement in it is not shown." : ""),
    };

    /// <summary>The panel's one line for a status with no rows to show, or null for <c>ok</c>. The web page holds the same words (pg-io.js).</summary>
    public static string? EmptyLine(string status) => status switch
    {
        NotCollectedStatus => "SLRU cache counters need PostgreSQL 13 or later, so this server has none.",
        "no_change" => "No SLRU cache counter moved while this window was collected.",
        "no_sample_yet" => "No SLRU cache figures in this window, because there are not two collections to compare.",
        _ => null,
    };

    /// <summary>The panel's one line above its rows, or null when nothing qualifies them.</summary>
    public static string? RowsLine(bool isAurora, bool partial) =>
        partial ? "A counter reset or a missed collection is left out, so these figures can be low."
        : isAurora ? "Aurora keeps almost nothing in these counters, so a quiet cache here says little."
        : null;

    /// <summary>A note as a panel shows it: no leading status word, and the time in place of the reply's field name.</summary>
    public static string PanelDetail(string note, string status, string? observedFrom)
    {
        ArgumentNullException.ThrowIfNull(note);
        var lead = status + ": ";
        var text = note.StartsWith(lead, StringComparison.Ordinal) ? note[lead.Length..] : note;
        return observedFrom is null ? text : text.Replace("slru_observed_from", observedFrom, StringComparison.Ordinal);
    }
}
