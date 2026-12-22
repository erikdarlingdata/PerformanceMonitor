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
/// The MCP surface for replication slot health, paired with the <c>pg_replication_slots</c> collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgSlotTools
{
    /// <summary>
    /// Severity from slot state, not the retained figure alone: a slot steadily holding 45 GB is a consumer keeping pace, while one that grew from 2 GB to
    /// 45 GB in an hour is a volume filling.
    /// <para>Growth is nullable (the collector's -1 sentinel on either endpoint, or a one-sample window). Unknown never escalates to growing and never
    /// reads as flat, because "flat" is a measured claim (#3535).</para>
    /// </summary>
    internal static string Classify(string? walStatus, bool isActive, bool? retainedWalGrowing) =>
        walStatus switch
        {
            /* The slot is already unusable — its consumer cannot resume and needs recreating. */
            "lost" => "critical_slot_lost",
            /* Required WAL has been removed; the consumer is about to find that out. */
            "unreserved" => "critical_wal_already_removed",
            /* WAL is being retained BECAUSE of this slot. Inactive and still growing is the disk bomb. */
            "extended" when !isActive && retainedWalGrowing == true => "critical_orphan_filling_disk",
            "extended" when !isActive && retainedWalGrowing is null => "warning_retaining_wal_growth_unknown",
            "extended" => "warning_retaining_wal",
            _ when !isActive && retainedWalGrowing == true => "warning_inactive_and_growing",
            _ when !isActive && retainedWalGrowing is null => "info_inactive_growth_unknown",
            _ when !isActive => "info_inactive",
            _ => "ok",
        };

    /// <summary>
    /// Rank by how bad the label is, so the headline slot is the worst-CLASSIFIED one, not the fattest. Ranking by retained size let an active 45 GB
    /// keeping-pace slot outrank an inactive 2 to 8 GB grower (#3535). Size breaks ties within a label.
    /// </summary>
    internal static int Rank(string severity) => severity switch
    {
        "critical_slot_lost" => 8,
        "critical_wal_already_removed" => 7,
        "critical_orphan_filling_disk" => 6,
        "warning_inactive_and_growing" => 5,
        /* Above the measured-flat warning: this is the orphan shape with its discriminator unmeasured,
           which deserves the look before a slot known to be holding steady. */
        "warning_retaining_wal_growth_unknown" => 4,
        "warning_retaining_wal" => 3,
        "info_inactive_growth_unknown" => 2,
        "info_inactive" => 1,
        _ => 0,
    };

    /// <summary>The window's decoding cost (#12755). Null when there is nothing to difference, and <see cref="DecodingNote"/> then says why.</summary>
    private static object? Decoding(DarlingPgSlotReader.PgSlotDecoding? d) =>
        d is null || d.Intervals == 0
            ? null
            : new
            {
                decoded_bytes = d.TotalBytes,
                spilled_bytes = d.SpillBytes,
                streamed_bytes = d.StreamBytes,
                spilled_share_pct = SpilledShare(d.SpillBytes, d.TotalBytes) is { } share ? Math.Round(share * 100, 1) : (double?)null,
                total_txns = d.TotalTxns,
                spill_txns = d.SpillTxns,
                spill_count = d.SpillCount,
                stream_txns = d.StreamTxns,
                stream_count = d.StreamCount,
                counter_resets = d.CounterResets,
                stats_reset = d.StatsReset,
            };

    /// <summary>Spilled over decoded. A transaction still open has spilled but is not yet counted as decoded, so the larger of the two is the whole.</summary>
    internal static double? SpilledShare(long? spilled, long? decoded)
    {
        var whole = Math.Max(spilled ?? 0, decoded ?? 0);
        return spilled is null || whole == 0 ? null : (double)spilled.Value / whole;
    }

    private static string? DecodingNote(string? slotType, DarlingPgSlotReader.PgSlotDecoding? d)
    {
        if (!string.Equals(slotType, "logical", StringComparison.Ordinal))
        {
            return null;
        }

        if (d is null)
        {
            return "No decoding counters in the window: PostgreSQL 13 and older do not report them, and samples stored before this collection have none.";
        }

        return d.Intervals == 0 ? "Only one sample with decoding counters in the window, so no change can be measured yet." : null;
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_replication_slots"), Description("Replication slot health: whether retained WAL is unbounded and GROWING (fills disk, pins vacuum). Window ends at as_of. not_collected: engine is not PostgreSQL. empty: none sampled in hours_back, none exist or none collected; per-instance, a replica's empty doesn't clear the writer. slots_present: slots in window; read worst_severity. retained_wal_bytes/_gb, safe_wal_size_bytes, xmin ages: null on the collector's -1 sentinel; no ceiling by default isn't a gap. retained_wal_growth_bytes is 0 when flat (measured), null when unmeasurable. worst_slot ranks by severity, not size.<<GUIDE>>Gets PostgreSQL replication slot health, including whether any slot is retaining WAL without bound. An abandoned slot is one of the few PostgreSQL conditions that can take a server down by itself, and it does so two independent ways: it retains every WAL segment its consumer has not confirmed - unbounded by default, so it will fill the volume and stop the server - and it simultaneously pins the vacuum horizon so nothing gets reclaimed cluster-wide. Reports whether retained WAL is still GROWING across the window, which is the difference between a consumer that is merely behind and a volume filling in front of you. total_retained_wal_gb is the WAL the disk holds because of slots: the furthest slot's figure, since slots hold overlapping stretches of the same log, not the sum; null when no slot was measured. Common orphan sources are a removed CDC task, a finished blue/green deployment, a decommissioned Debezium consumer, or a failed major-version upgrade. Works on any PostgreSQL target. Each logical slot also carries decoding (PostgreSQL 14+): decoded_bytes, spilled_bytes (written to disk because a transaction passed logical_decoding_work_mem), streamed_bytes, spilled_share_pct and transaction counts over the window; counter_resets counts restarted counters. decoding_note says why it is absent.")]
    public static async Task<string> GetPgReplicationSlots(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze, used for the WAL growth comparison. Default 24.")] int hours_back = 24,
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
            /* #7910: every capture lists every slot, so a slot missing from the collector's newest run was dropped, and its
               last stored sample is not the present state. The read marks it (DarlingPgSlotReader, PgCurrentCapture); it is
               left out of the slots, the worst slot and the totals, and named in omitted_slots so the drop is visible. */
            var allRows = await DarlingPgSlotReader.GetPgSlotsAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, includeCleared: true, cancellationToken: cancellationToken);
            var rows = allRows.Where(r => r.IsCurrent).ToList();
            var omittedSlots = allRows.Where(r => !r.IsCurrent).Select(r => r.SlotName).OrderBy(n => n, StringComparer.Ordinal).ToList();
            var omittedNote = omittedSlots.Count == 0
                ? null
                : $"{CountText.Plural(omittedSlots.Count, "slot")} had a stored sample in the window but {(omittedSlots.Count == 1 ? "is" : "are")} absent from the collector's newest run "
                  + string.Create(System.Globalization.CultureInfo.InvariantCulture, $"({allRows[0].LatestCaptureAt:yyyy-MM-dd HH:mm:ss} UTC), so {(omittedSlots.Count == 1 ? "it was dropped since and is" : "they were dropped since and are")} not reported as ")
                  + $"current. {(omittedSlots.Count == 1 ? "Its" : "Their")} last sample is older than that run.";

            /* No slots is the common, healthy case on most servers — say so rather than returning an
               "unavailable" envelope that reads like a collection problem.
               The scope caveat is not hedging. Replication slots live on the WRITER, so an empty result
               read from a replica says nothing about its cluster, and a caller that treats "no slots" as
               a cluster-wide all-clear would be drawing the one conclusion this result cannot support. */
            if (rows.Count == 0)
            {
                /* The engine question comes first (#2532): "this instance has no replication slots" is a
                   real finding on a PostgreSQL target and a false one on a SQL Server target, where the
                   collector has never run and never will. */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_replication_slots", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #7010: a slot row exists only while the slot does, so the probe reads the collector's logged runs (the web's
                   source for this read), which are written whether or not a slot existed: "collected, nothing there" is a run with
                   no row, "not collected" is no run. The all-clear is an empty answer and carries the window floor under hints. */
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_replication_slots", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, logger, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, DarlingMcpWindowNotice.FinishEmpty(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    status = "empty",
                    hints = emptyNotice.AsHints(),
                    omitted_slots = omittedSlots,
                    omitted_slots_note = omittedNote,
                    finding = McpHelpers.QuietUnlessCut(
                        emptyNotice.WindowTruncated, emptyNotice.EffectiveStart,
                        factual: omittedSlots.Count > 0
                            ? "This instance has no replication slots in the collector's newest run; the slots in omitted_slots "
                                + "were present earlier in the window and have been dropped since"
                            : "This instance has no replication slots in the captures the store holds for the window",
                        coveredClaim: ", so it is not itself retaining WAL or pinning vacuum through one."),
                    scope = "Per-instance. Slots live on the writer, so if this target is a replica, check "
                          + "the cluster's writer before concluding the cluster has no abandoned slot.",
                }, McpHelpers.JsonOptions), emptyNotice), cancellationToken, now.AddHours(-hours_back));
            }

            var slots = rows.Select(r =>
            {
                /* Growth exists only when BOTH endpoints were measured across a window that spans time.
                   The -1 sentinel used to become a measured 0 here — "no growth" — feeding growing=false
                   into Classify, so an unmeasurable slot read as stable (#3535); and a one-sample window
                   is the same fabrication one step milder, "flat" from a single point. Null, both. */
                long? growthBytes =
                    r.MeasuredAt != r.FirstSeenAt && r.RetainedWalBytes >= 0 && r.FirstRetainedWalBytes >= 0
                        ? r.RetainedWalBytes - r.FirstRetainedWalBytes
                        : null;
                var hours = Math.Max((r.MeasuredAt - r.FirstSeenAt).TotalHours, 0);
                bool? growing = growthBytes is null ? null : growthBytes > 0;

                return new
                {
                    slot_name = r.SlotName,
                    /* #7910: the sample every figure below comes from. */
                    last_seen = r.MeasuredAt,
                    severity = Classify(r.WalStatus, r.IsActive, growing),
                    slot_type = r.SlotType,
                    plugin = r.Plugin,
                    database_name = r.DatabaseName,
                    is_active = r.IsActive,
                    wal_status = r.WalStatus,
                    /* -1 is the collector's sentinel, not a size — null it here as the _gb twin below
                       always has, rather than serializing a figure no slot can hold. */
                    retained_wal_bytes = r.RetainedWalBytes >= 0 ? r.RetainedWalBytes : (long?)null,
                    retained_wal_gb = r.RetainedWalBytes >= 0
                        ? Math.Round(r.RetainedWalBytes / 1024.0 / 1024.0 / 1024.0, 2)
                        : (double?)null,
                    /* Growth is the actionable half. Rate is only reported when the window actually spans
                       time, so a single-sample window cannot produce a fabricated per-hour figure. */
                    retained_wal_growth_bytes = growthBytes,
                    retained_wal_growth_gb_per_hour = growthBytes is not null && hours >= 0.05
                        ? Math.Round(growthBytes.Value / 1024.0 / 1024.0 / 1024.0 / hours, 3)
                        : (double?)null,
                    /* -1 is the collector's not-applicable sentinel: safe_wal_size is NULL whenever
                       max_slot_wal_keep_size is -1, which is the default, so on a stock server there is
                       no configured ceiling at all. */
                    has_configured_wal_ceiling = r.SafeWalSizeBytes >= 0,
                    safe_wal_size_bytes = r.SafeWalSizeBytes >= 0 ? r.SafeWalSizeBytes : (long?)null,
                    /* The second failure mode, from the same slot. */
                    xmin_age = r.XminAge >= 0 ? r.XminAge : (long?)null,
                    catalog_xmin_age = r.CatalogXminAge >= 0 ? r.CatalogXminAge : (long?)null,
                    inactive_since = r.InactiveSince,
                    invalidation_reason = r.InvalidationReason,
                    conflicting = r.Conflicting,
                    decoding = Decoding(r.Decoding),
                    decoding_note = DecodingNote(r.SlotType, r.Decoding),
                };
            })
            /* Worst-CLASSIFIED first; size only breaks ties. Ordering by size alone put the fattest slot
               in worst_slot regardless of verdict (#3535). Unknown sizes sort after measured ones within
               a label. */
            .OrderByDescending(s => Rank(s.severity))
            .ThenByDescending(s => s.retained_wal_bytes ?? -1)
            .ToList();

            var worst = slots[0];

            /* #7010: the growth figures compare a slot's retained WAL at its first sighting in the window with its latest, so the
               answer names where the store's coverage of the window starts. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_replication_slots", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, logger, cancellationToken);

            /* #7939: the WAL the disk holds because of slots. Each slot's figure is the current WAL position minus its own
               restart_lsn, so slots behind on one cluster retain overlapping stretches of the same log and the server keeps
               WAL back to the oldest restart_lsn only. That is the largest measured figure, not the sum: three slots holding
               45, 8 and 1 GB of the same log hold 45 GB on disk. Unmeasured slots (the -1 sentinel, null here) are left out,
               and when no slot was measured the total is null: a 0 there would claim nothing is retained when nothing was
               read. A measured 0 reads 0. */
            var walHeldBySlots = slots.Max(s => s.retained_wal_bytes);

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* #7010: the window floor, right after hours_back. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                status = "slots_present",
                slot_count = slots.Count,
                inactive_count = slots.Count(s => !s.is_active),
                worst_slot = worst.slot_name,
                worst_severity = worst.severity,
                omitted_slots = omittedSlots,
                omitted_slots_note = omittedNote,
                decoding_note = slots.Any(s => s.slot_type == "logical")
                    ? null
                    : "No logical slot, so there is no decoding cost to report. Physical slots send WAL without decoding it.",
                total_retained_wal_gb = walHeldBySlots is null
                    ? (double?)null
                    : Math.Round(walHeldBySlots.Value / 1024.0 / 1024.0 / 1024.0, 2),
                slots,
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_replication_slots", ex);
        }
    }
}
