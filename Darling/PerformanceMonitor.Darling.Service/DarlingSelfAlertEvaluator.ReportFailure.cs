/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The "Report Failure" alert (#1119): report server executions that did not succeed, read from <c>collect.ssrs_execution_log</c>. Darling only,
/// like the collector. The pure half (what is news, the grouping, the card) is <see cref="ReportFailureAlert"/>.
/// </summary>
internal sealed partial class DarlingSelfAlertEvaluator
{
    /// <summary>The metric name, beside the evaluator's other self-alert metrics (an agent may mute it, like Identity Capacity).</summary>
    internal const string ReportFailureMetric = ReportFailureAlert.Metric;

    /// <summary>The switch. An evaluator built without the seam behaves like a store at its shipped default: off.</summary>
    private readonly Func<bool> _reportFailureEnabled;

    /// <summary>The global lookback, before a per-server override. Unsupplied: the shipped 60 minutes.</summary>
    private readonly Func<int> _reportFailureLookbackMinutes;

    /// <summary>
    /// Per server, the seed: where a catalog with no mark of its own starts. In memory: the first pass after a start (or after the alert was
    /// off) sets it from the newest Report Failure row in the alert history, never older than the lookback, so a restart repeats nothing that
    /// was announced and turning the alert on does not page for yesterday. Failures held through a cooldown, or by a send that reached no
    /// channel, are held only in the marks, so a restart in that window drops them, as it does for Severe Error.
    /// </summary>
    private readonly ConcurrentDictionary<string, DateTime> _reportFailureMark = new();

    /// <summary>
    /// Per server, each catalog's mark (keyed by the stored catalog name, compared ordinal): the newest collection time judged for that
    /// catalog. The stored name always comes from the same <c>sys.databases</c> row, so its spelling is stable; folding its case would need
    /// .NET and the store's locale to agree on every letter, and a name they fold differently would never meet its mark (#1119). The
    /// collector writes one batch per catalog, each in one write and all with the run's collection time, so a pass that reads between two
    /// catalogs' writes sees the first catalog's batch whole and the second's not at all. A mark per catalog keeps the second catalog's rows
    /// at that collection time for the next pass, where one mark for the server would pass them.
    /// </summary>
    private readonly ConcurrentDictionary<string, IReadOnlyDictionary<string, DateTime>> _reportFailureCatalogMarks = new();

    /// <summary>Per server, when Report Failure last fired with something to send (open or held for the digest): the delivery cooldown.</summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastReportFailureAlert = new();

    /// <summary>
    /// Per server, when Report Failure last fired muted as a whole. A muted fire is not a delivery, so it does not start the delivery cooldown
    /// (a report that fails unmuted right after it is sent at once); its own stamp keeps a report that is always muted to one Muted row per
    /// cooldown. The Client Timeouts pattern in the alert engine.
    /// </summary>
    private readonly ConcurrentDictionary<string, DateTime> _lastReportFailureMutedAlert = new();

    /// <summary>
    /// The read of one pass: the failed executions stored after each catalog's mark (the seed for a catalog with none) up to the pass's
    /// clock, oldest collection first. The marks are applied here, so the row cap counts only rows not yet judged. <c>$2</c> is the floor
    /// on the index's <c>collection_time</c> (<see cref="ReportFailureReadFloor"/>); <c>$5</c> and <c>$6</c> are the catalog names as stored
    /// and their marks, matched exactly.
    /// </summary>
    internal const string ReportFailureReadSql = @"
SELECT l.collection_time, l.database_name, l.instance_name, l.item_path, l.user_name, l.execution_id, l.request_type, l.format,
       l.item_action, l.time_start, l.time_end, l.utc_offset_minutes, l.time_data_retrieval_ms, l.time_processing_ms,
       l.time_rendering_ms, l.source, l.status, l.row_count, l.parameters, l.additional_info
FROM collect.ssrs_execution_log AS l
LEFT JOIN unnest($5::text[], $6::timestamp[]) AS m(database_name, mark)
    ON m.database_name = l.database_name
WHERE l.server_id = $1
AND   l.collection_time > $2
AND   l.collection_time <= $3
AND   l.collection_time > COALESCE(m.mark, $4)
AND   l.status IS NOT NULL
AND   l.status <> 'rsSuccess'
ORDER BY l.collection_time, l.time_end
LIMIT $7";

    /// <summary>One pass of Report Failure for one server: read, judge, fire. Off unless the switch and the master alerts switch are on.</summary>
    internal async Task CheckReportFailuresAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        var key = Key(serverId);
        if (!ReportFailureSwitchedOn(key) || IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        var now = _utcNow();
        var lookback = ReportFailureAlert.ClampLookback(
            _resolveThreshold(DarlingThresholdKeys.ReportFailureLookbackMinutes, key, null, _reportFailureLookbackMinutes()));
        var seed = await ReportFailureSeedAsync(serverId, now, lookback);
        var marks = _reportFailureCatalogMarks.GetValueOrDefault(key) ?? NoCatalogMarks;
        var rows = await ReadWithOneRetryAsync(
            token => ReadReportFailuresAsync(postgres, serverId, seed, marks, now, token),
            serverId, ReportFailureReadName, cancellationToken);
        await ApplyReportFailuresAsync(serverId, serverName, rows, now, lookback, cancellationToken, sweepGeneration);
    }

    /// <summary>
    /// Judges one pass's read (<paramref name="rows"/>, the failures stored after the marks up to <paramref name="now"/>). Off (the switch or
    /// the master alerts switch) it sends nothing and forgets the marks, as <see cref="CheckReportFailuresAsync"/> does. Failures that are not
    /// news (<see cref="ReportFailureAlert.IsNews"/>) only move the marks. A report a mute rule covers is not listed while any report is not
    /// muted. While any report is open, the open and the held reports are listed and the fire is open; when none is open the held reports are
    /// listed and the fire is held for the digest, and when every report is muted they are all listed and the fire is recorded muted. Inside the cooldown nothing is sent and the marks stay, so the held
    /// failures are counted in the next message: an open or held fire is gated on the delivery stamp, a muted one on its own. The marks move
    /// past every failure judged once the fire was delivered, muted or held; a send that reached no channel leaves them, so the failures go out
    /// again after the failed-send delay.
    /// </summary>
    internal async Task ApplyReportFailuresAsync(
        int serverId, string serverName, IReadOnlyList<ReportFailureAlert.Failure> rows, DateTime now, int lookback,
        CancellationToken cancellationToken, int? sweepGeneration = null)
    {
        var key = Key(serverId);
        if (!ReportFailureSwitchedOn(key) || rows.Count == 0 || IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        var judgedRows = rows;
        if (rows.Count >= ReportFailureAlert.MaxRowsPerRead)
        {
            /* The cap can cut the read inside a collection. When the read spans more than one collection time, the last one's rows wait for the
               next pass (the marks advance only over what is judged, so the next read starts at them). When every row shares one collection
               time there is no earlier boundary: they are judged, and the rest of that collection is not read again. */
            var last = rows.Max(r => r.CollectedAtUtc);
            if (rows.Any(r => r.CollectedAtUtc < last))
            {
                judgedRows = rows.Where(r => r.CollectedAtUtc < last).ToList();
            }
            else
            {
                _logger?.LogWarning(
                    "[{Server}] Report Failure read {Rows} failed executions stored at {Collected:O}, the most one pass reads; the rest stored then are not announced",
                    serverName, rows.Count, last);
            }
        }

        var news = ReportFailureAlert.Distinct(judgedRows).Where(r => ReportFailureAlert.IsNews(r, lookback)).ToList();
        if (news.Count == 0)
        {
            AdvanceReportFailureMarks(key, judgedRows);
            return;
        }

        /* The mute is judged per report, like Long-Running Job per job (#10165, #11170): one report that is known to fail is quieted without
           hiding the others. Judged before the cooldown, because a muted fire and a delivery keep separate stamps. */
        var groups = ReportFailureAlert.GroupByReport(news);
        var judged = groups
            .Select(g => (Group: g, Judgment: MuteJudgment.Judge(_isAlertMuted, _digestWindowReason, ReportFailureAlert.MuteContext(serverName, serverId, g))))
            .ToList();
        var open = judged.Where(j => !j.Judgment.Silenced).Select(j => j.Group).ToList();
        var held = judged.Where(j => j.Judgment.Hold is not null).ToList();
        IReadOnlyList<ReportFailureAlert.ReportGroup> listed;
        AlertHold? hold = null;
        var muted = false;
        if (open.Count > 0)
        {
            /* A message goes out anyway, so the held reports ride with it, in rank order, instead of being dropped when the marks move past
               them (#1119); no second, held fire for the same server and metric is made in the same pass. Long-Running Job in the alert engine
               also lists its held and open jobs under one fire (#10165, #11170). */
            listed = judged.Where(j => !j.Judgment.Muted).Select(j => j.Group).ToList();
        }
        else if (held.Count > 0)
        {
            /* Only the held reports go to the digest: a report a mute rule covers stays out of it. */
            listed = held.Select(j => j.Group).ToList();
            hold = held[0].Judgment.Hold;
        }
        else
        {
            listed = groups;
            muted = true;
        }

        var stamps = muted ? _lastReportFailureMutedAlert : _lastReportFailureAlert;
        if (!CooldownElapsed(stamps, key, now))
        {
            return;
        }

        var context = ReportFailureAlert.BuildContext(serverName, listed, SensitiveStatements.Text);
        context = AlertSampleAge.Stamp(context, "report server execution log", DateTime.SpecifyKind(listed.Max(g => g.Newest.CollectedAtUtc), DateTimeKind.Utc), now)!;
        var failures = listed.Sum(g => g.Failures.Count);

        stamps[key] = now;
        var delivery = await FireAsync(
            key, serverName, ReportFailureAlert.Metric,
            ReportFailureAlert.CurrentValue(listed),
            ReportFailureAlert.ThresholdText,
            detail: AlertContextBuilders.ContextToDetailText(context) ?? ReportFailureAlert.CurrentValue(listed),
            severity: AlertSeverityLevel.Warning,
            shortMessage: ReportFailureAlert.ShortMessage(listed),
            numericCurrentValue: failures,
            numericThresholdValue: null,
            cancellationToken,
            context: context,
            muted: muted,
            hold: hold);
        if (IsStaleSweep(serverId, sweepGeneration))
        {
            return;
        }

        /* A muted fire has no channel to back off, so it neither resets nor advances the delivery path's failed-send streak. */
        if (!muted && AfterSelfFire(ReportFailureAlert.Metric, _lastReportFailureAlert, key, now, SharedCooldown, delivery))
        {
            return;
        }

        AdvanceReportFailureMarks(key, judgedRows);
    }

    /// <summary>Whether the alert runs for the server. Off, it forgets the server's marks, so the next pass that runs starts from the lookback.</summary>
    private bool ReportFailureSwitchedOn(string key)
    {
        if (_settings.AlertsEnabled && _reportFailureEnabled())
        {
            return true;
        }

        ForgetReportFailureMark(key);
        return false;
    }

    /// <summary>
    /// The server's seed, set on the first pass from the newest Report Failure row in the history, never older than the lookback. Kept until
    /// the alert is switched off or the server leaves; each catalog moves on from it with its own mark.
    /// </summary>
    internal async Task<DateTime> ReportFailureSeedAsync(int serverId, DateTime now, int lookback)
    {
        var key = Key(serverId);
        if (_reportFailureMark.TryGetValue(key, out var mark))
        {
            return mark;
        }

        var floor = now.AddMinutes(-lookback);
        DateTime? fired = null;
        try
        {
            fired = await _historyStore.GetLastAlertTimeAsync(key, ReportFailureAlert.Metric);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* No history: the lookback alone bounds the first read. A failure announced just before the restart can be announced again. */
            _logger?.LogWarning(ex, "Report Failure could not read its last fire for server {Key}; starting from the lookback", key);
        }

        mark = fired is DateTime f && f > floor ? f : floor;
        _reportFailureMark[key] = mark;
        return mark;
    }

    /// <summary>Test seam: the server's seed (null before the first pass) and its catalog marks.</summary>
    internal (DateTime? Seed, IReadOnlyDictionary<string, DateTime> Catalogs) ReportFailureMarksForTests(int serverId)
    {
        var key = Key(serverId);
        return (_reportFailureMark.TryGetValue(key, out var seed) ? seed : null,
            _reportFailureCatalogMarks.GetValueOrDefault(key) ?? NoCatalogMarks);
    }

    private static readonly IReadOnlyDictionary<string, DateTime> NoCatalogMarks = new Dictionary<string, DateTime>(StringComparer.Ordinal);

    /// <summary>Moves each catalog's mark to the newest collection time judged for it. Catalogs not in <paramref name="judged"/> keep theirs.</summary>
    private void AdvanceReportFailureMarks(string key, IReadOnlyList<ReportFailureAlert.Failure> judged)
    {
        var next = new Dictionary<string, DateTime>(
            _reportFailureCatalogMarks.GetValueOrDefault(key) ?? NoCatalogMarks, StringComparer.Ordinal);
        foreach (var row in judged)
        {
            if (!next.TryGetValue(row.DatabaseName, out var mark) || row.CollectedAtUtc > mark)
            {
                next[row.DatabaseName] = row.CollectedAtUtc;
            }
        }

        _reportFailureCatalogMarks[key] = next;
    }

    /// <summary>
    /// The read's lower bound on <c>collection_time</c>: the oldest mark in play, but never older than the longest lookback before
    /// <paramref name="untilUtc"/>. A failure is news only within the lookback of when it was stored, and the seed is never older than the
    /// lookback when it is set, so the bound keeps a server whose catalogs have not failed for weeks from reading back to its seed on every
    /// pass. What it gives up: a failure held longer than a day (a send that keeps reaching no channel) is not read again.
    /// </summary>
    internal static DateTime ReportFailureReadFloor(DateTime seedUtc, IReadOnlyDictionary<string, DateTime> catalogMarks, DateTime untilUtc)
    {
        ArgumentNullException.ThrowIfNull(catalogMarks);

        var oldest = catalogMarks.Count == 0 ? seedUtc : Min(seedUtc, catalogMarks.Values.Min());
        var bound = untilUtc.AddMinutes(-ReportFailureAlert.MaxLookbackMinutes);
        return oldest > bound ? oldest : bound;

        static DateTime Min(DateTime a, DateTime b) => a < b ? a : b;
    }

    /// <summary>
    /// The failed executions stored after each catalog's mark in <paramref name="catalogMarks"/> (catalog names matched exactly, as stored), or
    /// after <paramref name="seedUtc"/> for a catalog with none, up to <paramref name="untilUtc"/> and not before <see cref="ReportFailureReadFloor"/>,
    /// oldest collection first, capped at <see cref="ReportFailureAlert.MaxRowsPerRead"/>.
    /// </summary>
    internal static async Task<IReadOnlyList<ReportFailureAlert.Failure>> ReadReportFailuresAsync(
        NpgsqlDataSource postgres, int serverId, DateTime seedUtc, IReadOnlyDictionary<string, DateTime> catalogMarks, DateTime untilUtc,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(catalogMarks);

        var catalogs = catalogMarks.ToList();
        await using var command = postgres.CreateCommand(ReportFailureReadSql);
        command.CommandTimeout = DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(ReportFailureReadFloor(seedUtc, catalogMarks, untilUtc)));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(untilUtc));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Naive(seedUtc));
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, catalogs.Select(c => c.Key).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Timestamp, catalogs.Select(c => Naive(c.Value)).ToArray());
        command.Parameters.AddWithValue(ReportFailureAlert.MaxRowsPerRead);
        var rows = new List<ReportFailureAlert.Failure>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ReportFailureAlert.Failure(
                CollectedAtUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                DatabaseName: reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                InstanceName: Text(reader, 2),
                ItemPath: Text(reader, 3),
                UserName: Text(reader, 4),
                ExecutionId: Text(reader, 5),
                RequestType: Text(reader, 6),
                Format: Text(reader, 7),
                ItemAction: Text(reader, 8),
                TimeStart: reader.GetDateTime(9),
                TimeEnd: reader.GetDateTime(10),
                UtcOffsetMinutes: reader.IsDBNull(11) ? null : reader.GetInt32(11),
                TimeDataRetrievalMs: reader.IsDBNull(12) ? null : reader.GetInt32(12),
                TimeProcessingMs: reader.IsDBNull(13) ? null : reader.GetInt32(13),
                TimeRenderingMs: reader.IsDBNull(14) ? null : reader.GetInt32(14),
                Source: Text(reader, 15),
                Status: reader.GetString(16),
                RowCount: reader.IsDBNull(17) ? null : reader.GetInt64(17),
                Parameters: Text(reader, 18),
                AdditionalInfo: Text(reader, 19)));
        }

        return rows;

        static string? Text(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

        static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
    }

    /// <summary>Forgets a server that left the monitored set.</summary>
    private void ForgetReportFailures(string key)
    {
        ForgetReportFailureMark(key);
        _lastReportFailureAlert.TryRemove(key, out _);
        _lastReportFailureMutedAlert.TryRemove(key, out _);
    }

    /// <summary>Drops the server's seed and catalog marks, so the next pass seeds again from the lookback.</summary>
    private void ForgetReportFailureMark(string key)
    {
        _reportFailureMark.TryRemove(key, out _);
        _reportFailureCatalogMarks.TryRemove(key, out _);
    }
}
