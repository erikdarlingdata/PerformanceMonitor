/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// DuckDB <see cref="IAlertHistoryStore"/> over <c>config_alert_log</c>. <c>serverId</c> is parsed to the <c>INT</c> column.
/// <para>Mutating methods take the write lock, not the read lock (#2463): it excludes other writers of the same rows,
/// because DuckDB fails the loser of a write-write collision instead of queueing it. <see cref="RecordAlertAsync"/> only
/// appends and cannot collide. Full rule on <c>DuckDbInitializer.s_dbLock</c>.</para>
/// </summary>
public sealed class DuckDbAlertHistoryStore : IAlertHistoryStore
{
    private readonly DuckDbInitializer? _duckDb;

    /* Failure tracking for louder logging — moved with LogAlertAsync. */
    private int _consecutiveLogFailures;

    /// <summary>
    /// Per-(server, operation) failure streaks of the catch arms below, so a persistent store fault writes its stack once
    /// per streak instead of on every sweep (<see cref="FailureStreakLog{TKey}"/>). The bulk watermark loads run once at
    /// startup and <see cref="RecordAlertAsync"/> keeps its own counter, so they are not here.
    /// </summary>
    private readonly FailureStreakLog<(int ServerId, string Operation)> _failures = new();

    public DuckDbAlertHistoryStore(DuckDbInitializer? duckDb = null)
    {
        _duckDb = duckDb;
    }

    /// <summary>
    /// Logs an alert to the config_alert_log table in DuckDB.
    /// Reuses the injected DuckDbInitializer instead of creating a new one each time.
    /// </summary>
    public async Task RecordAlertAsync(AlertHistoryRecord record)
    {
        /* Resolve the DuckDB current_value/threshold_value doubles from the optional numerics,
           falling back to the display text (#1830): the old TrimEnd('%') parse failed on any
           decorated value ("87% (Total CPU)") and silently stored 0 for every High CPU row. Shared
           with Darling's PgAlertHistoryStore rather than written out twice — see
           AlertValueParser.ResolveStoredValue for why that duplication was the drift risk #1881
           turned on. */
        var currentValue = AlertValueParser.ResolveStoredValue(
            record.NumericCurrentValue, record.CurrentValueText);
        var thresholdValue = AlertValueParser.ResolveStoredValue(
            record.NumericThresholdValue, record.ThresholdValueText);

        /* Unparseable keys collapse to the server_id 0 bucket — write-only, never read back by the seed
           methods below (#3456). Shared with Darling's PgAlertHistoryStore via AlertHistoryServerIdentity
           so the write half and the read half cannot drift apart. */
        var serverId = AlertHistoryServerIdentity.StorageId(record.ServerId);

        try
        {
            /* Use injected initializer, fall back to creating one from App.DatabasePath */
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)";

            /* #5632: a caller that stamped the row's time (AlertHistoryRecord.AlertTimeUtc) gets that instant, as Darling's store does. */
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.AlertTimeUtc ?? DateTime.UtcNow });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.ServerName });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.MetricName });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = currentValue });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = thresholdValue });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.AlertSent });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.NotificationType });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.SendError ?? (object)DBNull.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = record.Muted });
            /* #4348/#5320 Layer 0b: the alert text and its context are judged where they are written, because the
               source rows an alert was built from may predate the collection-time filter. Clean text is the same
               instance, so the stored row is unchanged. */
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DerivedStoreScrub.Text(record.DetailText) ?? (object)DBNull.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DerivedStoreScrub.Json(record.ContextJson) ?? (object)DBNull.Value });

            await command.ExecuteNonQueryAsync();

            /* Reset log failure counter on success */
            if (_consecutiveLogFailures > 0)
            {
                AppLogger.Info("EmailAlert", $"Alert logging recovered after {_consecutiveLogFailures} failure(s)");
            }
            _consecutiveLogFailures = 0;
        }
        catch (Exception ex)
        {
            _consecutiveLogFailures++;
            if (_consecutiveLogFailures <= 3)
            {
                AppLogger.Error("EmailAlert", $"Failed to log alert ({_consecutiveLogFailures}x): {ex.Message}", ex);
            }
            else if (_consecutiveLogFailures % 50 == 0)
            {
                AppLogger.Error("EmailAlert", $"Alert logging STILL broken: {_consecutiveLogFailures} failures. Last: {ex.Message}", ex);
            }
        }
    }

    /// <summary>
    /// The UTC time the most recent alert email was successfully sent for this server/metric, from config_alert_log, or
    /// null. Seeds the in-memory cooldown after a restart (#981). A non-null <paramref name="dedupKey"/> (#1154)
    /// restricts the result to rows whose context_json carries that #1140 fingerprint.
    /// </summary>
    public async Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null)
    {
        /* #3456: an unparseable key's rows all sit in the collapsed server_id 0 bucket, where the old
           parse-to-0 fallback read back the fleet-wide last send of the metric — another key's history.
           Declining (null = no seed = first notice) fails toward posting; the invariant lives on
           AlertHistoryServerIdentity.SeedScope, shared with Darling's PgAlertHistoryStore. */
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null) return null;
        try
        {
            /* Use injected initializer, fall back to creating one from App.DatabasePath */
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return null;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            /* A successful email send is logged with a notification_type of
               'email' / 'email+webhook' and a null send_error — that mirrors
               exactly when the cooldown is stamped after SendEmailAsync.
               #1154: when a dedupKey is supplied, push the per-fingerprint filter into DuckDB via
               an anchored LIKE on the serialized "DedupKey":"<value>" property, built (with any
               LIKE/JSON special characters escaped) by AlertContextSerializer.BuildDedupKeyLikePattern
               rather than hand-concatenated — see its doc comment for why a hand-built pattern is
               unsafe for a caller whose dedupKey is not a hash. NULL context_json rows fail the
               match either way. */
            command.CommandText = @"
/* #4887: v_config_alert_log = live UNION ALL archive, so MAX is the greater of both and a reset (which
   archives the log and empties the live table) cannot re-open the cooldown. No cache: runs at startup or per send. */
SELECT MAX(alert_time)
FROM v_config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   notification_type IN ('email', 'email+webhook')
AND   send_error IS NULL"
            + (dedupKey is null ? "" : "\nAND   context_json LIKE $3 ESCAPE '\\'");
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
            if (dedupKey is not null)
                command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = AlertContextSerializer.BuildDedupKeyLikePattern(dedupKey) });

            var result = await command.ExecuteScalarAsync();
            _failures.Succeeded((sid.Value, nameof(GetLastEmailSentUtcAsync)));
            if (result == null || result == DBNull.Value) return null;

            /* alert_time is written as DateTime.UtcNow; tag it UTC so the kind
               is explicit (the cooldown subtraction is tick math regardless). */
            return DateTime.SpecifyKind(Convert.ToDateTime(result), DateTimeKind.Utc);
        }
        catch (Exception ex)
        {
            _failures.Failed("EmailAlert", (sid.Value, nameof(GetLastEmailSentUtcAsync)), $"Could not read persisted alert cooldown: {ex.Message}", ex);
            return null;
        }
    }

    /// <summary>
    /// The UTC time the most recent alert webhook was successfully sent for this server/metric, from config_alert_log,
    /// or null. Seeds the webhook cooldown after a restart so a Teams/Slack alert is not re-posted (#1145, as the email
    /// seed #981). A non-null <paramref name="dedupKey"/> (#1154) restricts the result to rows carrying that #1140
    /// fingerprint.
    /// </summary>
    public async Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null)
    {
        /* #3456: decline unparseable keys rather than read the collapsed bucket — see
           GetLastEmailSentUtcAsync's remark and AlertHistoryServerIdentity.SeedScope. */
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null) return null;
        try
        {
            /* Use injected initializer, fall back to creating one from App.DatabasePath */
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return null;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            /* A successful webhook send is logged with a notification_type of
               'webhook' / 'email+webhook' — those types are only ever written
               when WebhookSent is true, so the type alone implies success.
               send_error tracks the EMAIL channel, so it is NOT filtered on:
               an email-failed-but-webhook-sent row must still seed the cooldown.
               #1154: when a dedupKey is supplied, push the per-fingerprint filter into DuckDB via
               an anchored LIKE built (with any LIKE/JSON special characters escaped) by
               AlertContextSerializer.BuildDedupKeyLikePattern — see its doc comment for why a
               hand-built "%\"DedupKey\":\"<value>\"%" pattern is unsafe for a caller whose dedupKey
               is not a hash. */
            command.CommandText = @"
/* #4887: v_config_alert_log = live UNION ALL archive, so MAX is the greater of both and a reset (which
   archives the log and empties the live table) cannot re-open the cooldown. No cache: runs at startup or per send. */
SELECT MAX(alert_time)
FROM v_config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   notification_type IN ('webhook', 'email+webhook')"
            + (dedupKey is null ? "" : "\nAND   context_json LIKE $3 ESCAPE '\\'");
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
            if (dedupKey is not null)
                command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = AlertContextSerializer.BuildDedupKeyLikePattern(dedupKey) });

            var result = await command.ExecuteScalarAsync();
            _failures.Succeeded((sid.Value, nameof(GetLastWebhookSentUtcAsync)));
            if (result == null || result == DBNull.Value) return null;

            /* alert_time is written as DateTime.UtcNow; tag it UTC so the kind
               is explicit (the cooldown subtraction is tick math regardless). */
            return DateTime.SpecifyKind(Convert.ToDateTime(result), DateTimeKind.Utc);
        }
        catch (Exception ex)
        {
            _failures.Failed("WebhookAlert", (sid.Value, nameof(GetLastWebhookSentUtcAsync)), $"Could not read persisted webhook cooldown: {ex.Message}", ex);
            return null;
        }
    }

    /// <summary>
    /// UTC time of the newest alert_log row for (serverId, metricName), any channel or delivery result, muted or not (#2716).
    /// Not the analysis seed (#3916, <see cref="GetLastDeliveredPageUtcAsync"/>), so do not add <c>alert_sent</c> here.
    /// <c>digest</c> rows are excluded (#3712), or a story's first page would be held as a repeat.
    /// <para>A non-null <paramref name="dedupKey"/> gives a per-fingerprint time (#1154, #2716).</para>
    /// </summary>
    public async Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null)
    {
        /* #3456: decline unparseable keys rather than read the collapsed bucket — see
           GetLastEmailSentUtcAsync's remark and AlertHistoryServerIdentity.SeedScope. */
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null) return null;
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return null;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            /* metric_name embeds the first 8 chars of StoryPathHash via
               FindingMessageFormatter.MetricName, so a short-hash collision
               between two findings could seed one from the other's history.
               Acceptable: collision rate is ~sqrt(2^32) ≈ 65k unique patterns
               per server before a 50% chance, and the failure mode is suppress
               (not over-notify). */
            command.CommandText = @"
/* #4887: v_config_alert_log = live UNION ALL archive, so MAX is the greater of both and a reset (which
   archives the log and empties the live table) cannot re-open the cooldown. No cache: runs at startup or per send. */
SELECT MAX(alert_time)
FROM v_config_alert_log
WHERE server_id = $1
AND   metric_name = $2"
            /* #3712: the digest exclusion, spelled through the constant the writer uses (a literal, like the
               webhook filter above, because it is a compile-time constant of this codebase). */
            + "\nAND   notification_type <> '" + AlertDelivery.ChannelDigest + "'"
            + (dedupKey is null ? "" : "\nAND   context_json LIKE $3 ESCAPE '\\'");
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
            if (dedupKey is not null)
                command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = AlertContextSerializer.BuildDedupKeyLikePattern(dedupKey) });

            var result = await command.ExecuteScalarAsync();
            _failures.Succeeded((sid.Value, nameof(GetLastAlertTimeAsync)));
            if (result == null || result == DBNull.Value) return null;

            return DateTime.SpecifyKind(Convert.ToDateTime(result), DateTimeKind.Utc);
        }
        catch (Exception ex)
        {
            _failures.Failed("AnalysisNotify", (sid.Value, nameof(GetLastAlertTimeAsync)), $"Could not read persisted analysis cooldown: {ex.Message}", ex);
            return null;
        }
    }

    /// <summary>
    /// #5715 part B: the tier of the newest fire row inside the window, null when a resolution row is as new or newer.
    /// See <see cref="IAlertHistoryStore.GetLastFiredTierAsync"/>. A failed read THROWS (no catch here): the engine
    /// retries on the next sweep, and "could not read" must not look like "no history".
    /// </summary>
    public async Task<AlertSeverityLevel?> GetLastFiredTierAsync(
        string serverId, string metricName, string resolutionMetricName, DateTime sinceUtc, bool countMuted = true,
        AlertSeverityLevel? tierWhenRowCarriesNone = null, DateTime? untilUtc = null)
    {
        /* #7068: the one read of "the newest fire that no resolution closed" now serves the tier seed and the standing-incident seed. */
        var fire = await GetOpenFireAsync(serverId, metricName, new[] { resolutionMetricName }, sinceUtc, untilUtc, countMuted);
        return fire is null ? null : AlertContextSerializer.TryReadSeverity(fire.ContextJson) ?? tierWhenRowCarriesNone;
    }

    /// <summary>
    /// #7068: the newest fire row (inside the optional window, before the exclusive <paramref name="untilUtc"/>) that no
    /// resolution row closed. See <see cref="IAlertHistoryStore.GetOpenFireAsync"/>. A failed read THROWS (no catch
    /// here). Answers from <see cref="GetStandingAsync"/>.
    /// </summary>
    public async Task<AlertHistoryFire?> GetOpenFireAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        (await GetStandingAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted)).NewestOpen();

    /// <summary>The most fire rows, and the most resolution rows per title, <see cref="GetStandingAsync"/> reads.</summary>
    public const int StandingRowCap = 1000;

    /// <summary>
    /// #7068: every fire row (newest first, at most <see cref="StandingRowCap"/>) and the resolution rows as new as the oldest of
    /// them. See <see cref="IAlertHistoryStore.GetStandingAsync"/>. A failed read THROWS (no catch here).
    /// </summary>
    public Task<AlertHistoryStanding> GetStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        ReadStandingAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc,
            AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter + (countMuted ? "" : AlertHistoryEscalationSeed.ExcludeMutedFilter));

    /// <summary>See <see cref="IAlertHistoryStore.GetReachedStandingAsync"/>.</summary>
    public Task<AlertHistoryStanding> GetReachedStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? untilUtc) =>
        ReadStandingAsync(serverId, metricName, resolutionMetricNames, null, untilUtc, AlertHistoryEscalationSeed.ReachedByChannelOrTrayFilter);

    /// <summary>Runs the whole read on the thread pool. The read lock blocks before the first await and DuckDB reads synchronously, so
    /// a caller on the window's thread would wait for both.</summary>
    private Task<AlertHistoryStanding> ReadStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, string fireFilter) =>
        Task.Run(() => ReadStandingCoreAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, fireFilter));

    private async Task<AlertHistoryStanding> ReadStandingCoreAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, string fireFilter)
    {
        /* Same identity scope as GetLastEmailSentUtcAsync (#3456). */
        var sid = AlertHistoryServerIdentity.OpenFireScope(serverId, metricName);
        if (sid is null) return AlertHistoryStanding.Empty;

        var duckDb = _duckDb;
        if (duckDb == null)
        {
            var dbPath = App.DatabasePath;
            if (string.IsNullOrEmpty(dbPath)) return AlertHistoryStanding.Empty;
            duckDb = new DuckDbInitializer(dbPath);
        }

        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();

        /* v_config_alert_log = live UNION ALL archive (#4887), so a reset cannot hide a fire or a resolution. "No bound" is
           a far-past or far-future instant, so the statement keeps one shape. */
        using var fireCommand = connection.CreateCommand();
        fireCommand.CommandText = @"
SELECT alert_time, current_value, context_json, detail_text
FROM v_config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   alert_time >= $3
AND   alert_time < $4"
            + fireFilter
            + AlertHistoryEscalationSeed.ExcludeDigestFilter
            + "\nORDER BY alert_time DESC\nLIMIT " + StandingRowCap.ToString(System.Globalization.CultureInfo.InvariantCulture);
        fireCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
        fireCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
        fireCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter
            { Value = sinceUtc is { } since ? AlertHistoryEscalationSeed.TruncateToMicroseconds(since) : new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified) });
        /* #5715 round 1: exclusive, microsecond like the column; a row at or after the engine start is this process's own. */
        fireCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter
            { Value = untilUtc is { } until ? AlertHistoryEscalationSeed.TruncateToMicroseconds(until) : new DateTime(9000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified) });

        var fires = new List<AlertHistoryFire>();
        using (var reader = await fireCommand.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                fires.Add(new AlertHistoryFire(
                    DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                    reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3)));
            }
        }

        if (fires.Count == 0) return AlertHistoryStanding.Empty;

        var clears = new List<AlertHistoryClear>();
        DateTime? cappedAtUtc = null;
        foreach (var resolutionName in resolutionMetricNames)
        {
            var titleRows = 0;
            DateTime titleOldest = default;
            using var clearCommand = connection.CreateCommand();
            clearCommand.CommandText = @"
SELECT alert_time, context_json, detail_text
FROM v_config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   alert_time >= $3
ORDER BY alert_time DESC
LIMIT " + StandingRowCap.ToString(System.Globalization.CultureInfo.InvariantCulture);
            clearCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
            clearCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = resolutionName });
            clearCommand.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.SpecifyKind(fires[^1].FireAtUtc, DateTimeKind.Unspecified) });
            using var clearReader = await clearCommand.ExecuteReaderAsync();
            while (await clearReader.ReadAsync())
            {
                titleOldest = DateTime.SpecifyKind(clearReader.GetDateTime(0), DateTimeKind.Utc);
                titleRows++;
                clears.Add(new AlertHistoryClear(
                    titleOldest,
                    clearReader.IsDBNull(1) ? null : clearReader.GetString(1),
                    clearReader.IsDBNull(2) ? null : clearReader.GetString(2)));
            }

            /* A title that stopped at the cap holds only its newest clears; the newest such boundary is the instant before which
               no title is fully read (see FromCappedRead). */
            if (titleRows >= StandingRowCap && (cappedAtUtc is not { } seen || titleOldest > seen))
            {
                cappedAtUtc = titleOldest;
            }
        }

        return AlertHistoryStanding.FromCappedRead(fires, clears, cappedAtUtc);
    }

    /// <summary>
    /// #3916: the analysis #2054 hold's restart seed: MAX(alert_time) over rows that were a DELIVERED page
    /// (<c>alert_sent</c> true), minus the #3712 digest exclusion (redundant, since a digest row is never Sent, and kept
    /// so the exclusion stays one symbol). Lite raises no toast for analysis findings, so alert_sent is the whole
    /// delivery signal. See <see cref="IAlertHistoryStore.GetLastDeliveredPageUtcAsync"/>.
    /// </summary>
    public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) =>
        ReadLastDeliveredPageUtcAsync(serverId, metricName, dedupKey: null);

    /// <inheritdoc/>
    public Task<DateTime?> GetLastIncidentPageUtcAsync(string serverId, string metricName, string dedupKey) =>
        ReadLastDeliveredPageUtcAsync(serverId, metricName, dedupKey);

    private async Task<DateTime?> ReadLastDeliveredPageUtcAsync(string serverId, string metricName, string? dedupKey)
    {
        /* #3456: decline unparseable keys rather than read the collapsed bucket. */
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null) return null;
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return null;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
/* #4887: v_config_alert_log = live UNION ALL archive, so MAX is the greater of both and a reset (which
   archives the log and empties the live table) cannot re-open the cooldown. No cache: runs at startup or per send. */
SELECT MAX(alert_time)
FROM v_config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   alert_sent"
            + "\nAND   notification_type <> '" + AlertDelivery.ChannelDigest + "'"
            + (dedupKey is null ? ""
                : "\nAND   (context_json IS NULL OR context_json LIKE $3 ESCAPE '\\' OR context_json NOT LIKE '" + AlertContextSerializer.AnyDedupKeyLikePattern + "')");
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
            if (dedupKey is not null)
                command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = AlertContextSerializer.BuildDedupKeyLikePattern(dedupKey) });

            var result = await command.ExecuteScalarAsync();
            _failures.Succeeded((sid.Value, nameof(GetLastDeliveredPageUtcAsync)));
            if (result == null || result == DBNull.Value) return null;

            return DateTime.SpecifyKind(Convert.ToDateTime(result), DateTimeKind.Utc);
        }
        catch (Exception ex)
        {
            _failures.Failed("AnalysisNotify", (sid.Value, nameof(GetLastDeliveredPageUtcAsync)), $"Could not read persisted delivered-page seed: {ex.Message}", ex);
            return null;
        }
    }

    /// <summary>
    /// #7084: the newest delivered, not muted, non-digest <see cref="OpenEngineAlerts.Families"/> fire on a server within
    /// <see cref="OpenEngineAlerts.Window"/> before <paramref name="nowUtc"/> with no resolution row after it, else null.
    /// A failed read THROWS and the caller pages. Reads <c>v_config_alert_log</c> (live plus archive, #4887).
    /// </summary>
    public async Task<AlertAttachedToDto?> FindOpenEngineAlertAsync(string serverId, DateTime nowUtc)
    {
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null) return null;

        var duckDb = _duckDb;
        if (duckDb == null)
        {
            var dbPath = App.DatabasePath;
            if (string.IsNullOrEmpty(dbPath)) return null;
            duckDb = new DuckDbInitializer(dbPath);
        }

        var since = DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(nowUtc - OpenEngineAlerts.Window), DateTimeKind.Unspecified);
        var until = DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(nowUtc), DateTimeKind.Unspecified);
        AlertAttachedToDto? newest = null;
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();
        foreach (var (metric, resolutionTitle) in OpenEngineAlerts.Families)
        {
            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT MAX(f.alert_time)
FROM v_config_alert_log AS f
WHERE f.server_id = $1
AND   f.metric_name = $2
AND   f.alert_sent
AND   NOT f.muted
AND   f.notification_type <> '" + AlertDelivery.ChannelDigest + @"'
AND   f.alert_time > $3
AND   f.alert_time <= $4
AND   NOT EXISTS (SELECT 1 FROM v_config_alert_log AS r
                  WHERE r.server_id = f.server_id AND r.metric_name = $5 AND r.alert_time > f.alert_time)";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = sid.Value });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metric });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = since });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = until });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = resolutionTitle });
            var result = await command.ExecuteScalarAsync();
            if (result != null && result != DBNull.Value)
            {
                var utc = DateTime.SpecifyKind(Convert.ToDateTime(result), DateTimeKind.Utc);
                if (newest is null || utc > newest.AlertTimeUtc)
                {
                    newest = new AlertAttachedToDto(metric, utc);
                }
            }
        }

        return newest;
    }

    /// <summary>
    /// Loads all persisted edge-trigger watermarks (#1145), one per (server_id, metric_name). Seeds the in-memory dicts
    /// at startup so a restart does not reset a watermark to 0 and re-fire events still in the lookback window.
    /// <para>#7295: a failed read is logged and thrown. An empty list means the table was read and holds no row.</para>
    /// </summary>
    public async Task<List<(int ServerId, string MetricName, int Watermark)>> LoadEdgeTriggerWatermarksAsync()
    {
        var result = new List<(int, string, int)>();
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return result;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            /* Count-based rows only (blocking/deadlock). The time-based failed-job rows live in the
               same table but set watermark_time (NULL here) and are loaded by
               LoadFailedJobWatermarksAsync, so they never bleed into the count seed. */
            command.CommandText = @"
SELECT server_id, metric_name, watermark
FROM config_edge_trigger_watermarks
WHERE watermark_time IS NULL";

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                result.Add((Convert.ToInt32(reader.GetValue(0)), reader.GetString(1), Convert.ToInt32(reader.GetValue(2))));
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("Alerts", $"Could not load edge-trigger watermarks: {ex.Message}", ex);
            throw;
        }
        return result;
    }

    /// <summary>
    /// Upserts one edge-trigger watermark (#1145). On-change only, so a low-frequency write that piggybacks on the
    /// alert-store write lock.
    /// </summary>
    public async Task SaveEdgeTriggerWatermarkAsync(int serverId, string metricName, int watermark)
    {
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            /* INSERT OR REPLACE upserts on the (server_id, metric_name) primary key —
               one stable row per server/metric, overwritten each time the watermark moves. */
            command.CommandText = @"
INSERT OR REPLACE INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, updated_at)
VALUES ($1, $2, $3, $4)";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = watermark });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });

            await command.ExecuteNonQueryAsync();
            _failures.Succeeded((serverId, nameof(SaveEdgeTriggerWatermarkAsync)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(SaveEdgeTriggerWatermarkAsync)), $"Could not persist edge-trigger watermark ({metricName}): {ex.Message}", ex);
        }
    }

    /// <summary>
    /// Loads the per-fingerprint occurrence accounting for one server/metric (#2216).
    /// <para>Returns EMPTY on failure, never a partial read, which would restart some fingerprints mid-incident and not others.</para>
    /// </summary>
    public async Task<List<(string DedupKey, long TotalOccurrences, int ObservedWindowCount, DateTime IncidentStartedUtc, DateTime LastObservedUtc)>>
        LoadIncidentOccurrencesAsync(int serverId, string metricName)
    {
        var result = new List<(string, long, int, DateTime, DateTime)>();
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return result;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT dedup_key, total_occurrences, observed_window_count, incident_started_at, last_observed_at
FROM config_incident_occurrences
WHERE server_id = $1
AND   metric_name = $2";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                result.Add((
                    reader.GetString(0),
                    Convert.ToInt64(reader.GetValue(1)),
                    Convert.ToInt32(reader.GetValue(2)),
                    Convert.ToDateTime(reader.GetValue(3)),
                    Convert.ToDateTime(reader.GetValue(4))));
            }
            _failures.Succeeded((serverId, nameof(LoadIncidentOccurrencesAsync)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(LoadIncidentOccurrencesAsync)), $"Could not load incident occurrences ({metricName}): {ex.Message}", ex);
            return new List<(string, long, int, DateTime, DateTime)>();
        }
        return result;
    }

    /// <summary>
    /// REPLACES the occurrence set for one server/metric (#2216). An empty list clears it (the falling edge).
    /// <para>A finished incident's row must go, or its next one continues under a stale start time. One transaction, so a
    /// crash leaves the old set whole.</para>
    /// <para>Upsert-then-prune, not delete-then-insert, so no key is deleted and re-inserted in one transaction.</para>
    /// </summary>
    public async Task SaveIncidentOccurrencesAsync(
        int serverId,
        string metricName,
        IReadOnlyList<(string DedupKey, long TotalOccurrences, int ObservedWindowCount, DateTime IncidentStartedUtc, DateTime LastObservedUtc)> states)
    {
        if (states == null) return;

        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();
            using var transaction = connection.BeginTransaction();

            foreach (var state in states)
            {
                using var upsert = connection.CreateCommand();
                upsert.Transaction = transaction;
                upsert.CommandText = @"
INSERT INTO config_incident_occurrences
    (server_id, metric_name, dedup_key, total_occurrences, observed_window_count, incident_started_at, last_observed_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (server_id, metric_name, dedup_key) DO UPDATE SET
    total_occurrences = EXCLUDED.total_occurrences,
    observed_window_count = EXCLUDED.observed_window_count,
    incident_started_at = EXCLUDED.incident_started_at,
    last_observed_at = EXCLUDED.last_observed_at";
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = state.DedupKey });
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = state.TotalOccurrences });
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = state.ObservedWindowCount });
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = state.IncidentStartedUtc });
                upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = state.LastObservedUtc });
                await upsert.ExecuteNonQueryAsync();
            }

            using (var prune = connection.CreateCommand())
            {
                prune.Transaction = transaction;
                /* Every fingerprint that is not in the new set; an empty set clears the whole metric. */
                prune.CommandText = @"
DELETE FROM config_incident_occurrences
WHERE server_id = $1
AND   metric_name = $2"
                    + (states.Count == 0
                        ? string.Empty
                        : " AND dedup_key NOT IN (" + string.Join(", ", states.Select((_, i) => "$" + (i + 3))) + ")");
                prune.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                prune.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
                foreach (var state in states)
                {
                    prune.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = state.DedupKey });
                }
                await prune.ExecuteNonQueryAsync();
            }

            transaction.Commit();
            _failures.Succeeded((serverId, nameof(SaveIncidentOccurrencesAsync)));
        }
        catch (Exception ex)
        {
            /* A dropped write costs accuracy on the NEXT delivery's total — the fingerprint reads as new and
               restarts, with a fresh start time saying so — never a missed or duplicated alert, which the
               gate has already decided by this point. */
            _failures.Failed("Alerts", (serverId, nameof(SaveIncidentOccurrencesAsync)), $"Could not persist incident occurrences ({metricName}): {ex.Message}", ex);
        }
    }

    /// <summary>
    /// #3282: loads one subject's persistence-gate record. Null when there is no row: the gate arms from zero.
    /// <para>#7295: a failed read is logged and thrown, since a seed read as "no row" would lose an open incident's
    /// <c>firing</c> bit and streak.</para>
    /// </summary>
    public async Task<(int Breaches, int Clears, bool Firing, DateTime? LastObservedSampleUtc)?>
        LoadAlertPersistenceAsync(int serverId, string metricName)
    {
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return null;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT consecutive_breaches, consecutive_clears, firing, last_observed_sample_at
FROM config_alert_persistence_state
WHERE server_id = $1
AND   metric_name = $2";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });

            using var reader = await command.ExecuteReaderAsync();
            var hasRow = await reader.ReadAsync();
            _failures.Succeeded((serverId, nameof(LoadAlertPersistenceAsync)));
            if (!hasRow)
            {
                return null;
            }

            return (
                Convert.ToInt32(reader.GetValue(0)),
                Convert.ToInt32(reader.GetValue(1)),
                Convert.ToBoolean(reader.GetValue(2)),
                reader.IsDBNull(3) ? (DateTime?)null : Convert.ToDateTime(reader.GetValue(3)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(LoadAlertPersistenceAsync)), $"Could not load the alert persistence gate ({metricName}): {ex.Message}", ex);
            throw;
        }
    }

    /// <summary>
    /// #3282: upserts one subject's persistence-gate record, naming every column (add new ones to both the column and SET lists).
    /// <para>Failures are absorbed: a dropped write costs the streak across a restart, never an alert.</para>
    /// </summary>
    public async Task SaveAlertPersistenceAsync(
        int serverId, string metricName, int breaches, int clears, bool firing, DateTime? lastObservedSampleUtc)
    {
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var upsert = connection.CreateCommand();
            upsert.CommandText = @"
INSERT INTO config_alert_persistence_state
    (server_id, metric_name, consecutive_breaches, consecutive_clears, firing, last_observed_sample_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (server_id, metric_name) DO UPDATE SET
    consecutive_breaches = EXCLUDED.consecutive_breaches,
    consecutive_clears = EXCLUDED.consecutive_clears,
    firing = EXCLUDED.firing,
    last_observed_sample_at = EXCLUDED.last_observed_sample_at,
    updated_at = EXCLUDED.updated_at";
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = metricName });
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = breaches });
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = clears });
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = firing });
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter
            {
                Value = lastObservedSampleUtc.HasValue ? lastObservedSampleUtc.Value : (object)DBNull.Value,
            });
            upsert.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });
            await upsert.ExecuteNonQueryAsync();
            _failures.Succeeded((serverId, nameof(SaveAlertPersistenceAsync)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(SaveAlertPersistenceAsync)), $"Could not persist the alert persistence gate ({metricName}): {ex.Message}", ex);
        }
    }

    /* The failed-Agent-job watermark shares the edge-trigger table: watermark_time holds the server-local failure end and
       the INTEGER watermark column the msdb history row id (0 = not known). One reserved metric_name row per server. */
    private const string FailedJobWatermarkMetric = "Failed Agent Job";

    /// <summary>
    /// Loads the failed-job watermarks (#1145) so a restart does not re-toast failures. The times are the server-local failure
    /// end, not UTC, to compare directly against <c>FailedJobInfo.FailureInstant</c>.
    /// <para>#7295: a failed read is logged and thrown. An empty list means the table holds no row.</para>
    /// </summary>
    public async Task<List<(int ServerId, FailedJobWatermark Watermark)>> LoadFailedJobWatermarksAsync()
    {
        var result = new List<(int, FailedJobWatermark)>();
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return result;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var readLock = duckDb.AcquireReadLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
SELECT server_id, watermark_time, watermark
FROM config_edge_trigger_watermarks
WHERE metric_name = $1
AND   watermark_time IS NOT NULL";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = FailedJobWatermarkMetric });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                result.Add((Convert.ToInt32(reader.GetValue(0)), new FailedJobWatermark(Convert.ToDateTime(reader.GetValue(1)), Convert.ToInt32(reader.GetValue(2)))));
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("Alerts", $"Could not load failed-job watermarks: {ex.Message}", ex);
            throw;
        }
        return result;
    }

    /// <summary>
    /// Upserts one failed-job watermark (<see cref="FailedJobWatermark"/>).
    /// On-change only (when a failed-job toast fires), a low-frequency write that piggybacks on the alert-store write
    /// lock, mirroring <see cref="SaveEdgeTriggerWatermarkAsync"/>.
    /// </summary>
    public async Task SaveFailedJobWatermarkAsync(int serverId, FailedJobWatermark watermark)
    {
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
INSERT OR REPLACE INTO config_edge_trigger_watermarks (server_id, metric_name, watermark, watermark_time, updated_at)
VALUES ($1, $2, $3, $4, $5)";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = FailedJobWatermarkMetric });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = watermark.InstanceId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = watermark.FailureEnd });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });

            await command.ExecuteNonQueryAsync();
            _failures.Succeeded((serverId, nameof(SaveFailedJobWatermarkAsync)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(SaveFailedJobWatermarkAsync)), $"Could not persist failed-job watermark: {ex.Message}", ex);
        }
    }

    /// <summary>
    /// #2203: stamps the alerted state onto the database's <c>config_database_state_expected</c> row (#2166).
    /// <para>UPDATE, never upsert: an INSERT would need <c>expected_state</c>, and only the alerted state is on hand, so a
    /// SUSPECT database would become its own baseline and never alert again.</para>
    /// </summary>
    public async Task SaveDatabaseStateAlertedAsync(int serverId, string databaseName, string effectiveState)
    {
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
UPDATE config_database_state_expected
SET last_alerted_state = $3,
    last_alerted_at = $4
WHERE server_id = $1
AND   database_name = $2";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = effectiveState });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });

            await command.ExecuteNonQueryAsync();
            _failures.Succeeded((serverId, nameof(SaveDatabaseStateAlertedAsync)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(SaveDatabaseStateAlertedAsync)), $"Could not record the alerted database state for {databaseName}: {ex.Message}", ex);
        }
    }

    /// <summary>
    /// #2203: forgets the alerted state when a database returns to its expected one, or a repeat episode is swallowed.
    /// <para>A failed clear costs a MISSED alert, so it is logged. <c>LocalDataService.GetDatabaseStateDeviationsAsync</c>'s
    /// sweep heals it either way.</para>
    /// </summary>
    public async Task ClearDatabaseStateAlertedAsync(int serverId, string databaseName)
    {
        try
        {
            var duckDb = _duckDb;
            if (duckDb == null)
            {
                var dbPath = App.DatabasePath;
                if (string.IsNullOrEmpty(dbPath)) return;
                duckDb = new DuckDbInitializer(dbPath);
            }

            using var writeLock = duckDb.AcquireWriteLock();
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync();

            using var command = connection.CreateCommand();
            command.CommandText = @"
UPDATE config_database_state_expected
SET last_alerted_state = NULL,
    last_alerted_at = NULL
WHERE server_id = $1
AND   database_name = $2";
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });

            await command.ExecuteNonQueryAsync();
            _failures.Succeeded((serverId, nameof(ClearDatabaseStateAlertedAsync)));
        }
        catch (Exception ex)
        {
            _failures.Failed("Alerts", (serverId, nameof(ClearDatabaseStateAlertedAsync)), $"Could not clear the alerted database state for {databaseName}: {ex.Message}", ex);
        }
    }
}
