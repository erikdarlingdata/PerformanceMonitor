/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Postgres-backed <see cref="IAlertHistoryStore"/> over the V3 <c>config_alert_log</c> table, ported query-for-query from Lite's
/// <c>DuckDbAlertHistoryStore</c> (same numeric display-text fallback parse, same cooldown-seed filters including the #1154 anchored
/// context_json LIKE on the #1140 dedup fingerprint). RecordAlertAsync is failure-isolated with an escalating log cadence so a down store
/// cannot spam the log every sweep, and the seed reads degrade to null. <c>alert_time</c> is stamped naive UTC at record time and tagged Utc on read.
/// </summary>
public sealed class PgAlertHistoryStore : IAlertHistoryStore, IDeliveredFireReader
{
    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;
    private readonly int _commandTimeoutSeconds;

    /* Failure tracking for louder logging — Lite's _consecutiveLogFailures cadence. */
    private int _consecutiveLogFailures;

    /// <summary><paramref name="commandTimeoutSeconds"/> is the deadline of every statement this store runs; the caller
    /// states it (the alert pass passes its own 10 s, <c>DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds</c>).</summary>
    public PgAlertHistoryStore(NpgsqlDataSource postgres, int commandTimeoutSeconds, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _commandTimeoutSeconds = commandTimeoutSeconds;
        _logger = logger;
    }

    private const string InsertSql = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)";

    /// <summary>#7076: <see cref="InsertSql"/> plus the V234 <c>alert_key</c>, for a row of a store-wide alert keyed by job or policy.
    /// Every other row keeps the statement it always had, so a store below V234 still records them.</summary>
    private const string InsertKeyedSql = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json, alert_key)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";

    /// <summary>#7076: <see cref="InsertResolutionSql"/> plus <c>alert_key</c>.</summary>
    private const string InsertResolutionKeyedSql = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json, resolution_sent_at, resolution_channels, resolution_outcome, alert_key)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)";

    /// <summary>#5825: <see cref="InsertSql"/> plus the three resolution columns (V187), for a resolution row whose send
    /// had an outcome.</summary>
    private const string InsertResolutionSql = @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json, resolution_sent_at, resolution_channels, resolution_outcome)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)";

    public async Task RecordAlertAsync(AlertHistoryRecord record)
    {
        if (record is null)
        {
            throw new ArgumentNullException(nameof(record));
        }

        /* Resolve the current_value/threshold_value doubles from the optional numerics, falling back
           to the display text (#1830: the old TrimEnd('%') parse failed on any decorated value and
           silently stored 0 for every High CPU row). Shared with Lite's DuckDbAlertHistoryStore
           rather than written out twice — see AlertValueParser.ResolveStoredValue for why that
           duplication was the drift risk #1881 turned on. */
        var currentValue = AlertValueParser.ResolveStoredValue(
            record.NumericCurrentValue, record.CurrentValueText);
        var thresholdValue = AlertValueParser.ResolveStoredValue(
            record.NumericThresholdValue, record.ThresholdValueText);

        /* Unparseable keys (the self-alert family) collapse to the server_id 0 bucket — a write-only
           bucket the cooldown seed below refuses to read (#3456). One shared mapping with that read, so
           the two halves cannot drift back into answering the identity question differently. */
        var serverId = AlertHistoryServerIdentity.StorageId(record.ServerId);

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, CancellationToken.None);
            /* #5825: a resolution that was sent, failed or muted also writes its three V187 columns. Every other row keeps
               the twelve-column insert it always had. */
            var resolution = record.ResolutionOutcome is not null;
            var keyed = record.AlertKey is not null && serverId == 0;
            using var command = new NpgsqlCommand(
                resolution ? (keyed ? InsertResolutionKeyedSql : InsertResolutionSql) : (keyed ? InsertKeyedSql : InsertSql), connection)
                { CommandTimeout = _commandTimeoutSeconds };

            /* #5632 Phase A: a stamped AlertTimeUtc is written as is, so the investigation link row that names this alert
               carries the same instant; otherwise the store's own clock, as before. */
            command.Parameters.AddWithValue(record.AlertTimeUtc is { } stamped
                ? DateTime.SpecifyKind(stamped, DateTimeKind.Unspecified)
                : NaiveUtcNow());
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(record.ServerName);
            command.Parameters.AddWithValue(record.MetricName);
            command.Parameters.AddWithValue(currentValue);
            command.Parameters.AddWithValue(thresholdValue);
            command.Parameters.AddWithValue(record.AlertSent);
            command.Parameters.AddWithValue(record.NotificationType);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = record.SendError is { } sendError ? PgCollectorRowWriter.StorableText(sendError) : DBNull.Value });
            command.Parameters.AddWithValue(record.Muted);
            /* #4348/#5320 Layer 0b: the alert text and its context are judged where they are written, because the
               source rows an alert was built from may predate the collection-time filter. Clean text is the same
               instance, so the stored row is unchanged. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DerivedStoreScrub.Text(record.DetailText) is { } detail ? PgCollectorRowWriter.StorableText(detail) : DBNull.Value });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)DerivedStoreScrub.Json(record.ContextJson) ?? DBNull.Value });
            if (resolution)
            {
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Timestamp,
                    Value = record.ResolutionSentAtUtc is { } sentAt ? DateTime.SpecifyKind(sentAt, DateTimeKind.Unspecified) : DBNull.Value,
                });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)record.ResolutionChannels ?? DBNull.Value });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = record.ResolutionOutcome! });
            }

            if (keyed)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = record.AlertKey! });
            }

            await command.ExecuteNonQueryAsync();

            if (_consecutiveLogFailures > 0)
            {
                _logger?.LogInformation("Alert logging recovered after {Failures} failure(s)", _consecutiveLogFailures);
            }
            _consecutiveLogFailures = 0;
        }
        catch (Exception ex)
        {
            _consecutiveLogFailures++;
            if (_consecutiveLogFailures <= 3)
            {
                _logger?.LogError("Failed to log alert ({Failures}x): {Message}", _consecutiveLogFailures, ex.Message);
            }
            else if (_consecutiveLogFailures % 50 == 0)
            {
                _logger?.LogError("Alert logging STILL broken: {Failures} failures. Last: {Message}", _consecutiveLogFailures, ex.Message);
            }
        }
    }

    /// <summary>
    /// Writes a custom-alert teardown resolution row (#3334) via the <c>SECURITY DEFINER</c>
    /// <c>config.record_custom_alert_resolution</c>: the viewer/mcp pool may not INSERT history. The owner-held function
    /// (EXECUTE to viewer/mcp) only writes a no-channel resolution row. Not failure-isolated: the caller
    /// (<c>CustomAlertEvaluator.WriteTeardownResolutionAsync</c>) wraps it, and swallowing would hide a missing grant or function.
    /// </summary>
    internal async Task RecordCustomAlertResolutionAsync(
        int serverId, string serverName, string metricName, string detailText, System.Threading.CancellationToken cancellationToken = default)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(
            "SELECT config.record_custom_alert_resolution($1, $2, $3, $4)", connection)
            { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = serverName });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = metricName });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = detailText });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
        /* A successful email send is logged with notification_type 'email'/'email+webhook' and a
           null send_error — exactly when Lite stamps the email cooldown (#981). */
        ReadMaxAlertTimeAsync(serverId, metricName, dedupKey, @"
AND   notification_type IN ('email', 'email+webhook')
AND   send_error IS NULL", "EmailAlert");

    public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
        /* 'webhook'/'email+webhook' types are only written on a successful post, so the type
           alone implies success; send_error tracks the EMAIL channel and is NOT filtered (#1145). */
        ReadMaxAlertTimeAsync(serverId, metricName, dedupKey, @"
AND   notification_type IN ('webhook', 'email+webhook')", "WebhookAlert");

    public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) =>
        /* The #2716 Tier-0 seed: any channel/result, muted or not, because those live cooldowns are stamped
           unconditionally (a muted alert still consumes its cooldown), so the seed and the stamp agree on
           "any result". #3916 moved the ANALYSIS seed off this read to GetLastDeliveredPageUtcAsync below —
           do not add alert_sent here. The #3712 digest exclusion stays: a digest row is not a page, and none
           of the Tier-0 rows carry that disposition, so it is inert for them. Spelled as a parameter rather
           than inlined so the constant the writer uses is the constant the reader excludes. */
        ReadMaxAlertTimeAsync(serverId, metricName, dedupKey, DigestExclusionFilter, logScope: "AnalysisNotify");

    public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) =>
        /* #3916: the analysis #2054 hold is earned by a delivery, so its restart seed reads only rows that
           reached someone (alert_sent true = email and/or webhook delivered). A row that reached no one —
           the month-old undelivered row that held one production story silent for 35 days — seeds nothing.
           The digest exclusion is redundant by construction (a digest row is never Sent) and kept so the
           exclusion stays one symbol and pinned. */
        ReadMaxAlertTimeAsync(serverId, metricName, dedupKey: null, DeliveredPageFilter, logScope: "AnalysisNotify");

    public Task<DateTime?> GetLastIncidentPageUtcAsync(string serverId, string metricName, string dedupKey) =>
        ReadMaxAlertTimeAsync(serverId, metricName, dedupKey, DeliveredPageFilter, logScope: "AnalysisNotify", countRowsWithoutIncident: true);

    /// <summary>
    /// #5715 part B: the tier of the newest fire row inside the window, null when a resolution row is as new or newer. See
    /// <see cref="IAlertHistoryStore.GetLastFiredTierAsync"/>. A failed read throws: the engine logs it and retries next sweep, and "could not
    /// read" must not look like "no history". alert_time is microsecond-precision naive UTC and the window bound is sent the same way.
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
    /// #7068: the newest fire row (inside the optional window, before the exclusive <paramref name="untilUtc"/>) that no resolution row
    /// closed. See <see cref="IAlertHistoryStore.GetOpenFireAsync"/>. A failed read throws. Answers from <see cref="GetStandingAsync"/>.
    /// </summary>
    public async Task<AlertHistoryFire?> GetOpenFireAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        (await GetStandingAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted)).NewestOpen();

    /// <summary>The most fire rows, and the most resolution rows, <see cref="GetStandingAsync"/> reads.</summary>
    public const int StandingRowCap = 1000;

    /// <summary>
    /// #7068: every fire row (newest first, at most <see cref="StandingRowCap"/>) and the resolution rows as new as the oldest of them. See
    /// <see cref="IAlertHistoryStore.GetStandingAsync"/>. A failed read throws, because "could not read" must not look like "no history".
    /// alert_time and the bounds are microsecond-precision naive UTC. Seeks <c>idx_config_alert_log_time</c> for both reads.
    /// </summary>
    public async Task<AlertHistoryStanding> GetStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true)
    {
        /* Same identity scope as GetLastEmailSentUtcAsync (#3456). */
        var sid = AlertHistoryServerIdentity.OpenFireScope(serverId, metricName);
        if (sid is null)
        {
            return AlertHistoryStanding.Empty;
        }

        return await ReadStandingAsync(sid.Value, null, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted);
    }

    /// <summary>
    /// #12592: <see cref="IAlertHistoryStore.GetStandingAcrossServersAsync"/>. <c>idx_config_alert_log_time</c> leads with
    /// <c>server_id</c>, so the servers the log holds are listed first, one index descent each (no skip scan before PostgreSQL 18),
    /// and both reads then seek the index for that list.
    /// </summary>
    public async Task<AlertHistoryStanding> GetStandingAcrossServersAsync(
        string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        await ReadStandingAsync(null, null, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted);

    /// <summary>
    /// #7076: <see cref="IAlertHistoryStore.GetKeyedStandingAsync"/> over the <c>server_id</c> 0 bucket, narrowed to one exact <c>alert_key</c>,
    /// because the bucket holds every store-wide key. A row written before V234 has a NULL key and never matches. A store below V234 has no
    /// column, so the read throws and the caller logs it.
    /// </summary>
    public async Task<AlertHistoryStanding> GetKeyedStandingAsync(
        string alertKey, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        string.IsNullOrEmpty(alertKey)
            ? AlertHistoryStanding.Empty
            : await ReadStandingAsync(0, alertKey, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted);

    /// <summary>
    /// <see cref="IAlertHistoryStore.GetOpenAlertKeysAsync"/> over the <c>server_id</c> 0 bucket (#14333). A key is open when no
    /// resolution row is as new as its newest fire row.
    /// </summary>
    public async Task<System.Collections.Generic.IReadOnlyList<string>> GetOpenAlertKeysAsync(
        string alertKeyPrefix, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime untilUtc)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, CancellationToken.None);
        using var command = new NpgsqlCommand(@"
SELECT fires.alert_key
FROM
(
    SELECT alert_key, max(alert_time) AS fired_at
    FROM config_alert_log
    WHERE server_id = 0
    AND   metric_name = $1
    AND   alert_time < $2
    AND   starts_with(alert_key, $3)"
            + AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter
            + AlertHistoryEscalationSeed.ExcludeDigestFilter + @"
    GROUP BY alert_key
) AS fires
WHERE NOT EXISTS
(
    SELECT 1
    FROM config_alert_log AS cleared
    WHERE cleared.server_id = 0
    AND   cleared.metric_name = ANY($4)
    AND   cleared.alert_key = fires.alert_key
    AND   cleared.alert_time >= fires.fired_at
)", connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.AddWithValue(metricName);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(untilUtc), DateTimeKind.Unspecified),
        });
        command.Parameters.AddWithValue(alertKeyPrefix);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = System.Linq.Enumerable.ToArray(resolutionMetricNames) });

        var keys = new System.Collections.Generic.List<string>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            keys.Add(reader.GetString(0));
        }

        return keys;
    }

    /// <summary>
    /// <see cref="IAlertHistoryStore.GetOpenAlertKeysAsync"/> over the <c>server_id</c> 0 bucket (#14333). A key is open when no
    /// resolution row is as new as its newest fire row.
    /// </summary>
    public async Task<System.Collections.Generic.IReadOnlyList<string>> GetOpenAlertKeysAsync(
        string alertKeyPrefix, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime untilUtc)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, CancellationToken.None);
        using var command = new NpgsqlCommand(@"
SELECT fires.alert_key
FROM
(
    SELECT alert_key, max(alert_time) AS fired_at
    FROM config_alert_log
    WHERE server_id = 0
    AND   metric_name = $1
    AND   alert_time < $2
    AND   starts_with(alert_key, $3)"
            + AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter
            + AlertHistoryEscalationSeed.ExcludeDigestFilter + @"
    GROUP BY alert_key
) AS fires
WHERE NOT EXISTS
(
    SELECT 1
    FROM config_alert_log AS cleared
    WHERE cleared.server_id = 0
    AND   cleared.metric_name = ANY($4)
    AND   cleared.alert_key = fires.alert_key
    AND   cleared.alert_time >= fires.fired_at
)", connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.AddWithValue(metricName);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(untilUtc), DateTimeKind.Unspecified),
        });
        command.Parameters.AddWithValue(alertKeyPrefix);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = System.Linq.Enumerable.ToArray(resolutionMetricNames) });

        var keys = new System.Collections.Generic.List<string>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            keys.Add(reader.GetString(0));
        }

        return keys;
    }

    private async Task<AlertHistoryStanding> ReadStandingAsync(
        int? sidValue, string? alertKey, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, CancellationToken.None);

        /* #12592: null reads every server the log holds. */
        var serverFilter = sidValue is null ? "server_id = ANY($1)" : "server_id = $1";
        object serverValue = sidValue is { } one ? one : await ReadLoggedServerIdsAsync(connection);

        var fires = new System.Collections.Generic.List<AlertHistoryFire>();
        using (var fireCommand = new NpgsqlCommand(@"
SELECT alert_time, current_value, context_json, detail_text
FROM config_alert_log
WHERE " + serverFilter + @"
AND   metric_name = $2
AND   alert_time >= COALESCE($3, '-infinity'::timestamp)
AND   alert_time < COALESCE($4, 'infinity'::timestamp)"
            + (alertKey is null ? "" : "\nAND   alert_key = $5")
            + AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter
            + AlertHistoryEscalationSeed.ExcludeDigestFilter
            + (countMuted ? "" : AlertHistoryEscalationSeed.ExcludeMutedFilter)
            + "\nORDER BY alert_time DESC\nLIMIT " + StandingRowCap.ToString(CultureInfo.InvariantCulture), connection) { CommandTimeout = _commandTimeoutSeconds })
        {
            fireCommand.Parameters.AddWithValue(serverValue);
            fireCommand.Parameters.AddWithValue(metricName);
            fireCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = sinceUtc is { } since
                ? DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(since), DateTimeKind.Unspecified) : DBNull.Value });
            /* #5715 round 1: exclusive, microsecond like the column; a row at or after the engine start is this process's own. */
            fireCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = untilUtc is { } until
                ? DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(until), DateTimeKind.Unspecified) : DBNull.Value });
            if (alertKey is not null)
            {
                fireCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = alertKey });
            }

            await using var reader = await fireCommand.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                fires.Add(new AlertHistoryFire(
                    DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                    reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3)));
            }
        }

        if (fires.Count == 0)
        {
            return AlertHistoryStanding.Empty;
        }

        var clears = new System.Collections.Generic.List<AlertHistoryClear>();
        using var clearCommand = new NpgsqlCommand(@"
SELECT alert_time, context_json, detail_text
FROM config_alert_log
WHERE " + serverFilter + @"
AND   metric_name = ANY($2)
AND   alert_time >= $3" + (alertKey is null ? "" : "\nAND   alert_key = $4") + @"
ORDER BY alert_time DESC
LIMIT " + StandingRowCap.ToString(CultureInfo.InvariantCulture), connection) { CommandTimeout = _commandTimeoutSeconds };
        clearCommand.Parameters.AddWithValue(serverValue);
        clearCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = System.Linq.Enumerable.ToArray(resolutionMetricNames) });
        clearCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(fires[^1].FireAtUtc, DateTimeKind.Unspecified) });
        if (alertKey is not null)
        {
            clearCommand.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = alertKey });
        }

        await using (var clearReader = await clearCommand.ExecuteReaderAsync())
        {
            while (await clearReader.ReadAsync())
            {
                clears.Add(new AlertHistoryClear(
                    DateTime.SpecifyKind(clearReader.GetDateTime(0), DateTimeKind.Utc),
                    clearReader.IsDBNull(1) ? null : clearReader.GetString(1),
                    clearReader.IsDBNull(2) ? null : clearReader.GetString(2)));
            }
        }

        /* A read that stopped at the cap holds only the newest clears: a fire older than the oldest of them may have been closed
           by a row left out. Those fires are not trusted as open (see FromCappedRead). */
        return AlertHistoryStanding.FromCappedRead(
            fires, clears, clears.Count >= StandingRowCap ? clears[^1].AtUtc : null);
    }

    /// <summary>#12592: the distinct <c>server_id</c> values in the alert log, by a loose scan of <c>idx_config_alert_log_time</c>.
    /// The log itself is the list, so a server since removed from the registry is still read.</summary>
    private async Task<int[]> ReadLoggedServerIdsAsync(NpgsqlConnection connection)
    {
        using var command = new NpgsqlCommand(@"
WITH RECURSIVE servers AS
(
    (SELECT server_id FROM config_alert_log ORDER BY server_id LIMIT 1)
    UNION ALL
    SELECT (SELECT n.server_id FROM config_alert_log AS n WHERE n.server_id > s.server_id ORDER BY n.server_id LIMIT 1)
    FROM servers AS s
    WHERE s.server_id IS NOT NULL
)
SELECT server_id FROM servers WHERE server_id IS NOT NULL", connection) { CommandTimeout = _commandTimeoutSeconds };

        var ids = new System.Collections.Generic.List<int>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids.ToArray();
    }

    /// <summary>#5825: the most delivered fire rows <see cref="GetOpenDeliveredFiresAsync"/> returns. An alert that
    /// repeats for days writes a row per send; the newest few name every channel the episode reached.</summary>
    public const int OpenDeliveredFireRowCap = 50;

    /// <summary>
    /// #5825: an open alert's delivered fire rows, so its clear can go where the fire went after a service restart emptied the deliverer's
    /// memory. "Open" is after the alert's last resolution row (stored under its title), under any title the alert closes with
    /// (<see cref="AlertClosingTitles.For"/>), so a cleared episode is never cleared twice. Delivered is <c>alert_sent</c>, not muted, not a
    /// digest. A resolution row that names a subject closes that subject's fires only (#13440).
    /// The first-fire time comes from every row in the episode, before the row cap. Seeks <c>idx_config_alert_log_time</c> for both halves.
    /// </summary>
    public async Task<DeliveredFireHistory?> GetOpenDeliveredFiresAsync(
        string serverKey, string metricName, string resolutionTitle, string? subject = null,
        DateTime? firedBeforeUtc = null, CancellationToken cancellationToken = default)
    {
        /* Same identity scope as the cooldown seeds (#3456): a key that is not a server id has no per-server rows. */
        var sid = AlertHistoryServerIdentity.SeedScope(serverKey);
        if (sid is null)
        {
            return null;
        }

        const string subjectMember = "\"" + PerformanceMonitor.Alerting.AlertResolutionRecords.ResolvesSubjectMember + "\":";
        const string firedMember = "\"" + PerformanceMonitor.Alerting.AlertResolutionRecords.FiredSubjectMember + "\":";
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, cancellationToken);
        using var command = new NpgsqlCommand(@"
SELECT alert_time, current_value, detail_text, context_json, MIN(alert_time) OVER () AS first_fired
FROM config_alert_log
WHERE server_id = $1
AND   metric_name = $2
AND   alert_sent
AND   NOT muted" + DigestExclusionFilter + (subject is null ? "" : "\nAND   (strpos(COALESCE(context_json, ''), $7) = 0 OR strpos(context_json, $8) > 0)")
            + (firedBeforeUtc is null ? "" : subject is null ? "\nAND   alert_time < $7" : "\nAND   alert_time < $9") + @"
AND   alert_time > COALESCE(
          (SELECT MAX(r.alert_time) FROM config_alert_log AS r WHERE r.server_id = $1 AND r.metric_name = ANY($3)
           AND (strpos(COALESCE(r.context_json, ''), $5) = 0 OR strpos(r.context_json, $6) > 0)),
          '-infinity'::timestamp)
ORDER BY alert_time DESC
LIMIT $4", connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.AddWithValue(sid.Value);
        command.Parameters.AddWithValue(metricName);
        command.Parameters.AddWithValue(AlertClosingTitles.For(metricName, resolutionTitle));
        command.Parameters.AddWithValue(OpenDeliveredFireRowCap);
        command.Parameters.AddWithValue(subjectMember);
        /* A clear with no subject is closed only by rows that name none: no stored value follows the member as a bare null. */
        var subjectJson = System.Text.Json.JsonSerializer.Serialize(subject);
        command.Parameters.AddWithValue(subjectMember + subjectJson);
        if (subject is not null)
        {
            /* A fire row with no subject was written by a version that stored none, and any subject's clear takes it. */
            command.Parameters.AddWithValue(firedMember);
            command.Parameters.AddWithValue(firedMember + subjectJson);
        }

        if (firedBeforeUtc is { } before)
        {
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(before, DateTimeKind.Unspecified),
            });
        }

        var rows = new System.Collections.Generic.List<DeliveredFireRow>();
        DateTime? firstFired = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new DeliveredFireRow(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                reader.IsDBNull(1) ? null : reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3)));
            firstFired ??= DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc);
        }

        return firstFired is { } first ? new DeliveredFireHistory(first, rows) : null;
    }

    /// <summary>
    /// #7084 part 4: the newest engine alert still open on a server, for an analysis finding that would page. One of the
    /// <see cref="OpenEngineAlerts.Families"/>' metrics with a delivered fire (<c>alert_sent</c>, not muted, not a digest) in the
    /// <see cref="OpenEngineAlerts.Window"/> before <paramref name="nowUtc"/> and no resolution row after it. Null for none, and for a key
    /// that is not a server id. A failed read throws, so the caller pages: "could not read" must not look like "an alert is open".
    /// </summary>
    public async Task<AlertAttachedToDto?> FindOpenEngineAlertAsync(string serverId, DateTime nowUtc)
    {
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null)
        {
            return null;
        }

        var since = DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(nowUtc - OpenEngineAlerts.Window), DateTimeKind.Unspecified);
        var until = DateTime.SpecifyKind(AlertHistoryEscalationSeed.TruncateToMicroseconds(nowUtc), DateTimeKind.Unspecified);
        AlertAttachedToDto? newest = null;
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, CancellationToken.None);
        foreach (var (metric, resolutionTitle) in OpenEngineAlerts.Families)
        {
            using var command = new NpgsqlCommand(@"
SELECT MAX(f.alert_time)
FROM config_alert_log AS f
WHERE f.server_id = $1
AND   f.metric_name = $2
AND   f.alert_sent
AND   NOT f.muted
AND   f.notification_type <> '" + AlertDelivery.ChannelDigest + @"'
AND   f.alert_time > $3
AND   f.alert_time <= $4
AND   NOT EXISTS (SELECT 1 FROM config_alert_log AS r
                  WHERE r.server_id = f.server_id AND r.metric_name = $5 AND r.alert_time > f.alert_time)", connection) { CommandTimeout = _commandTimeoutSeconds };
            command.Parameters.AddWithValue(sid.Value);
            command.Parameters.AddWithValue(metric);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = since });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = until });
            command.Parameters.AddWithValue(resolutionTitle);
            var result = await command.ExecuteScalarAsync();
            if (result is DateTime at)
            {
                var utc = DateTime.SpecifyKind(at, DateTimeKind.Utc);
                if (newest is null || utc > newest.AlertTimeUtc)
                {
                    newest = new AlertAttachedToDto(metric, utc);
                }
            }
        }

        return newest;
    }

    /// <summary>The #3712 seed exclusion, as SQL text. Spelled through <see cref="AlertDelivery.ChannelDigest"/> so the writer's value and
    /// the reader's exclusion are one symbol. <c>internal</c> so the test can pin that.</summary>
    internal const string DigestExclusionFilter = "\nAND   notification_type <> '" + AlertDelivery.ChannelDigest + "'";

    /// <summary>The #3916 delivered-page predicate: a delivered row, with the #3712 digest exclusion
    /// composed from its one symbol. <c>internal</c> so the test can pin its shape.</summary>
    internal const string DeliveredPageFilter = "\nAND   alert_sent" + DigestExclusionFilter;

    private async Task<DateTime?> ReadMaxAlertTimeAsync(
        string serverId, string metricName, string? dedupKey, string extraFilter, string logScope, bool countRowsWithoutIncident = false)
    {
        /* #3456: a key that is not an integer has no per-key rows to read — the write side collapses
           every such key into the server_id 0 bucket, so the old parse-to-0 fallback answered this key's
           question with MAX(alert_time) over EVERY collapsed key's rows: the fleet-wide last send of the
           metric, which is how one server's delivery came to throttle its siblings' first notices. No
           answer (null = no seed = first notice) is the correct one, and it fails toward posting. The
           invariant and the literal-0 exclusion live on AlertHistoryServerIdentity.SeedScope. */
        var sid = AlertHistoryServerIdentity.SeedScope(serverId);
        if (sid is null)
        {
            return null;
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertDelivery, CancellationToken.None);
            using var command = new NpgsqlCommand(@"
SELECT MAX(alert_time)
FROM config_alert_log
WHERE server_id = $1
AND   metric_name = $2" + extraFilter
                /* #1154: the per-fingerprint filter — Lite's anchored LIKE on the serialized
                   "DedupKey":"<value>" property. #2716 added a caller whose dedupKey is a raw,
                   human-readable name rather than a hash, so the pattern is built (and any LIKE/JSON
                   special characters escaped) by AlertContextSerializer.BuildDedupKeyLikePattern
                   rather than hand-concatenated here — see its doc comment for why. NULL context_json
                   rows fail the match, unless the caller counts rows that carry no incident (#13710). */
                + (dedupKey is null ? ""
                    : countRowsWithoutIncident
                        ? "\nAND   (context_json IS NULL OR context_json LIKE $3 OR context_json NOT LIKE '" + AlertContextSerializer.AnyDedupKeyLikePattern + "')"
                        : "\nAND   context_json LIKE $3"), connection) { CommandTimeout = _commandTimeoutSeconds };
            command.Parameters.AddWithValue(sid.Value);
            command.Parameters.AddWithValue(metricName);
            if (dedupKey is not null)
            {
                command.Parameters.AddWithValue(AlertContextSerializer.BuildDedupKeyLikePattern(dedupKey));
            }

            var result = await command.ExecuteScalarAsync();
            if (result == null || result == DBNull.Value)
            {
                return null;
            }

            /* alert_time is written as naive UTC; tag it UTC so the kind is explicit. */
            return DateTime.SpecifyKind(Convert.ToDateTime(result, CultureInfo.InvariantCulture), DateTimeKind.Utc);
        }
        catch (Exception ex)
        {
            _logger?.LogError("{Scope}: could not read persisted alert cooldown: {Message}", logScope, ex.Message);
            return null;
        }
    }

    /// <summary>Naive-UTC now, Kind-Unspecified — the product's PG timestamp discipline.</summary>
    private static DateTime NaiveUtcNow() =>
        DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
}
