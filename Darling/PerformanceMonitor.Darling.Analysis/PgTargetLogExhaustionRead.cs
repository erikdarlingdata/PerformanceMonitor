/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12187: the <c>error</c> family of <c>pg_log_events</c> by exhaustion class, one row per class: window events (counted
    /// once by <c>raw_line_hash</c>), first and last <c>occurred_at</c>, how many matched on English text, the role or database
    /// CONNECTION LIMIT versus server-wide split of 53300, and for 28P01 the most events in one minute (half-open RANGE frame:
    /// exactly 60 seconds before the newest does not count). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// <para>The SQLSTATE decides when the row has one, so any <c>lc_messages</c> counts. Only a row without one (stderr with
    /// neither <c>%e</c> nor verbose errors) falls back to English wording. <c>could not fork</c> is logged at LOG with code
    /// 00000, so text is the only signal.</para>
    /// </summary>
    public const string PgTargetLogExhaustionSql = @"
WITH in_window AS (
    SELECT DISTINCT ON (e.raw_line_hash)
        e.occurred_at,
        e.sqlstate,
        e.message,
        e.client_address
    FROM pg_log_events AS e
    WHERE e.server_id = $1
    AND   e.occurred_at > $2
    AND   e.occurred_at <= $3
    AND   e.collection_time >= $2
    AND   e.family = 'error'
    AND   e.raw_line_hash IS NOT NULL
    ORDER BY e.raw_line_hash, (e.client_address IS NULL), e.collection_time
),
classified AS (
    SELECT
        w.occurred_at,
        w.message,
        w.client_address,
        (w.sqlstate IS NULL OR w.message LIKE 'could not fork%') AS by_text,
        CASE
            WHEN w.message LIKE 'could not fork%' THEN 'fork_failed'
            WHEN w.sqlstate = '53100'
              OR (w.sqlstate IS NULL AND w.message ILIKE '%No space left on device%') THEN 'disk_full'
            WHEN w.sqlstate = '53200'
              OR (w.sqlstate IS NULL AND (w.message LIKE 'out of memory%' OR w.message LIKE 'out of shared memory%')) THEN 'out_of_memory'
            WHEN w.sqlstate = '53300'
              OR (w.sqlstate IS NULL AND (w.message LIKE 'sorry, too many clients already%'
                                          OR w.message LIKE 'remaining connection slots are reserved%'
                                          OR w.message LIKE 'too many connections for %')) THEN 'too_many_connections'
            WHEN w.sqlstate = '28P01'
              OR (w.sqlstate IS NULL AND w.message LIKE 'password authentication failed%') THEN 'auth'
        END AS class
    FROM in_window AS w
),
auth_minutes AS (
    /* 59.999999 s, not 1 minute: the frame is closed at both ends, and a minute that keeps both would span 61 s of second-precision times (#12187). */
    SELECT count(*) OVER (ORDER BY c.occurred_at RANGE BETWEEN INTERVAL '59.999999 seconds' PRECEDING AND CURRENT ROW) AS n
    FROM classified AS c
    WHERE c.class = 'auth'
)
SELECT
    c.class,
    CAST(count(*) AS bigint)                                AS events,
    min(c.occurred_at)                                      AS first_at,
    max(c.occurred_at)                                      AS last_at,
    CAST(count(*) FILTER (WHERE c.by_text) AS bigint)       AS text_matched,
    CASE WHEN c.class = 'auth' THEN (SELECT max(n) FROM auth_minutes) END AS max_per_minute,
    CAST(count(*) FILTER (WHERE c.class = 'too_many_connections' AND c.message LIKE 'too many connections for %') AS bigint) AS scoped_events,
    CAST(count(*) FILTER (WHERE c.class = 'too_many_connections'
                          AND (c.message LIKE 'sorry, too many clients already%' OR c.message LIKE 'remaining connection slots are reserved%')) AS bigint) AS server_wide_events,
    CAST(count(*) FILTER (WHERE c.class = 'out_of_memory' AND c.message LIKE 'out of shared memory%') AS bigint) AS shared_memory_events,
    CAST(count(*) FILTER (WHERE c.class = 'out_of_memory' AND c.message LIKE 'out of memory%') AS bigint) AS backend_memory_events,
    CAST(count(c.client_address) AS bigint)                 AS events_with_address,
    CAST(count(DISTINCT c.client_address) AS bigint)        AS addresses
FROM classified AS c
WHERE c.class IS NOT NULL
GROUP BY c.class";

    /// <summary>
    /// #12187: what the window's log can say about its own language: rows of any family (the log is being read), <c>error</c> rows
    /// with no SQLSTATE (matchable only on English text), and <c>error</c> rows with one. A window with none cannot be read in a
    /// non-English log, because stderr translates the severity word the log reader keys on and such rows may not be stored.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window.
    /// </summary>
    public const string PgTargetLogExhaustionShapeSql = @"
SELECT
    CAST(count(*) AS bigint) AS log_rows,
    CAST(count(*) FILTER (WHERE e.family = 'error' AND e.sqlstate IS NULL) AS bigint) AS error_rows_without_state,
    CAST(count(*) FILTER (WHERE e.family = 'error' AND e.sqlstate IS NOT NULL) AS bigint) AS error_rows_with_state
FROM pg_log_events AS e
WHERE e.server_id = $1
AND   e.occurred_at > $2
AND   e.occurred_at <= $3
AND   e.collection_time >= $2";

    /// <summary>The snapshot's current values of the settings the exhaustion advice names and <c>lc_messages</c>; same read as the blocking family's settings. <c>$1</c> server_id, <c>$2</c> window end, <c>$3</c> lower bound.</summary>
    public const string PgTargetLogExhaustionSettingsSql = @"
SELECT
    c.name,
    c.setting,
    c.unit
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   coalesce(c.source, '') NOT IN ('user', 'database', 'database user')
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('lc_messages', 'temp_file_limit', 'work_mem', 'hash_mem_multiplier', 'maintenance_work_mem', 'max_connections', 'max_locks_per_transaction', 'superuser_reserved_connections', 'reserved_connections')";

    /// <summary>The class names the SQL returns, mapped to the fact key each one scores under.</summary>
    private static readonly (string Class, string Key)[] s_logExhaustionClasses =
    [
        ("disk_full", PgTargetFactKeys.PgLogDiskFull),
        ("out_of_memory", PgTargetFactKeys.PgLogOutOfMemory),
        ("too_many_connections", PgTargetFactKeys.PgLogTooManyConnections),
        ("fork_failed", PgTargetFactKeys.PgLogForkFailed),
        ("auth", PgTargetFactKeys.PgLogAuthBurst),
    ];

    /// <summary>True when an <c>lc_messages</c> value names English: <c>en_US.UTF-8</c>, <c>English_United States.1252</c>, <c>C</c>, <c>POSIX</c>, empty.</summary>
    internal static bool IsEnglishLocale(string? lcMessages)
    {
        if (string.IsNullOrWhiteSpace(lcMessages)) return true;
        var v = lcMessages.Trim();
        return v.StartsWith("en", StringComparison.OrdinalIgnoreCase)
            || v.Equals("C", StringComparison.OrdinalIgnoreCase)
            || v.StartsWith("C.", StringComparison.OrdinalIgnoreCase)
            || v.Equals("POSIX", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// #12187: the <c>PG_LOG_*</c> exhaustion facts from <see cref="PgTargetLogExhaustionSql"/>, one per class with an event in
    /// the window (28P01 only at <see cref="PgTargetScorer.LogAuthBurstPerMinute"/> in one minute). The count is
    /// <see cref="Fact.Value"/>, first and last time are Unix seconds.
    /// <para>On a server whose <c>lc_messages</c> is not English (no snapshot counts as English), a class with no event that only
    /// English text could have matched is emitted with <c>unavailable</c> = 1 and <c>reason_lc_messages</c> = 1.</para>
    /// <para>The 28P01 fact carries how many logins have a stored client address and how many addresses they came from. With none,
    /// the advice points to the log's <c>%h</c>.</para>
    /// </summary>
    private async Task AddLogExhaustionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        var rows = new Dictionary<string, (long Events, DateTime? First, DateTime? Last, long TextMatched, long MaxPerMinute, long Scoped, long ServerWide, long SharedMemory, long BackendMemory, long WithAddress, long Addresses)>();
        long logRows = 0, errorRowsWithoutState = 0, errorRowsWithState = 0;
        string? lcMessages = null;
        var settings = new Dictionary<string, double>();

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using (var cmd = new NpgsqlCommand(PgTargetLogExhaustionSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    rows[reader.GetString(0)] = (
                        ToInt64(reader.GetValue(1)),
                        reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                        reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                        ToInt64(reader.GetValue(4)),
                        reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5)),
                        ToInt64(reader.GetValue(6)),
                        ToInt64(reader.GetValue(7)),
                        ToInt64(reader.GetValue(8)),
                        ToInt64(reader.GetValue(9)),
                        ToInt64(reader.GetValue(10)),
                        ToInt64(reader.GetValue(11)));
                }
            }

            {
                using var shape = new NpgsqlCommand(PgTargetLogExhaustionShapeSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                shape.Parameters.AddWithValue(context.ServerId);
                shape.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                shape.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                using var shapeReader = await shape.ExecuteReaderAsync(context.CancellationToken);
                if (await shapeReader.ReadAsync(context.CancellationToken))
                {
                    logRows = ToInt64(shapeReader.GetValue(0));
                    errorRowsWithoutState = ToInt64(shapeReader.GetValue(1));
                    errorRowsWithState = ToInt64(shapeReader.GetValue(2));
                }
            }

            if (logRows > 0)
            {
                foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
                {
                    using var cmd = new NpgsqlCommand(PgTargetLogExhaustionSettingsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                    cmd.Parameters.AddWithValue(context.ServerId);
                    cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                    cmd.Parameters.AddWithValue(lowerBound);

                    var found = false;
                    using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                    while (await reader.ReadAsync(context.CancellationToken))
                    {
                        found = true;
                        var name = reader.GetString(0);
                        var setting = reader.IsDBNull(1) ? null : reader.GetString(1);
                        if (name == "lc_messages") { lcMessages = setting; continue; }
                        if (setting is not null
                            && double.TryParse(setting, NumberStyles.Float, CultureInfo.InvariantCulture, out var number))
                        {
                            settings[name] = number;
                        }
                    }

                    if (found) break;
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
            return;
        }

        var english = IsEnglishLocale(lcMessages);
        var windowEnd = AsNaive(context.TimeRangeEnd);

        foreach (var (className, key) in s_logExhaustionClasses)
        {
            var has = rows.TryGetValue(className, out var row);
            if (has && key == PgTargetFactKeys.PgLogAuthBurst && row.MaxPerMinute < PgTargetScorer.LogAuthBurstPerMinute)
                has = false;

            if (!has)
            {
                /* Only a class matchable on English text alone, in a window whose log is being read, can be unmeasured. The 28P01
                   burst is judged the same way. A window with no error row carrying a SQLSTATE has nothing the code could have
                   matched: on a non-English server stderr translates the severity word the log reader keys on (FEHLER for ERROR),
                   so such rows are not stored and none is left without a state to say so (#12187). */
                var textOnly = className == "fork_failed" ? logRows > 0 : errorRowsWithoutState > 0 || errorRowsWithState == 0;
                if (english || !textOnly || rows.ContainsKey(className))
                    continue;

                facts.Add(new Fact
                {
                    Source = PgTargetSources.DatabaseSource,
                    Key = key,
                    Value = 0,
                    ServerId = context.ServerId,
                    Metadata =
                    {
                        ["unavailable"] = 1,
                        ["reason_lc_messages"] = 1,
                        ["window_hours"] = (context.TimeRangeEnd - context.TimeRangeStart).TotalHours,
                    },
                });
                continue;
            }

            var fact = new Fact
            {
                Source = PgTargetSources.DatabaseSource,
                Key = key,
                Value = row.Events,
                ServerId = context.ServerId,
                Metadata =
                {
                    ["window_hours"] = (context.TimeRangeEnd - context.TimeRangeStart).TotalHours,
                    ["text_matched"] = row.TextMatched,
                    ["first_seen_age_s"] = row.First is { } f ? Math.Max(0, (windowEnd - AsNaive(f)).TotalSeconds) : 0,
                    ["last_seen_age_s"] = row.Last is { } l ? Math.Max(0, (windowEnd - AsNaive(l)).TotalSeconds) : 0,
                },
            };
            if (row.First is { } first) fact.Metadata["first_seen_unix"] = new DateTimeOffset(DateTime.SpecifyKind(first, DateTimeKind.Utc)).ToUnixTimeSeconds();
            if (row.Last is { } last) fact.Metadata["last_seen_unix"] = new DateTimeOffset(DateTime.SpecifyKind(last, DateTimeKind.Utc)).ToUnixTimeSeconds();
            if (!english) fact.Metadata["lc_messages_not_english"] = 1;

            /* #12187: 53300 is raised by the server-wide slots AND by a role or database CONNECTION LIMIT, and only the message tells them apart. */
            if (key == PgTargetFactKeys.PgLogTooManyConnections)
            {
                fact.Metadata["scoped_events"] = row.Scoped;
                fact.Metadata["server_wide_events"] = row.ServerWide;
            }

            /* #13464: 53200 is a full shared lock table AND a backend that got no memory. The HINT is not stored, so the message tells them apart. */
            if (key == PgTargetFactKeys.PgLogOutOfMemory)
            {
                fact.Metadata[PgTargetScorer.LogSharedMemoryEventsKey] = row.SharedMemory;
                fact.Metadata[PgTargetScorer.LogBackendMemoryEventsKey] = row.BackendMemory;
            }

            if (key == PgTargetFactKeys.PgLogAuthBurst)
            {
                fact.Metadata[PgTargetScorer.LogAuthMaxPerMinuteKey] = row.MaxPerMinute;
                fact.Metadata[PgTargetScorer.LogAuthWithAddressKey] = row.WithAddress;
                fact.Metadata[PgTargetScorer.LogAuthAddressesKey] = row.Addresses;
            }

            foreach (var (metaKey, settingName) in new[]
            {
                (PgTargetScorer.LogSettingTempFileLimitKbKey, "temp_file_limit"),
                (PgTargetScorer.LogSettingWorkMemKbKey, "work_mem"),
                (PgTargetScorer.LogSettingHashMemMultiplierKey, "hash_mem_multiplier"),
                (PgTargetScorer.LogSettingMaintenanceWorkMemKbKey, "maintenance_work_mem"),
                (PgTargetScorer.LogSettingMaxConnectionsKey, "max_connections"),
                (PgTargetScorer.LogSettingMaxLocksPerTransactionKey, "max_locks_per_transaction"),
                (PgTargetScorer.LogSettingReservedConnectionsKey, "superuser_reserved_connections"),
                (PgTargetScorer.LogSettingReservedConnectionsPg16Key, "reserved_connections"),
            })
            {
                if (settings.TryGetValue(settingName, out var value)) fact.Metadata[metaKey] = value;
            }

            facts.Add(fact);
        }
    }
}
