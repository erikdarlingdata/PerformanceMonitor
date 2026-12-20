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
    /// #12187: the <c>error</c> family of <c>pg_log_events</c> sorted into the five exhaustion classes, one row per class: the events in the
    /// window (counted once each by <c>raw_line_hash</c>, the corruption read's window test), the first and last <c>occurred_at</c>, how many
    /// were matched on their English message because no SQLSTATE was stored, for 53300 how many were a role or database CONNECTION LIMIT
    /// (<c>too many connections for role/database</c>) and how many the server-wide slots (<c>too many clients</c>, <c>remaining connection
    /// slots</c>), and, for 28P01, the most events inside any one minute (a RANGE frame over the event times, so the minute slides, and the
    /// minute is half open: an event exactly 60 seconds before the newest does not count, so second-precision times span at most 60 s). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    ///
    /// <para><b>The SQLSTATE decides when the row has one.</b> A row with a SQLSTATE is matched on the code alone, so a message in any
    /// <c>lc_messages</c> counts. Only a row with NO SQLSTATE (stderr without <c>%e</c> and without <c>log_error_verbosity = verbose</c>)
    /// falls back to the English wording. <c>could not fork</c> is the exception: the postmaster writes it at LOG, whose code is 00000, so
    /// the text is the only signal and every such row counts as text-matched.</para>
    /// </summary>
    public const string PgTargetLogExhaustionSql = @"
WITH in_window AS (
    SELECT DISTINCT ON (e.raw_line_hash)
        e.occurred_at,
        e.sqlstate,
        e.message
    FROM pg_log_events AS e
    WHERE e.server_id = $1
    AND   e.occurred_at > $2
    AND   e.occurred_at <= $3
    AND   e.collection_time >= $2
    AND   e.family = 'error'
    AND   e.raw_line_hash IS NOT NULL
    ORDER BY e.raw_line_hash, e.collection_time
),
classified AS (
    SELECT
        w.occurred_at,
        w.message,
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
                          AND (c.message LIKE 'sorry, too many clients already%' OR c.message LIKE 'remaining connection slots are reserved%')) AS bigint) AS server_wide_events
FROM classified AS c
WHERE c.class IS NOT NULL
GROUP BY c.class";

    /// <summary>
    /// #12187: what the window's log can say about its own language: how many rows of any family it holds (the log is being read), and how many
    /// <c>error</c> rows carry no SQLSTATE (those can only be matched on English text), and how many carry one (a window with none cannot be
    /// read in a non-English log: stderr translates the severity word the log reader keys on, so such rows may not be stored at all). <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window.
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
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('lc_messages', 'temp_file_limit', 'work_mem', 'hash_mem_multiplier', 'maintenance_work_mem', 'max_connections', 'superuser_reserved_connections', 'reserved_connections')";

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
    /// #12187: <c>PG_LOG_DISK_FULL</c>, <c>PG_LOG_OUT_OF_MEMORY</c>, <c>PG_LOG_TOO_MANY_CONNECTIONS</c>, <c>PG_LOG_FORK_FAILED</c> and
    /// <c>PG_LOG_AUTH_BURST</c> from <see cref="PgTargetLogExhaustionSql"/>: one fact per class that has an event in the window (the 28P01 class
    /// only at a burst of <see cref="PgTargetScorer.LogAuthBurstPerMinute"/> in one minute), the count as <see cref="Fact.Value"/>, the first and
    /// last time seen as Unix seconds. No event, no fact.
    ///
    /// <para><b>Unmeasured, with the reason.</b> A class with no event, whose match could only be the English text (the window's error rows
    /// carry no SQLSTATE or none of them carries one, or the class is <c>could not fork</c>, which has none), on a server whose <c>lc_messages</c> snapshot is not English,
    /// is emitted as <c>unavailable</c> = 1 with <c>reason_lc_messages</c> = 1: the log may hold such an event in a language the match does
    /// not read. A server whose snapshot has no <c>lc_messages</c> is treated as English: nothing says otherwise.</para>
    ///
    /// <para>Client addresses are not stored on the error family (the table has no host column), so the 28P01 fact carries
    /// <c>client_addresses_stored</c> = 0 and the advice sends the reader to the log's own <c>%h</c>.</para>
    /// </summary>
    private async Task AddLogExhaustionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        var rows = new Dictionary<string, (long Events, DateTime? First, DateTime? Last, long TextMatched, long MaxPerMinute, long Scoped, long ServerWide)>();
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
                        ToInt64(reader.GetValue(7)));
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
                /* Only a class that could ONLY be matched on English text, in a window whose log is being read, can be unmeasured. The 28P01
                   burst is judged the same way: a count of zero in a language the match does not read says nothing. A window with no error row
                   that carries a SQLSTATE has nothing the code could have matched: on a non-English server stderr translates the severity word
                   (FEHLER for ERROR) that the log reader keys on, so such rows are not stored at all and no row is left without a state to
                   say so (#12187). */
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

            if (key == PgTargetFactKeys.PgLogAuthBurst)
            {
                fact.Metadata[PgTargetScorer.LogAuthMaxPerMinuteKey] = row.MaxPerMinute;
                fact.Metadata["client_addresses_stored"] = 0;
            }

            foreach (var (metaKey, settingName) in new[]
            {
                (PgTargetScorer.LogSettingTempFileLimitKbKey, "temp_file_limit"),
                (PgTargetScorer.LogSettingWorkMemKbKey, "work_mem"),
                (PgTargetScorer.LogSettingHashMemMultiplierKey, "hash_mem_multiplier"),
                (PgTargetScorer.LogSettingMaintenanceWorkMemKbKey, "maintenance_work_mem"),
                (PgTargetScorer.LogSettingMaxConnectionsKey, "max_connections"),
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
