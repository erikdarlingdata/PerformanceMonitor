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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_wait_sampling</c>, wait events attributed to the query that waited (#2603).
/// <para>The profile is stored cumulative, so the newest reading in the window is differenced against the oldest.</para>
/// <para>A counter that goes backwards is a reset (<c>pg_wait_sampling_reset_profile()</c> or a restart): the newest value
/// is used whole and <c>counter_reset</c> says so, since clamping at zero would report no waits.</para>
/// </summary>
public static class DarlingPgWaitSamplingReader
{
    /// <param name="EventType">Wait class. <c>CPU</c> means the backend was NOT waiting.</param>
    /// <param name="QueryId">Joins <c>pg_statement_stats.queryid</c>. Zero is a wait with no statement (a background process).
    /// NULL (#6836) means the target reports no query id (the service sampler on PostgreSQL 10 to 13): not reported, never
    /// zero, joins nothing.</param>
    /// <param name="QueryText">Statement text from <c>collect.pg_statement_text</c> (#7428). Null until the hourly capture
    /// reaches the id, and for id 0 or null. Never empty.</param>
    /// <param name="SampleCount">Samples observed IN THE WINDOW, already differenced.</param>
    /// <param name="EstimatedWaitMs"><c>SampleCount × profile_period_ms</c>, an estimate from sampling, not a measured duration.
    /// <para>It is wait time observed, not per interval (#3691). The service sampler watches only part of each cycle, so a
    /// rate must divide by <c>pg_wait_sampling.sampled_ms</c> summed between the window's endpoints, treating NULL (the
    /// extension, or a row older than V133) as the whole interval. This reader does not do that.</para></param>
    /// <param name="BackendCount">#12245, #12269: on the service sampler, the peak in one capture among captures the row counts
    /// (not the one differenced from, and only those since a reset). On the extension, the figure at the newest row.</param>
    /// <param name="CounterReset">True when the profile reset inside the window, so the figure covers only the time since.</param>
    public sealed record PgWaitSamplingRow(
        string? EventType,
        string? Event,
        long? QueryId,
        long SampleCount,
        long EstimatedWaitMs,
        int BackendCount,
        bool CounterReset,
        DateTime CaptureTime,
        string? QueryText = null)
    {
        /// <summary>The row keeps its counts and has no share: it is not in <c>WindowTotalSamples</c>.</summary>
        public bool IsIdleExtensionWait => PgIdleWaits.IsIdleExtensionWait(EventType, Event);
    }

    /// <summary>
    /// One page of sampled waits plus the denominator their shares are taken over (#3541 A7).
    /// <para><c>WindowTotalSamples</c> is the differenced sample count of EVERY (event type, event, query) series in the window but the idle
    /// Extension / Extension wait (<see cref="PgIdleWaits"/>), not of the rows on the page. It is a window aggregate over the joined result before <c>LIMIT</c>, and lives on the page because a per-row copy
    /// would invite a reader to sum it.</para>
    /// </summary>
    public sealed record PgWaitSamplingPage(List<PgWaitSamplingRow> Rows, long WindowTotalSamples);

    /* #12055, #12233: where the window's readings start, and what a series with no row there is differenced from. Shared by this read and
       StatementWaitsSql, so the two tools cannot disagree about a series.

       The profile is cumulative and the read differences each series against the value it held at K1, the server's first collection in the window
       (first_at, found over ALL its rows, never over the rows a caller filters to). key_count is the keys K1 holds and sampler_capture is true when
       any of them came from the service sampler (sampled_ms is not NULL). One left join reads K1's rows once for both, and a window with no row
       still yields one row: first_at NULL, key_count 0, sampler_capture false.

       An extension-arm K1 holds every key the profile had, up to 500, so a series with no row at K1 was not in the profile then, whatever rows it has
       before K1: it is differenced from 0 under 500 keys and from its first row after K1 at 500 (the cap may have cut it). A sampler K1 holds a series
       only when it moved there or the capture is a full one, so its base is the series' newest row in the lookback (StartingReading). A profile reset
       keeps its own rule: a newest reading below the base is the whole newest reading.

       The two instruments' counts are different counters (#13412), told apart by sampled_ms. run_after is the last capture the OTHER instrument than the
       window's newest one wrote, from the lookback on ('-infinity' with none), and K1 is the first capture after it. Every scan that differences rows
       starts after run_after. The sampler starts from an empty tally after the extension, so its K1 after a switch inside the window holds every
       series and follows the dense rule (sampler_capture false). */
    public const string FirstSnapshotCte = $$"""
        first_snapshot AS (
            SELECT s.first_at,
                   s.run_after,
                   count(k.collection_time) AS key_count,
                   (count(k.sampled_ms) > 0 AND s.run_after < $2) AS sampler_capture
            FROM (
                SELECT r.run_after,
                       (SELECT min(collection_time)
                        FROM pg_wait_sampling
                        WHERE server_id = $1
                        AND   collection_time >= $2
                        AND   collection_time > r.run_after
                        AND   collection_time <= $3) AS first_at
                FROM (
                    SELECT coalesce(max(collection_time), '-infinity'::timestamp) AS run_after
                    FROM pg_wait_sampling
                    WHERE server_id = $1
                    AND   collection_time >= $2::timestamp - interval '{{PgWaitSamplingLookback.Minutes}} minutes'
                    AND   collection_time <= $3
                    AND   (sampled_ms IS NOT NULL) <> (
                        SELECT n.sampled_ms IS NOT NULL
                        FROM (
                            SELECT sampled_ms
                            FROM pg_wait_sampling
                            WHERE server_id = $1
                            AND   collection_time >= $2
                            AND   collection_time <= $3
                            ORDER BY collection_time DESC
                            LIMIT 1
                        ) AS n
                    )
                ) AS r
            ) AS s
            LEFT JOIN pg_wait_sampling AS k
                ON  k.server_id = $1
                AND k.collection_time = s.first_at
            GROUP BY s.first_at, s.run_after
        )
        """;

    /// <summary>Keys a collection holds at most, from either arm, as SQL text: the extension arm's LIMIT and the sampler's tally are both
    /// <c>PgWaitSamplingCollector.SamplerTallyCap</c>. A first collection AT it may have cut a series that returns later, so the starting-from-0 rule stands down.</summary>
    public const string FirstSnapshotKeyCap = "500";

    /* Ties FirstSnapshotKeyCap to the collector's cap at COMPILE time: an interpolated const string cannot take an int constant, so the text is
       a literal, and this division by zero stops the build the day SamplerTallyCap is no longer 500. */
    public const int KeyCapIsTheTallyCap = 1 / (PgWaitSamplingCollector.SamplerTallyCap == 500 ? 1 : 0);

    /// <summary>
    /// The previous reading a row is differenced against in the per-capture (LAG) reads, by the rule of
    /// <c>StartingReading</c> (#12233). At or before the window's first capture K1 it is NULL, a base. After K1:
    /// <para>A sampler K1 takes the series' previous row from <c>PgWaitSamplingLookback.ScanFrom</c>. Without one it is 0 when
    /// an earlier capture exists in a covered, uncapped lookback, or when none exists, the two hours after K1 are covered and
    /// uncapped and the row is later than them. Otherwise NULL.</para>
    /// <para>Any other K1 takes the previous row only at or after K1 (earlier is stale), else 0 under the key cap at K1 and
    /// NULL at it.</para>
    /// Needs the rows as <c>w</c>, <c>first_snapshot</c> as <c>f</c> and <c>lookback</c> as <c>l</c>.
    /// </summary>
    public const string PrevCountSql = $$"""
        CASE WHEN w.collection_time <= f.first_at THEN NULL
             WHEN NOT f.sampler_capture
                 THEN CASE WHEN LAG(w.collection_time) OVER (PARTITION BY w.event_type, w.event, w.query_id ORDER BY w.collection_time) >= f.first_at
                               THEN LAG(w.sample_count) OVER (PARTITION BY w.event_type, w.event, w.query_id ORDER BY w.collection_time)
                           WHEN f.key_count < {{FirstSnapshotKeyCap}} THEN 0
                      END
             ELSE coalesce(LAG(w.sample_count) OVER (PARTITION BY w.event_type, w.event, w.query_id ORDER BY w.collection_time),
                           CASE WHEN l.has_earlier AND l.covered AND l.max_keys < {{FirstSnapshotKeyCap}} THEN 0
                                WHEN NOT l.has_earlier AND l.head_covered AND l.head_max_keys < {{FirstSnapshotKeyCap}}
                                     AND w.collection_time > f.first_at + interval '{{PgWaitSamplingLookback.Minutes}} minutes' THEN 0
                           END)
        END
        """;

    /* What a series is differenced from, the value it held at the window's first capture K1 (first_snapshot.first_at), over the edges CTE's base_*
       (the series' newest row in the lookback [K1 - 120 minutes, K1]) and first_* (its first row after the start), with first_snapshot as f and the
       lookback as l (#12233). A K1 that is not a sampler capture is dense, so only a row at K1 is a base and an older row is stale:
         1. a row at K1: that row's value;
         2. no row at K1 and fewer than 500 keys at K1: 0 (the series was not in the profile);
         3. no row at K1 and 500 keys: the series' first row after K1 (it may have been below the cut).
       A sampler K1 writes a series only when it moved, so its base can be older:
         1. a base row: that row's value;
         2. no capture before K1 in the lookback (the data starts at K1): K1 holds every series only when it is a full capture, so the first row after K1,
            except 0 when the two hours after K1 are covered and hold under 500 keys (a full capture lies in them) and that first row is later than K1
            plus those two hours (the series was in no full capture, so it is new);
         3. no base row and a covered lookback: 0 when its largest capture holds fewer than 500 keys (a full capture lies in it, so the series is
            new), else the first row after K1 (it may have been below the cut);
         4. no base row and a lookback with a gap (the collector was down for part of it): the first row after K1. */
    public const string StartingReading = $$"""
        CASE WHEN NOT f.sampler_capture
                 THEN CASE WHEN e.base_collection_time = f.first_at THEN e.base_sample_count
                           WHEN f.key_count < {{FirstSnapshotKeyCap}} THEN 0
                           ELSE e.first_sample_count
                      END
             WHEN e.base_collection_time IS NOT NULL
                 THEN e.base_sample_count
             WHEN NOT l.has_earlier
                 THEN CASE WHEN l.head_covered AND l.head_max_keys < {{FirstSnapshotKeyCap}}
                                AND e.first_collection_time > f.first_at + interval '{{PgWaitSamplingLookback.Minutes}} minutes'
                               THEN 0
                           ELSE e.first_sample_count
                      END
             WHEN l.covered AND l.max_keys < {{FirstSnapshotKeyCap}}
                 THEN 0
             ELSE e.first_sample_count
            END
        """;

    /* #11776: the newest reading, the base row and the first row after the start per key come out of ONE grouped pass over the window and its lookback
       (#12233), each an ordered array_agg: the newest and the first over the samples after the start edge, the base over the samples in [K1 - 120 minutes, K1]
       (PgWaitSamplingLookback.BaseRows, K1 from the first_snapshot CTE joined as f). A join of two per-key
       results on the compound key has to be written IS NOT DISTINCT FROM so a NULL query id still pairs, and PostgreSQL
       can only run that as a nested loop, whose work grows with the square of the key count. One pass has no join to
       cost: its work is one sort of the window's rows and one aggregate over them, on the table's own time index.
       The newest and oldest values are projected through the one-row lateral subqueries n and o, so the differencing
       CASE below reads n.sample_count and o.sample_count and the two copies of it stay textually identical.

       The table has no unique key, so two rows can share a key and a collection_time. The newest-edge aggregates
       (sample_count, profile_period_ms, backend_count, and newest_is_sampler, whether that row is a sampler row) carry the same total ORDER BY (collection_time, sample_count,
       profile_period_ms, backend_count, descending, NULLs as the descending default places them), so they read one row,
       never a count from one row and a backend count from another. The oldest-edge aggregate breaks its ties on the same
       columns ascending.

       The key does NOT include database_name: the profile is cluster-wide and the table carries no such
       column, deliberately (#2599 is about not inventing that attribution).

       #3541 A7: window_total_samples is the WHOLE window's differenced sample count, on every row. A window
       aggregate over the joined result - PostgreSQL evaluates it before ORDER BY / LIMIT - so it sums every
       series the window holds rather than the rows the cap admits. The tool used to divide each row by the
       sum of the rows it had fetched, so a three-row page summed to 100% of the samples by construction.
       The CASE is repeated inside the SUM rather than referenced by alias because a window function cannot
       name a select-list alias of the same level; the two expressions are pinned identical by test. Appended
       LAST so the ordinal ORDER BY 4 still names sample_count.

       #7428: the statement text is joined AFTER the cap, in a wrapper over the ranked page, so only the page's
       rows (limit + 1, 21 by default) look anything up. The text store is keyed on (server_id, queryid) with that
       pair as its PRIMARY KEY (#2219), so the join is an index lookup per row on every store and cannot
       multiply a row: one text per id by construction. Query id 0 and NULL find nothing and read as null. The
       outer ORDER BY repeats the inner keys plus query_id, so a tie between two statements is stable, and the outer LIMIT repeats the cap (a no-op, the page is already that size) so the cap stays the last word of the statement. */
    public const string PgWaitSamplingSql = $$"""
        WITH {{FirstSnapshotCte}},
        {{PgWaitSamplingLookback.Cte}},
        edges AS (
            SELECT event_type, event, query_id,
                   (array_agg(sample_count ORDER BY collection_time DESC, sample_count DESC, profile_period_ms DESC, backend_count DESC) FILTER (WHERE collection_time > $2))[1] AS newest_sample_count,
                   (array_agg(profile_period_ms ORDER BY collection_time DESC, sample_count DESC, profile_period_ms DESC, backend_count DESC) FILTER (WHERE collection_time > $2))[1] AS profile_period_ms,
                   (array_agg(backend_count ORDER BY collection_time DESC, sample_count DESC, profile_period_ms DESC, backend_count DESC) FILTER (WHERE collection_time > $2))[1] AS newest_backend_count,
                   (array_agg(sampled_ms IS NOT NULL ORDER BY collection_time DESC, sample_count DESC, profile_period_ms DESC, backend_count DESC) FILTER (WHERE collection_time > $2))[1] AS newest_is_sampler,
                   array_agg(ROW(sample_count::bigint, backend_count::integer)) FILTER (WHERE collection_time > f.first_at AND sampled_ms IS NOT NULL) AS sampler_rows,
                   max(collection_time) FILTER (WHERE collection_time > $2) AS collection_time,
                   max(collection_time) FILTER (WHERE {{PgWaitSamplingLookback.BaseRows}}) AS base_collection_time,
                   (array_agg(sample_count ORDER BY collection_time DESC, sample_count ASC, profile_period_ms ASC, backend_count ASC) FILTER (WHERE {{PgWaitSamplingLookback.BaseRows}}))[1] AS base_sample_count,
                   min(collection_time) FILTER (WHERE collection_time > $2) AS first_collection_time,
                   (array_agg(sample_count ORDER BY collection_time ASC, sample_count ASC, profile_period_ms ASC, backend_count ASC) FILTER (WHERE collection_time > $2))[1] AS first_sample_count
            FROM pg_wait_sampling
            CROSS JOIN first_snapshot AS f
            WHERE server_id = $1
            AND   collection_time >= $2::timestamp - interval '{{PgWaitSamplingLookback.Minutes}} minutes'
            AND   collection_time > f.run_after
            AND   collection_time <= $3
            GROUP BY event_type, event, query_id
        ),
        ranked AS (
        SELECT *
        FROM (
        SELECT
            e.event_type,
            e.event,
            e.query_id,
            CASE WHEN n.sample_count < o.sample_count
                 THEN n.sample_count
                 ELSE n.sample_count - coalesce(o.sample_count, 0)
            END AS sample_count,
            e.profile_period_ms,
            /* #12245, #12269: a sampler row holds the backends of its own capture, so the figure is the peak over the captures whose samples the row counts.
               Counts only rise, so those are the sampler rows above the starting reading and at or below the newest one, or every row
               at or below the newest when the samples are the newest reading whole. The base row and K1 are in no peak.
               The extension's running figure is the newest row's. */
            CASE WHEN e.newest_is_sampler
                 THEN (SELECT max(u.backends)
                       FROM unnest(e.sampler_rows) AS u(samples bigint, backends integer)
                       WHERE u.samples <= n.sample_count
                         AND (n.sample_count < o.sample_count OR u.samples > coalesce(o.sample_count, 0)))
                 ELSE e.newest_backend_count
            END AS backend_count,
            /* Against the series' OWN base reading (its newest row at or before K1, else its first row after it), not the starting base: a series first seen mid-window starts from 0, which nothing falls below. */
            (n.sample_count < CASE WHEN e.base_collection_time IS NOT NULL THEN e.base_sample_count ELSE e.first_sample_count END) AS counter_reset,
            e.collection_time,
            SUM(CASE WHEN n.sample_count < o.sample_count
                     THEN n.sample_count
                     ELSE n.sample_count - coalesce(o.sample_count, 0)
                END) FILTER (WHERE NOT (e.event_type IS NOT DISTINCT FROM 'Extension' AND e.event IS NOT DISTINCT FROM 'Extension')) OVER () AS window_total_samples
        FROM edges AS e
        CROSS JOIN LATERAL (SELECT e.newest_sample_count AS sample_count) AS n
        CROSS JOIN first_snapshot AS f
        CROSS JOIN lookback AS l
        CROSS JOIN LATERAL (SELECT {{StartingReading}} AS sample_count) AS o
        /* A key with no sample after the start edge has no newest reading and is not a wait that happened in the window. */
        WHERE e.collection_time IS NOT NULL
        ) AS moved
        /* #7409: a series whose samples did not move across the window is not a wait that happened in it, and listed
           with 0 samples, 0 ms and 0.0% it read as one. The total above is unchanged by the filter (a zero adds
           nothing), so the shares of the series that did move still divide by the same denominator. */
        WHERE sample_count > 0
        /* #8916: the generic Extension / Extension event (where background workers sleep) ranks after every other wait. */
        ORDER BY (event_type IS NOT DISTINCT FROM 'Extension' AND event IS NOT DISTINCT FROM 'Extension'), 4 DESC, event_type, event
        LIMIT $4
        )
        SELECT
            r.event_type, r.event, r.query_id, r.sample_count, r.profile_period_ms, r.backend_count,
            r.counter_reset, r.collection_time, r.window_total_samples,
            t.query_text
        FROM ranked AS r
        LEFT JOIN collect.pg_statement_text AS t
               ON  t.server_id = $1
               AND t.queryid   = r.query_id
        ORDER BY (r.event_type IS NOT DISTINCT FROM 'Extension' AND r.event IS NOT DISTINCT FROM 'Extension'), r.sample_count DESC, r.event_type, r.event, r.query_id
        LIMIT $4
        """;

    /// <summary>
    /// Which instrument feeds this server's rows (#3604), as the collector records it each cycle. Only the collector knows
    /// which arm ran, and <c>profile_period_ms</c> cannot tell when the extension's period is set to one second. Null when
    /// none is recorded, and the tool says so rather than assume one.
    /// </summary>
    public const string InstrumentSql = """
        SELECT state_value, updated_at
        FROM collector_state
        WHERE server_id = $1
        AND   collector_name = 'pg_wait_sampling'
        AND   state_key = 'instrument'
        """;

    /// <summary>
    /// The instrument that wrote a window's newest rows (#13454), its newest capture there, and the first capture after a switch inside the
    /// window (#13412), null without one. No row when the window holds no capture.
    /// </summary>
    public const string RangeInstrumentSql = $$"""
        WITH {{FirstSnapshotCte}}
        SELECT n.sampled_ms IS NOT NULL AS is_sampler,
               n.collection_time,
               CASE WHEN f.run_after >= $2 THEN f.first_at END AS changed_at
        FROM first_snapshot AS f
        CROSS JOIN (
            SELECT sampled_ms, collection_time
            FROM pg_wait_sampling
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            ORDER BY collection_time DESC
            LIMIT 1
        ) AS n
        """;

    /// <summary>The instrument, when it was last recorded (UTC), and when it took over inside the window asked about (UTC), or null.</summary>
    public sealed record WaitInstrumentState(string Instrument, DateTime RecordedAtUtc, DateTime? ChangedAtUtc = null);

    /// <summary>Runs <see cref="RangeInstrumentSql"/>. A window with no capture answers the collector's own record (<see cref="InstrumentSql"/>).</summary>
    public static async Task<WaitInstrumentState?> GetWaitInstrumentAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var recorded = await GetWaitInstrumentAsync(postgres, serverId, cancellationToken);
        await using (var command = postgres.CreateCommand(RangeInstrumentSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                /* A NULL sampled_ms on a store that never recorded an instrument can be a sampler row from before the column existed (V133). */
                if (!reader.GetBoolean(0) && recorded is null)
                {
                    return null;
                }

                return new WaitInstrumentState(
                    reader.GetBoolean(0) ? PgWaitInstrument.ServiceSampled : PgWaitInstrument.ExtensionSampled,
                    DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                    reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
            }
        }

        return recorded;
    }

    /// <summary>Runs <see cref="InstrumentSql"/>. An unrecognised token is returned as-is; the tool decides
    /// whether to echo it.</summary>
    public static async Task<WaitInstrumentState?> GetWaitInstrumentAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(InstrumentSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
        {
            return null;
        }

        return new WaitInstrumentState(
            reader.GetString(0),
            reader.IsDBNull(1) ? default : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc));
    }

    /// <summary>The rows alone — the WPF Viewer's grid, which has no column for the window total.</summary>
    public static async Task<List<PgWaitSamplingRow>> GetPgWaitSamplingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        (await GetPgWaitSamplingPageAsync(postgres, serverId, startUtc, endUtc, limit, cancellationToken)).Rows;

    /// <summary>
    /// The paged read: <paramref name="limit"/> rows, most-sampled first, and the whole window's sample count
    /// beside them. The MCP tool asks for <c>limit + 1</c> so it can OBSERVE truncation rather than infer it.
    /// </summary>
    public static async Task<PgWaitSamplingPage> GetPgWaitSamplingPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgWaitSamplingRow>();
        long windowTotalSamples = 0;
        await using var command = postgres.CreateCommand(PgWaitSamplingSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, same as every other PostgreSQL read here: Npgsql infers
           timestamptz from Kind=Utc and PostgreSQL then resolves the comparison against these NAIVE columns
           at the store session's TimeZone, so east of UTC the window slides off the data entirely. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var samples = reader.IsDBNull(3) ? 0 : reader.GetInt64(3);
            var periodMs = reader.IsDBNull(4) ? 10 : reader.GetInt32(4);
            /* SUM over bigint widens to numeric in PostgreSQL; identical on every row, last write wins. */
            windowTotalSamples = reader.IsDBNull(8) ? 0 : Convert.ToInt64(reader.GetValue(8));

            rows.Add(new PgWaitSamplingRow(
                EventType: reader.IsDBNull(0) ? null : reader.GetString(0),
                Event: reader.IsDBNull(1) ? null : reader.GetString(1),
                QueryId: reader.IsDBNull(2) ? null : reader.GetInt64(2),
                SampleCount: samples,
                EstimatedWaitMs: samples * periodMs,
                BackendCount: reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                CounterReset: !reader.IsDBNull(6) && reader.GetBoolean(6),
                CaptureTime: reader.IsDBNull(7)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc),
                QueryText: reader.IsDBNull(9) ? null : reader.GetString(9)));
        }

        return new PgWaitSamplingPage(rows, windowTotalSamples);
    }

    /// <summary>One (event type, event) of one statement: samples observed in the window, already differenced.</summary>
    public sealed record StatementWait(string? EventType, string? Event, long SampleCount);

    /// <summary>The most events a statement row lists (#12055).</summary>
    public const int TopWaitsPerStatement = 3;

    /// <summary>
    /// #12055: whether <c>collect.pg_wait_insights</c> holds a row for this server in the window (start, end] that is not the service's own
    /// statement (#12293), the rule <c>get_pg_wait_sampling</c> answers from Performance Insights by. Its rows are keyed by its own
    /// statement id, not a queryid, so they never join to a statement row: this only says they exist. A row whose text ends with
    /// <see cref="PgOwnStatement.Marker"/> is the service's own and does not count. $1 server_id, $2 start, $3 end.
    /// </summary>
    public static readonly string InsightsInWindowSql = $$"""
        SELECT EXISTS (
            SELECT 1
            FROM pg_wait_insights
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   NOT {{PgOwnStatement.IsOwnTrimmedSql("sql_text")}}
        )
        """;

    /// <summary>Runs <see cref="InsightsInWindowSql"/>.</summary>
    public static async Task<bool> HasInsightsRowsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(InsightsInWindowSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #12055: the sampler's answer for one page of statements. <see cref="Status"/> is <c>ok</c> (the store was read), <c>sampler_off</c>
    /// (read, and no sampler has ever recorded on this server) or <c>unreadable</c> (the read failed). A statement absent from
    /// <see cref="ByQuery"/> was not seen in the window. <see cref="InsightsRows"/> is whether Performance Insights holds a row for the window
    /// that is not the service's own (#12293), null when that probe failed, which costs only the line about it.
    /// </summary>
    public sealed record StatementWaitsRead(
        string Status, string? Instrument, IReadOnlyDictionary<long, List<StatementWait>> ByQuery,
        DateTime? CoveredFromUtc = null, bool PartialWindow = false, bool? InsightsRows = null)
    {
        public static StatementWaitsRead Unreadable { get; } = new("unreadable", null, new Dictionary<long, List<StatementWait>>());

        /// <summary>
        /// #12055: one statement's row of the drill-down, shared by the tool and the Viewer so they cannot disagree. The events with the most
        /// samples (ties by name, <see cref="TopWaitsPerStatement"/> of them), each with its samples, and the statement's samples of EVERY event,
        /// so the shares need not reach 100. No sample is an empty <see cref="StatementTopWaits.Top"/> with a status that says why
        /// (<c>no_samples</c>, <c>sampler_off</c>, <c>unreadable</c>), never an empty list that would read as "never waited".
        /// </summary>
        public StatementTopWaits For(long queryId)
        {
            if (Status == "unreadable")
            {
                return new StatementTopWaits("unreadable", [], null);
            }

            /* An event with no sample in the window is no wait that happened in it: a statement whose every counter stayed flat has no samples, and a total of 0
               would make a share 0 / 0, NaN, which the tool's JSON options cannot write (the whole reply then fails). Dropped here, where the tool and the
               Viewer both take their shape, so the total is above 0 whenever a share is computed. */
            var all = ByQuery.TryGetValue(queryId, out var seen) ? seen.Where(w => w.SampleCount > 0).ToList() : [];
            if (all.Count == 0)
            {
                return new StatementTopWaits(Status == "sampler_off" ? "sampler_off" : "no_samples", [], null);
            }

            var top = all
                .OrderByDescending(w => w.SampleCount)
                .ThenBy(w => w.EventType, StringComparer.Ordinal)
                .ThenBy(w => w.Event, StringComparer.Ordinal)
                .Take(TopWaitsPerStatement)
                .ToList();
            return new StatementTopWaits("ok", top, all.Sum(w => w.SampleCount));
        }
    }

    /// <summary>#12055: one statement's top waits. <see cref="Samples"/> is the statement's samples of every event (the denominator of each share), null when there is none.</summary>
    public sealed record StatementTopWaits(string Status, IReadOnlyList<StatementWait> Top, long? Samples);

    /// <summary>
    /// #12055: reads the page's statements' waits and the instrument that fed them. The drill-down is an addition to the statement list, so a failed read here
    /// answers <c>unreadable</c> on every row and the list itself still returns (a cancelled read still cancels).
    /// </summary>
    public static async Task<StatementWaitsRead> ReadStatementWaitsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyCollection<long> queryIds,
        ILogger? logger, CancellationToken cancellationToken = default)
    {
        try
        {
            var byQuery = await GetStatementWaitsAsync(postgres, serverId, startUtc, endUtc, queryIds, cancellationToken);
            var instrument = await GetWaitInstrumentAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
            var firstReading = await GetFirstReadingAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
            /* The sampler is off for this window when it made no collection in it and either never recorded an instrument or last recorded one before the
               window began. The instrument row is kept forever, so a sampler that ran once and stopped must not read as one that ran and saw nothing of
               these statements (#12055). Its stamp is refreshed hourly, so a recorded instrument stamped inside the window with no collection means the sampler
               ran and saw nothing. */
            var off = firstReading == null && (instrument == null || instrument.RecordedAtUtc < startUtc);
            /* Collections that begin after the window's start by more than one cadence mean the shares cover part of the window only: the sampler started, or
               its retention begins, partway through it. The default cadence is used, not the server's own override. */
            var partial = firstReading != null
                && firstReading.Value > startUtc.AddMinutes(CollectorScheduleDefaults.All["pg_wait_sampling"].FrequencyMinutes);
            /* #12055: a failed probe is null and never sinks the sampler's rows, which are already read. A cancelled one still cancels (the catch below). */
            bool? insightsRows;
            try
            {
                insightsRows = await HasInsightsRowsAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "Whether Performance Insights holds waits for the window could not be read");
                insightsRows = null;
            }

            return new StatementWaitsRead(off ? "sampler_off" : "ok", instrument?.Instrument, byQuery, firstReading, partial, insightsRows);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The sampled waits of the page's statements could not be read");
            return StatementWaitsRead.Unreadable;
        }
    }

    /* #12055: the drill-down on get_pg_top_queries asks for the waits of the page's statements only (query_id = ANY($4)), not of the window. Same
       differencing as PgWaitSamplingSql, newest reading after the start edge against the value held at the window's first capture (StartingReading, #12233), whole newest when the counter went
       backwards (a reset), so a statement's waits here equal what get_pg_wait_sampling reports for it. The table has no database_name (see above),
       so the key is the query id alone: a queryid that two databases share reads the same waits on both of its rows. */
    public const string StatementWaitsSql = $$"""
        WITH {{FirstSnapshotCte}},
        {{PgWaitSamplingLookback.Cte}},
        edges AS (
            SELECT event_type, event, query_id,
                   (array_agg(sample_count ORDER BY collection_time DESC, sample_count DESC) FILTER (WHERE collection_time > $2))[1] AS newest_sample_count,
                   max(collection_time) FILTER (WHERE {{PgWaitSamplingLookback.BaseRows}}) AS base_collection_time,
                   (array_agg(sample_count ORDER BY collection_time DESC, sample_count ASC) FILTER (WHERE {{PgWaitSamplingLookback.BaseRows}}))[1] AS base_sample_count,
                   min(collection_time) FILTER (WHERE collection_time > $2) AS first_collection_time,
                   (array_agg(sample_count ORDER BY collection_time ASC, sample_count ASC) FILTER (WHERE collection_time > $2))[1] AS first_sample_count
            FROM pg_wait_sampling
            CROSS JOIN first_snapshot AS f
            WHERE server_id = $1
            AND   collection_time >= $2::timestamp - interval '{{PgWaitSamplingLookback.Minutes}} minutes'
            AND   collection_time > f.run_after
            AND   collection_time <= $3
            AND   query_id = ANY($4)
            GROUP BY event_type, event, query_id
        )
        SELECT e.event_type, e.event, e.query_id,
               CASE WHEN e.newest_sample_count < o.sample_count
                    THEN e.newest_sample_count
                    ELSE e.newest_sample_count - coalesce(o.sample_count, 0)
               END AS sample_count
        FROM edges AS e
        CROSS JOIN first_snapshot AS f
        CROSS JOIN lookback AS l
        CROSS JOIN LATERAL (SELECT {{StartingReading}} AS sample_count) AS o
        /* A key with no sample after the start edge has no newest reading, and a series that did not move is not a wait that happened in the window. */
        WHERE e.newest_sample_count IS NOT NULL
        """;

    /// <summary>The server's first counted collection in the window, over every statement: where the sampler's coverage of the window starts
    /// (#12055), after the last switch of instrument (#13412).</summary>
    public const string FirstReadingSql = $$"""
        WITH {{FirstSnapshotCte}}
        SELECT first_at
        FROM first_snapshot
        """;

    /// <summary>Runs <see cref="FirstReadingSql"/>: the UTC time of the sampler's first collection in the window, or null when it made none.</summary>
    public static async Task<DateTime?> GetFirstReadingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(FirstReadingSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime first ? DateTime.SpecifyKind(first, DateTimeKind.Utc) : null;
    }

    /// <summary>
    /// The sampled waits of <paramref name="queryIds"/> in the window, every (event type, event) a statement was seen in with its samples, keyed by query
    /// id. A statement with no moved series is absent from the dictionary: the caller reads that as "no samples", never as an empty list of waits.
    /// </summary>
    public static async Task<Dictionary<long, List<StatementWait>>> GetStatementWaitsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyCollection<long> queryIds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(queryIds);

        var byQuery = new Dictionary<long, List<StatementWait>>();
        if (queryIds.Count == 0)
        {
            return byQuery;
        }

        await using var command = postgres.CreateCommand(StatementWaitsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(queryIds.ToArray());

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var samples = reader.IsDBNull(3) ? 0 : reader.GetInt64(3);
            if (samples <= 0)
            {
                continue;
            }

            var queryId = reader.GetInt64(2);
            if (!byQuery.TryGetValue(queryId, out var list))
            {
                list = [];
                byQuery[queryId] = list;
            }

            list.Add(new StatementWait(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                samples));
        }

        return byQuery;
    }

    /// <summary>One statement and wait of the Performance Insights read (#12055): its tokenized statement, the wait, and the load as session-seconds.</summary>
    public sealed record PgWaitInsightsRow(
        string? SqlId, string? SqlText, string? EventType, string? Event, double SessionSeconds,
        long? QueryId = null, long? Calls = null, long? TotalExecMs = null);

    /// <summary>
    /// The Performance Insights page: the rows, most load first, and the whole window's session-seconds beside them, both without the service's own statements (#12293).
    /// Performance Insights answers a window only when the page holds a row. Every other window answers from the sampler.
    /// </summary>
    public sealed record PgWaitInsightsPage(List<PgWaitInsightsRow> Rows, double WindowTotalSessionSeconds);

    /// <summary>
    /// The queryid a stored <c>sql_db_id</c> carries (#12055): the id as a bigint when the text is a plain decimal that fits one (positive or negative), else NULL. A synthetic
    /// <c>pi-</c> id, a NULL and a decimal past the bigint range have none. The inner CASE runs only for text the regular expression passed, so no row can fail the cast.
    /// </summary>
    internal const string QueryIdFromDbIdSql = """
        CASE WHEN sql_db_id ~ '^-?[0-9]{1,19}$'
             THEN CASE WHEN sql_db_id::numeric BETWEEN -9223372036854775808 AND 9223372036854775807 THEN sql_db_id::numeric::bigint END
        END
        """;

    /// <summary>
    /// Waits by statement from Performance Insights (#12055, <c>collect.pg_wait_insights</c>), as session-seconds. Only Aurora
    /// and RDS targets write it, so no rows means fall back to the sampler. <c>sql_id</c> is PI's tokenized id, not a
    /// <c>query_id</c>. A decimal <c>sql_db_id</c> is the <c>pg_stat_statements</c> queryid (NULL for a <c>pi-</c> id), joined
    /// to that server and window's stats. A statement the stats lack has NULL figures, never zero.
    /// <para>The window is (start, end] by <c>collection_time</c>, so adjacent windows count a boundary row once (#12179).
    /// Rows ending in <see cref="PgOwnStatement.Marker"/> are the service's own statements and are left out. A NULL text is
    /// kept (#12293).</para>
    /// <para>$1 server_id, $2 start, $3 end, $4 limit.</para>
    /// </summary>
    public static readonly string PgWaitInsightsSql = $$"""
        WITH agg AS (
            SELECT sql_id, sql_text, wait_event_type, wait_event,
                   MAX(sql_db_id) AS sql_db_id,
                   SUM(active_sessions * GREATEST(EXTRACT(EPOCH FROM (window_end - window_start)), 0))::double precision AS session_seconds
            FROM pg_wait_insights
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   NOT {{PgOwnStatement.IsOwnTrimmedSql("sql_text")}}
            GROUP BY sql_id, sql_text, wait_event_type, wait_event
        ),
        page AS (
            SELECT sql_id, sql_text, wait_event_type, wait_event, session_seconds,
                   {{QueryIdFromDbIdSql}} AS queryid,
                   SUM(session_seconds) OVER ()::double precision AS total_seconds
            FROM agg
            ORDER BY session_seconds DESC, sql_id, wait_event_type, wait_event
            LIMIT $4
        ),
        stats AS (
            SELECT queryid,
                   SUM(delta_calls)::bigint AS calls,
                   SUM(delta_total_exec_time_ms)::bigint AS total_exec_ms
            FROM pg_statement_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   queryid IN (SELECT queryid FROM page WHERE queryid IS NOT NULL)
            GROUP BY queryid
        )
        SELECT p.sql_id, p.sql_text, p.wait_event_type, p.wait_event, p.session_seconds, p.total_seconds,
               p.queryid, s.calls, s.total_exec_ms
        FROM page AS p
        LEFT JOIN stats AS s ON s.queryid = p.queryid
        ORDER BY p.session_seconds DESC, p.sql_id, p.wait_event_type, p.wait_event
        """;

    /// <summary>One wait event of one statement from Performance Insights (#12055): the load as session-seconds over the window.</summary>
    public sealed record PgWaitInsightsEvent(string? EventType, string? Event, double SessionSeconds);

    /// <summary>
    /// The events of one statement from Performance Insights (#12055): the busiest <see cref="Events"/>, and the load of EVERY event of the window beside them
    /// (<see cref="TotalSessionSeconds"/>, <see cref="EventCount"/>), so a share is over the statement's whole load and not over the page.
    /// </summary>
    public sealed record PgWaitInsightsForQuery(List<PgWaitInsightsEvent> Events, double TotalSessionSeconds, long EventCount);

    /// <summary>The most events the query detail lists from Performance Insights (#12055).</summary>
    public const int InsightsEventsPerQuery = 20;

    /// <summary>
    /// #12055: the wait events of ONE queryid from Performance Insights, most session-seconds first: the rows whose <c>sql_db_id</c> is the
    /// decimal of the queryid (<c>sql_db_id = $2::text</c>, as <c>pg_stat_statements</c> prints it, a negative one included), over the window
    /// (start, end] and without the service's own statements (#12293). The window's total load and event count are window functions over every
    /// grouped event, taken before the LIMIT. $1 server_id, $2 queryid, $3 start, $4 end, $5 limit.
    /// </summary>
    public static readonly string PgWaitInsightsForQuerySql = $$"""
        WITH agg AS (
            SELECT wait_event_type, wait_event,
                   SUM(active_sessions * GREATEST(EXTRACT(EPOCH FROM (window_end - window_start)), 0))::double precision AS session_seconds
            FROM pg_wait_insights
            WHERE server_id = $1
            AND   sql_db_id = $2::bigint::text
            AND   collection_time > $3
            AND   collection_time <= $4
            AND   NOT {{PgOwnStatement.IsOwnTrimmedSql("sql_text")}}
            GROUP BY wait_event_type, wait_event
        )
        SELECT wait_event_type, wait_event, session_seconds,
               SUM(session_seconds) OVER ()::double precision AS total_seconds,
               COUNT(*) OVER ()::bigint AS event_count
        FROM agg
        ORDER BY session_seconds DESC, wait_event_type, wait_event
        LIMIT $5
        """;

    /// <summary>Runs <see cref="PgWaitInsightsForQuerySql"/>. No events means Performance Insights stored no wait of this queryid in the window.</summary>
    public static async Task<PgWaitInsightsForQuery> GetPgWaitInsightsForQueryAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var events = new List<PgWaitInsightsEvent>();
        var total = 0.0;
        long count = 0;
        await using var command = postgres.CreateCommand(PgWaitInsightsForQuerySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            events.Add(new PgWaitInsightsEvent(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2)));
            total = reader.IsDBNull(3) ? 0 : reader.GetDouble(3);
            count = reader.IsDBNull(4) ? 0 : reader.GetInt64(4);
        }

        return new PgWaitInsightsForQuery(events, total, count);
    }

    /// <summary>Runs <see cref="PgWaitInsightsSql"/>. An empty page means the window holds no stored row that is not the service's own, and the caller answers from the sampler (#12293).</summary>
    public static async Task<PgWaitInsightsPage> GetPgWaitInsightsPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgWaitInsightsRow>();
        double total = 0;
        await using var command = postgres.CreateCommand(PgWaitInsightsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            total = reader.IsDBNull(5) ? 0 : reader.GetDouble(5);
            rows.Add(new PgWaitInsightsRow(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.IsDBNull(7) ? null : reader.GetInt64(7),
                reader.IsDBNull(8) ? null : reader.GetInt64(8)));
        }

        return new PgWaitInsightsPage(rows, total);
    }
}
