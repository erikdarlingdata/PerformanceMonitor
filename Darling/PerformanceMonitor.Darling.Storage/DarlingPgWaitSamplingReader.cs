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
/// Reads <c>collect.pg_wait_sampling</c> — wait events attributed to the query that waited (#2603).
///
/// <para><b>This one deltas, and it has to.</b> The collector stores the profile CUMULATIVE, exactly as
/// <c>pg_wait_sampling</c> reports it. Showing that raw would rank waits by how long the server has been
/// up, so the newest reading is differenced against the oldest one in the window.</para>
///
/// <para><b>A counter that goes BACKWARDS is a reset, not a negative wait.</b>
/// <c>pg_wait_sampling_reset_profile()</c> and a server restart both zero the profile, and the second of
/// those happens without anyone deciding to. <c>GREATEST(newest - oldest, 0)</c> would quietly report zero
/// waits across a restart; instead the newest value is used whole when it is smaller than the oldest, which
/// is the only honest reading — everything since the reset — and <c>counter_reset</c> says so rather than
/// leaving the reader to wonder.</para>
///
/// <para><b><c>sample_count</c> is samples, and <c>estimated_wait_ms</c> is the inference made explicit.</b>
/// The multiplication by <c>profile_period_ms</c> happens here, once, beside the number it derives from,
/// rather than in each caller that might use a different period.</para>
/// </summary>
public static class DarlingPgWaitSamplingReader
{
    /// <param name="EventType">Wait class. <c>CPU</c> means the backend was NOT waiting.</param>
    /// <param name="QueryId">Joins <c>pg_statement_stats.queryid</c>. Zero is a wait belonging to no
    /// statement — a background process — kept so attributed and unattributed waits stay distinguishable.
    /// NULL (#6836) is a different statement: the target does not report a query id (the service sampler on
    /// PostgreSQL 10 to 13, whose pg_stat_activity has no query_id). It is "not reported", never zero, and it
    /// joins to no statement.</param>
    /// <param name="QueryText">#7428: the statement text captured for <see cref="QueryId"/> in
    /// <c>collect.pg_statement_text</c>, or null when the hourly capture has not reached that id yet. Also null for
    /// id 0 and for a null id, which name no statement. Never an empty string standing in for "none".</param>
    /// <param name="SampleCount">Samples observed IN THE WINDOW, already differenced.</param>
    /// <param name="EstimatedWaitMs"><c>SampleCount × profile_period_ms</c>. An estimate from a sampling
    /// profiler, not a measured duration.
    /// <para><b>It is wait time OBSERVED, not wait time per interval</b> — and since V133 (#3691) the row says
    /// how much of the interval was observed. On the extension arm the module samples in-engine for the whole
    /// interval, so this figure over the window's length is an honest rate. On the service-sampled arm the
    /// collector watches <c>SamplerSnapshotsPerCycle</c> one-second snapshots (30 s) of each 300 s cycle, so
    /// the same figure over the window's length understates the rate by the duty cycle, roughly 10×. A rate
    /// read must divide by <c>pg_wait_sampling.sampled_ms</c> — the milliseconds each collection actually
    /// observed, one value per <c>collection_time</c>, summed over the collections between the window's two
    /// endpoints — and treat a NULL <c>sampled_ms</c> (the extension arm, or any pre-V133 row) as "the whole
    /// interval was observed", which is exactly the arithmetic below. This reader does NOT yet make that
    /// correction: it reports the estimate as observed and leaves the rate to the consumer, which is the
    /// follow-on lane's change, not this rung's.</para></param>
    /// <param name="BackendCount">#12245, #12269: on the service sampler the peak in one capture, over the captures whose samples the row counts (the most distinct backends any one
    /// of them saw this series in; a capture it was differenced from is not one of them, and after a counter reset only the captures since it are); on the
    /// extension the profile's running figure at the newest row.</param>
    /// <param name="CounterReset">True when the profile was reset inside the window, so the figure covers
    /// only the time since the reset rather than the whole window.</param>
    public sealed record PgWaitSamplingRow(
        string? EventType,
        string? Event,
        long? QueryId,
        long SampleCount,
        long EstimatedWaitMs,
        int BackendCount,
        bool CounterReset,
        DateTime CaptureTime,
        string? QueryText = null);

    /// <summary>
    /// One page of sampled waits plus the denominator their shares are taken over (#3541 A7).
    /// <para><c>WindowTotalSamples</c> is the differenced sample count of EVERY (event type, event, query) series
    /// in the window, not of the rows on the page. Off the same statement as the rows, as a window aggregate
    /// over the joined result before <c>LIMIT</c>, so it cannot drift from them. On the page rather than on
    /// <see cref="PgWaitSamplingRow"/>: a fact about the window, not a series, and a per-row copy would invite
    /// a reader to sum it.</para>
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
       keeps its own rule: a newest reading below the base is the whole newest reading. */
    public const string FirstSnapshotCte = """
        first_snapshot AS (
            SELECT s.first_at,
                   count(k.collection_time) AS key_count,
                   count(k.sampled_ms) > 0 AS sampler_capture
            FROM (
                SELECT min(collection_time) AS first_at
                FROM pg_wait_sampling
                WHERE server_id = $1
                AND   collection_time >= $2
                AND   collection_time <= $3
            ) AS s
            LEFT JOIN pg_wait_sampling AS k
                ON  k.server_id = $1
                AND k.collection_time = s.first_at
            GROUP BY s.first_at
        )
        """;

    /// <summary>Keys a collection holds at most, from either arm, as SQL text: the extension arm's LIMIT and the sampler's tally are both
    /// <c>PgWaitSamplingCollector.SamplerTallyCap</c>. A first collection AT it may have cut a series that returns later, so the starting-from-0 rule stands down.</summary>
    public const string FirstSnapshotKeyCap = "500";

    /* Ties FirstSnapshotKeyCap to the collector's cap at COMPILE time: an interpolated const string cannot take an int constant, so the text is
       a literal, and this division by zero stops the build the day SamplerTallyCap is no longer 500. */
    public const int KeyCapIsTheTallyCap = 1 / (PgWaitSamplingCollector.SamplerTallyCap == 500 ? 1 : 0);

    /// <summary>
    /// #12233: the previous reading a series' row is differenced against in the per-capture (LAG) reads, by the same rule as <c>StartingReading</c>.
    /// A row at or before the window's first capture K1 is a base, never a gain: NULL. After K1, a sampler K1 takes the series' previous row in the scan
    /// <c>PgWaitSamplingLookback.ScanFrom</c> opens, else 0 when the lookback has an earlier capture, is covered and holds under 500 keys, else 0 when
    /// there is no earlier capture, the two hours after K1 are covered and hold under 500 keys and the row is later than K1 plus those two hours (the
    /// series was in no full capture, so it is new), else NULL.
    /// Any other K1 takes the previous row only when it is at or after K1 (an earlier row is stale), else 0 under 500 keys at K1 and NULL at 500.
    /// Needs the rows as <c>w</c> (event_type, event, query_id, sample_count, collection_time), <c>first_snapshot</c> as <c>f</c> and <c>lookback</c> as <c>l</c>.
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
                END) OVER () AS window_total_samples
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
    /// Which instrument is feeding this server's <c>pg_wait_sampling</c> rows (#3604), read from the
    /// collector's own state: <c>PgWaitSamplingCollector</c> records a <c>PgWaitInstrument</c> token under
    /// <c>collector_state (server_id, 'pg_wait_sampling', 'instrument')</c> on every cycle, whichever arm ran.
    /// Off the store rather than re-derived here because the decision was made once at connect and the
    /// collector is the only thing that knows which arm its last cycle took; a read guessing from
    /// <c>profile_period_ms</c> would be right until an operator set the extension's period to a second.
    /// <para>Null when no cycle has recorded one — a store written before #3604, or a server whose collector
    /// has not completed a cycle since. The tool says so rather than picking a default.</para>
    /// </summary>
    public const string InstrumentSql = """
        SELECT state_value, updated_at
        FROM collector_state
        WHERE server_id = $1
        AND   collector_name = 'pg_wait_sampling'
        AND   state_key = 'instrument'
        """;

    /// <summary>The recorded instrument and when the collector last recorded it (UTC), or null.</summary>
    public sealed record WaitInstrumentState(string Instrument, DateTime RecordedAtUtc);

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
    /// #12055: whether <c>collect.pg_wait_insights</c> holds a row for this server in the window (start, end] that is not the service's own statement (#12293), the rule
    /// <c>get_pg_wait_sampling</c> answers from Performance Insights by. Performance Insights keys its rows by its own statement id, which is not a queryid, so those rows never
    /// join to a statement row: this only says they exist. A row whose text ends with <see cref="PgOwnStatement.Marker"/> is the service's own and does not count.
    /// $1 server_id, $2 start, $3 end.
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
    /// #12055: the sampler's answer for one page of statements. <see cref="Status"/> is the read's own state: <c>ok</c> (the store was read), <c>sampler_off</c> (it was
    /// read and no sampler has ever recorded on this server) or <c>unreadable</c> (the read failed). A statement absent from <see cref="ByQuery"/> was not seen in the window.
    /// <see cref="InsightsRows"/> is whether Performance Insights holds a row for the window that is not the service's own (#12293; null when that probe failed, which costs the line about it and never the sampler's rows).
    /// </summary>
    public sealed record StatementWaitsRead(
        string Status, string? Instrument, IReadOnlyDictionary<long, List<StatementWait>> ByQuery,
        DateTime? CoveredFromUtc = null, bool PartialWindow = false, bool? InsightsRows = null)
    {
        public static StatementWaitsRead Unreadable { get; } = new("unreadable", null, new Dictionary<long, List<StatementWait>>());

        /// <summary>
        /// #12055: one statement's row of the drill-down, shared by the tool and the Viewer so they cannot disagree. The events with the most samples (ties by name,
        /// <see cref="TopWaitsPerStatement"/> of them), each with its samples, and the statement's samples of EVERY event, so the shares need not reach 100. No sample is
        /// an empty <see cref="StatementTopWaits.Top"/> with a status that says why (<c>no_samples</c>, <c>sampler_off</c>, <c>unreadable</c>), never an empty list that would
        /// read as "this statement never waited".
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
            var instrument = await GetWaitInstrumentAsync(postgres, serverId, cancellationToken);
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

    /// <summary>The server's first collection in the window, over every statement: where the sampler's coverage of the window starts (#12055).</summary>
    public const string FirstReadingSql = """
        SELECT min(collection_time)
        FROM pg_wait_sampling
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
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
    /// Waits by statement from Performance Insights (#12055): <c>collect.pg_wait_insights</c>, one row per statement and wait event per collection window,
    /// summed over the read window as session-seconds (average active sessions times the seconds of the window it averaged). Only an Aurora or RDS target writes the
    /// table, so a window with no rows says nothing about the target and the caller falls back to the sampler. The statement is Performance Insights' own
    /// tokenized one: <c>sql_id</c> is <c>db.sql_tokenized.id</c>, which is not the <c>query_id</c> of <c>pg_wait_sampling</c>. The engine's own id is <c>sql_db_id</c>: a plain decimal
    /// there IS the <c>pg_stat_statements</c> queryid, so each row carries it as <c>queryid</c> (NULL for a synthetic <c>pi-</c> id) and the page's queryids are LEFT JOINed to
    /// the statement stats of the same server and window for <c>calls</c> and total execution ms. A statement the stats did not hold in the window has NULL figures, never zero.
    /// The stats are read only for the queryids of the page, summed over every database and user that ran the statement (the differenced <c>delta_</c> columns).
    /// A row belongs to the window (start, end], placed by its <c>collection_time</c>: the half-open window the other store reads use, so two windows that meet at an instant
    /// count the row stamped on it once (#12179 CI, McpEveryReadWindowPartitionLiveTests).
    /// A row whose text ends with <see cref="PgOwnStatement.Marker"/> (trailing white space ignored) is one of the service's own statements, the wait sampler's <c>pg_sleep</c> above all,
    /// which Performance Insights counts as load: it is left out of the rows and of the window's total (#12293). A NULL text is kept.
    /// $1 server_id, $2 start, $3 end, $4 limit.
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
    /// #12055: the wait events of ONE queryid from Performance Insights, most session-seconds first: the rows whose <c>sql_db_id</c> is the decimal of the queryid
    /// (<c>sql_db_id = $2::text</c>, the id as <c>pg_stat_statements</c> prints it, a negative one included), over the window (start, end] and without the service's own statements (#12293).
    /// The window's total load and event count are window functions over every grouped event, taken before the LIMIT, so the page never decides a denominator.
    /// $1 server_id, $2 queryid, $3 start, $4 end, $5 limit.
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
