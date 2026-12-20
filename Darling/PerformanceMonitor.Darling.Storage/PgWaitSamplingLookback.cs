/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12233: the lookback every sampled-wait read takes its base row from. A window's differencing starts at the window's first capture (K1, the
/// <c>first_at</c> of the first-capture CTE). A series the collector writes only when its tally moved (and once an hour in full) has no row at K1
/// unless it moved there, so its base is the value it held at K1: its newest row in the lookback [K1 - 120 minutes, K1], carried forward from the
/// last capture where it moved. A dense history holds every series at every capture, so there the base is its row at K1. Text fragments spliced
/// into the reads of <c>DarlingPgWaitSamplingReader</c> and the poison statements read of the alert adapter, which join the first-capture CTE
/// as <c>first_snapshot</c> ahead of them.
/// </summary>
public static class PgWaitSamplingLookback
{
    /* The lookback is twice the collector's full-capture interval, so one late full capture is not read as a first sighting. The collector writes
       its whole tally when 60 minutes have passed since it last did, so captures at most 55 minutes apart put a full capture inside any 2 hours. */
    public const string Minutes = "120";

    public const string MaxGapMinutes = "55";

    /* The rows of a series that can be its base: its lookback rows [K1 - Minutes, K1]. Needs the first-capture CTE joined as f in the grouped
       pass, whose WHERE bounds the scan on (server_id, collection_time) by the window's parameters. */
    public const string BaseRows = $$"""
        collection_time >= f.first_at - interval '{{Minutes}} minutes' AND collection_time <= f.first_at
        """;

    /* One row about the lookback [K1 - Minutes, K1]: has_earlier (a capture strictly before K1; K1 alone is the data's beginning, not a lookback),
       max_keys (rows of its largest capture) and covered (it holds no gap between consecutive captures, counting the stretch from its start to its
       first capture, over MaxGapMinutes). One range scan on (server_id, collection_time). Needs $1 (server), $2 (the window's start) and the
       first-capture CTE as first_snapshot. */
    public const string Cte = $$"""
        lookback AS (
            SELECT coalesce(count(*) FILTER (WHERE c.collection_time < c.first_at), 0) > 0 AS has_earlier,
                   coalesce(max(c.key_count), 0) AS max_keys,
                   coalesce(count(*) > 0 AND max(c.gap) <= interval '{{MaxGapMinutes}} minutes', false) AS covered
            FROM (
                SELECT k.collection_time, k.key_count, f.first_at,
                       k.collection_time - lag(k.collection_time, 1, f.first_at - interval '{{Minutes}} minutes') OVER (ORDER BY k.collection_time) AS gap
                FROM (
                    SELECT collection_time, count(*) AS key_count
                    FROM pg_wait_sampling
                    WHERE server_id = $1
                    AND   collection_time >= $2::timestamp - interval '{{Minutes}} minutes'
                    AND   collection_time >= (SELECT first_at FROM first_snapshot) - interval '{{Minutes}} minutes'
                    AND   collection_time <= (SELECT first_at FROM first_snapshot)
                    GROUP BY collection_time
                ) AS k
                CROSS JOIN first_snapshot AS f
            ) AS c
        )
        """;
}
