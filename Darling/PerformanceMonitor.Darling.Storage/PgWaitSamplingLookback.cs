/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12233: the lookback every sampled-wait read takes its base row from. The base row of a window's differencing comes from BEFORE the
/// window, so a series the collector writes only when its tally moved (and once an hour in full) is differenced from the value it held at the
/// window's start, not from its first row inside the window. Text fragments spliced into the reads of <c>DarlingPgWaitSamplingReader</c>
/// and the poison statements read of the alert adapter.
/// </summary>
public static class PgWaitSamplingLookback
{
    /* The lookback is twice the collector's full-capture interval, so one late full capture is not read as a first sighting. The collector writes
       its whole tally when 60 minutes have passed since it last did, so captures at most 55 minutes apart put a full capture inside any 2 hours. */
    public const string Minutes = "120";

    public const string MaxGapMinutes = "55";

    /* One row about the lookback [start - Minutes, start]: has_earlier (a capture strictly before the start; a capture only AT the start is
       the data's beginning, not a lookback), max_keys (rows of its largest capture) and covered (it holds captures and no gap between consecutive
       captures, counting the stretches from its start to its first capture and from its last capture to the start, passes MaxGapMinutes). One
       range scan on (server_id, collection_time). Needs $1 (server) and $2 (the start). */
    public const string Cte = $$"""
        lookback AS (
            SELECT coalesce(count(*) FILTER (WHERE c.collection_time < $2::timestamp), 0) > 0 AS has_earlier,
                   coalesce(max(c.key_count), 0) AS max_keys,
                   coalesce(count(*) > 0
                            AND max(c.gap) <= interval '{{MaxGapMinutes}} minutes'
                            AND $2::timestamp - max(c.collection_time) <= interval '{{MaxGapMinutes}} minutes', false) AS covered
            FROM (
                SELECT k.collection_time, k.key_count,
                       k.collection_time - lag(k.collection_time, 1, $2::timestamp - interval '{{Minutes}} minutes') OVER (ORDER BY k.collection_time) AS gap
                FROM (
                    SELECT collection_time, count(*) AS key_count
                    FROM pg_wait_sampling
                    WHERE server_id = $1
                    AND   collection_time >= $2::timestamp - interval '{{Minutes}} minutes'
                    AND   collection_time <= $2::timestamp
                    GROUP BY collection_time
                ) AS k
            ) AS c
        )
        """;
}
