/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12233: the lookback every sampled-wait read takes its base row from. A series the collector writes only when its tally moved has no row at the
/// window's first capture K1 (<c>first_at</c> of the first-capture CTE) unless it moved there, so its base is its newest row in
/// [K1 - 120 minutes, K1]; a dense history holds its row at K1. Text fragments spliced into the reads of <c>DarlingPgWaitSamplingReader</c> and
/// the alert adapter's poison statements read, which join the first-capture CTE as <c>first_snapshot</c> ahead of them.
/// </summary>
public static class PgWaitSamplingLookback
{
    /* The lookback, and the head after K1, are twice the collector's full-capture interval, so one late full capture is not read as a first
       sighting. The collector writes its whole tally when 60 minutes have passed since it last did, so captures at most 55 minutes apart put a
       full capture inside any 2 hours. */
    public const string Minutes = "120";

    /* A gap between consecutive captures above this makes the lookback uncovered. A collection interval above it makes every lookback read as
       uncovered, so a new series' first reading is not counted. */
    public const string MaxGapMinutes = "55";

    /* The rows of a series that can be its base: its lookback rows [K1 - Minutes, K1]. Needs the first-capture CTE joined as f in the grouped
       pass, whose WHERE bounds the scan on (server_id, collection_time) by the window's parameters. */
    public const string BaseRows = $$"""
        collection_time >= f.first_at - interval '{{Minutes}} minutes' AND collection_time <= f.first_at
        """;

    /* The scan of a per-capture read (a trend, the analysis statements): its rows start at the lookback's start, so a series' row at or before K1 is
       the base of its first row after K1. Needs $2 (the window's start) and the first-capture CTE as first_snapshot; the statement bounds the end. */
    public const string ScanFrom = $$"""
        collection_time >= $2::timestamp - interval '{{Minutes}} minutes'
        AND   collection_time >= (SELECT first_at FROM first_snapshot) - interval '{{Minutes}} minutes'
        """;

    /// <summary>
    /// A shared fragment (<see cref="Cte"/>, <see cref="ScanFrom"/>, the reader's first-capture CTE) renumbered to a statement's own parameters: its
    /// <c>$1</c> (server), <c>$2</c> (the window's start) and <c>$3</c> (its end) become <paramref name="server"/>, <paramref name="start"/> and
    /// <paramref name="end"/> in one pass. With no end parameter the window has no upper bound and the first-capture CTE drops it.
    /// </summary>
    public static string Bind(string fragment, int server, int start, int? end)
    {
        var text = end is null
            ? Regex.Replace(fragment, @"\r?\n[ \t]*AND\s+collection_time <= \$3\b", string.Empty)
            : fragment;
        return Regex.Replace(text, @"\$([123])\b", match => match.Groups[1].Value switch
        {
            "1" => "$" + server.ToString(CultureInfo.InvariantCulture),
            "2" => "$" + start.ToString(CultureInfo.InvariantCulture),
            _ => "$" + (end ?? throw new InvalidOperationException("The fragment names the window's end and the statement binds none."))
                .ToString(CultureInfo.InvariantCulture),
        });
    }

    /// <summary>The first-capture and lookback CTEs of a statement whose window parameters are <paramref name="server"/>, <paramref name="start"/> and
    /// <paramref name="end"/>, as one comma-separated pair to follow <c>WITH</c>.</summary>
    public static string Ctes(int server, int start, int? end) =>
        Bind(DarlingPgWaitSamplingReader.FirstSnapshotCte + ",\n" + Cte, server, start, end);

    /* One row about the captures around K1, from one range scan on (server_id, collection_time) over [K1 - Minutes, K1 + Minutes].
       The lookback [K1 - Minutes, K1]: has_earlier (a capture strictly before K1; K1 alone is the data's beginning, not a lookback), max_keys (rows
       of its largest capture) and covered (no gap between consecutive captures over MaxGapMinutes, counting the stretch from its start to its first
       capture). The head [K1, K1 + Minutes]: head_max_keys (rows of its largest capture, K1 included) and head_covered (no gap over MaxGapMinutes
       from K1 on, and its last capture within MaxGapMinutes of K1 + Minutes). A covered head under the key cap holds a full capture, so a series
       first written after it was in no full capture and is new. MATERIALIZED, so a statement that joins the row to every series row scans once.
       Needs $1 (server), $2 (the window's start) and the first-capture CTE as first_snapshot. */
    public const string Cte = $$"""
        lookback AS MATERIALIZED (
            SELECT coalesce(count(*) FILTER (WHERE c.collection_time < c.first_at), 0) > 0 AS has_earlier,
                   coalesce(max(c.key_count) FILTER (WHERE c.collection_time <= c.first_at), 0) AS max_keys,
                   coalesce(count(*) FILTER (WHERE c.collection_time <= c.first_at) > 0
                            AND max(c.gap) FILTER (WHERE c.collection_time <= c.first_at) <= interval '{{MaxGapMinutes}} minutes', false) AS covered,
                   coalesce(max(c.key_count) FILTER (WHERE c.collection_time >= c.first_at), 0) AS head_max_keys,
                   coalesce(count(*) FILTER (WHERE c.collection_time >= c.first_at) > 0
                            AND coalesce(max(c.gap) FILTER (WHERE c.collection_time > c.first_at), interval '0 minutes') <= interval '{{MaxGapMinutes}} minutes'
                            AND min(c.head_end - c.collection_time) FILTER (WHERE c.collection_time >= c.first_at) <= interval '{{MaxGapMinutes}} minutes', false) AS head_covered
            FROM (
                SELECT k.collection_time, k.key_count, f.first_at, f.first_at + interval '{{Minutes}} minutes' AS head_end,
                       k.collection_time - lag(k.collection_time, 1, f.first_at - interval '{{Minutes}} minutes') OVER (ORDER BY k.collection_time) AS gap
                FROM (
                    SELECT collection_time, count(*) AS key_count
                    FROM pg_wait_sampling
                    WHERE server_id = $1
                    AND   collection_time >= $2::timestamp - interval '{{Minutes}} minutes'
                    AND   collection_time >= (SELECT first_at FROM first_snapshot) - interval '{{Minutes}} minutes'
                    AND   collection_time <= (SELECT first_at FROM first_snapshot) + interval '{{Minutes}} minutes'
                    GROUP BY collection_time
                ) AS k
                CROSS JOIN first_snapshot AS f
            ) AS c
        )
        """;
}
