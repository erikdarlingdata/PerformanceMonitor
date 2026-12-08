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
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #10959: a monitored server whose clock runs ahead of the store's writes rows whose interval starts later than they were collected. The raw
/// Query Store reads place a window by the interval's start and bound <c>collection_time</c> below by the window's start less an hour of slack
/// (<see cref="QueryStoreIntervalWide.CollectionFloorSlackSql"/>), so a row collected more than that before its interval started falls under the
/// floor and the read drops it. The skew is measured once from the server's newest collected hour (<see cref="ReadAsync"/>), and the floor
/// moves down by it for the read's own transaction (<see cref="ApplyAsync"/>). Both products read the one probe.
/// </summary>
public static class QueryStoreClockAhead
{
    /// <summary>The slack a row's interval start may sit after its collection time before a collection-time floor misses it: the hour of
    /// clock slack the floor keeps below the window's start.</summary>
    public static readonly TimeSpan Slack = TimeSpan.FromHours(1);

    /// <summary>The transaction-local setting <see cref="ApplyAsync"/> writes (whole seconds) and <see cref="CollectionFloorSql"/> reads.</summary>
    public const string SettingName = "pm.qs_clock_ahead_seconds";

    /// <summary>
    /// The raw reads' <c>collection_time</c> floor interval: <see cref="QueryStoreIntervalWide.CollectionFloorSlackSql"/> plus the skew
    /// <see cref="ApplyAsync"/> set in the read's transaction. With no skew set the setting is NULL (or empty after a rolled-back set) and the
    /// floor is the hour alone, so every other caller of the statement reads what it always did.
    /// </summary>
    public const string CollectionFloorSql =
        "(" + QueryStoreIntervalWide.CollectionFloorSlackSql
        + " + make_interval(secs => coalesce(nullif(current_setting('" + SettingName + "', true), ''), '0')::double precision))";

    /// <summary>
    /// How far the server's clock runs ahead of the store's, or null when it does not by more than <see cref="Slack"/>. A clock is the server's
    /// own, so its newest collected hour shows it: the newest interval start there is compared with the newest collection time.
    /// </summary>
    public static TimeSpan? Measure(DateTime? newestCollection, DateTime? newestIntervalStart) =>
        newestCollection is { } collected && newestIntervalStart is { } started && started - collected > Slack
            ? started - collected
            : null;

    /// <summary>
    /// The probe, over ONE server's newest collected hour: $1 the server. <c>first_execution_time</c> is bound below by the coverage watermark less
    /// the edge margin (every stored row has <c>first_execution_time &gt; collection_time - margin</c>, so the newest hour's rows are in it) and not
    /// above, so the existing <c>first_execution_time</c> index drives the read and a fast clock's rows are kept. The newest collection time is
    /// taken from those rows, and the newest interval start is read over the collections within an hour of it. Returns one row (newest collection,
    /// newest interval start), or none when the server has no row in range. The read costs the rows in the margin, so a caller passes the narrowest
    /// margin it can trust (<see cref="ReadAsync"/>): the 26 hour <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> reads a busy server's whole day.
    /// </summary>
    public static string ProbeSql(TimeSpan edgeMargin) => $"""
        WITH recent AS
        (
            SELECT w.collection_time, w.interval_start_time_utc
            FROM collect.query_store_interval_wide AS w
            WHERE w.server_id = $1
            AND   w.first_execution_time >=
                  (
                      SELECT c.applied_through
                      FROM collect.query_store_interval_wide_coverage AS c
                      WHERE c.server_id = $1
                  ) - {QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin)}
        ),
        newest AS
        (
            SELECT max(r.collection_time) AS collection_time
            FROM recent AS r
        )
        SELECT n.collection_time, max(r.interval_start_time_utc)
        FROM newest AS n
        JOIN recent AS r
          ON r.collection_time > n.collection_time - {QueryStoreIntervalWide.CollectionFloorSlackSql}
        GROUP BY n.collection_time
        """;

    /// <summary>
    /// The edge margin for a probe the caller has no resolved margin for (#10959, round 3): the server's trusted edge margin
    /// (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/>) at the coverage watermark, where the probe's rows sit, or null when the server
    /// has no coverage row (the probe reads nothing). The margin is the 26 hour <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> only where no
    /// interval length can be trusted, so a server on 60 minute intervals pays about three hours of rows instead of a day. No store index serves
    /// <c>collection_time</c> by server (a btree there would end the writer's heap-only updates, <c>QueryStoreIntervalWideBrinIndex</c>), so the
    /// narrower margin is what bounds the read.
    /// </summary>
    private static async Task<TimeSpan?> ResolveEdgeMarginAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var applied = new NpgsqlCommand(QueryStoreIntervalWide.AppliedThroughSql, connection) { Transaction = transaction, CommandTimeout = commandTimeoutSeconds };
        applied.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        if (await applied.ExecuteScalarAsync(cancellationToken) is not DateTime through)
        {
            return null;
        }

        return await QueryStoreIntervalWide.ResolveEdgeMarginAsync(connection, serverId, through, through, commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>Runs <see cref="ProbeSql"/> in the caller's snapshot: the server's skew, or null when it does not run ahead by more than
    /// <see cref="Slack"/> or has no row in range. <paramref name="trustedEdgeMargin"/> is a margin the caller already resolved for the
    /// server (the summary route's); null resolves one here (<see cref="ResolveEdgeMarginAsync"/>).</summary>
    public static async Task<TimeSpan?> ReadAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, TimeSpan? trustedEdgeMargin, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var edgeMargin = trustedEdgeMargin ?? await ResolveEdgeMarginAsync(connection, transaction, serverId, commandTimeoutSeconds, cancellationToken);
        if (edgeMargin is not { } margin)
        {
            return null;
        }

        await using var command = new NpgsqlCommand(ProbeSql(margin), connection) { Transaction = transaction, CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return Measure(
            reader.IsDBNull(0) ? null : reader.GetDateTime(0),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    /// <summary>
    /// Measures the server's skew and, when it runs ahead, sets it for the rest of <paramref name="transaction"/>, so a raw read in it floors
    /// <c>collection_time</c> by <see cref="CollectionFloorSql"/>. A server with no skew pays the probe and nothing else, and reads the statement
    /// as it always was. Returns the skew, for the answer's note.
    /// </summary>
    public static async Task<TimeSpan?> ApplyAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var ahead = await ReadAsync(connection, transaction, serverId, null, commandTimeoutSeconds, cancellationToken);
        if (ahead is not { } skew)
        {
            return null;
        }

        await using var set = new NpgsqlCommand("SELECT set_config($1, $2, true)", connection) { Transaction = transaction, CommandTimeout = commandTimeoutSeconds };
        set.Parameters.Add(new NpgsqlParameter<string> { TypedValue = SettingName });
        set.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Math.Ceiling(skew.TotalSeconds).ToString(CultureInfo.InvariantCulture) });
        await set.ExecuteScalarAsync(cancellationToken);
        return skew;
    }
}
