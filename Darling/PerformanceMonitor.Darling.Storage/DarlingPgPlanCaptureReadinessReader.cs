/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the stored plan-capture readiness facets (<c>pg_plan_capture_readiness</c>, #2564) — the LATEST
/// state of each facet, not the history.
///
/// <para><b>Latest per facet, deliberately.</b> Every facet is a parameter-group setting that on Aurora/RDS
/// needs a reboot to change, so the window holds the same rows repeated hourly. A raw read would return
/// the same answer dozens of times and say nothing more than one row would. What the reader wants to know is
/// "can this server capture plans right now, and if not, what do I do" — a current state, and the history
/// exists so somebody can see WHEN it changed, which is a different question and a different read.</para>
///
/// <para><b>Ordered by facet, not by satisfaction.</b> The facets have a causal order —
/// <c>library_loaded</c> gates <c>capture_threshold</c>, and <c>extension_available</c> explains whether
/// either is even possible — so sorting the unsatisfied ones to the top would break the sequence a reader
/// has to follow. <c>extension_available</c> first, then <c>library_loaded</c>, then
/// <c>capture_threshold</c>, then <c>plan_text_setting</c>, then <c>plan_attribution</c>, then
/// <c>message_locale</c>: could it, does it, is it capturing, in what form, can what it captures be joined
/// to the statement it came from, and is it written in a language anything here can read.</para>
///
/// <para><b><c>message_locale</c> is last on purpose (#3061), not least.</b> It is the only facet that can
/// be unmet while every other one is met — a fully configured, perfectly attributed capture whose anchor
/// line is translated is still unreadable — so it reads as the final gate rather than a prerequisite. That
/// placement is a presentation choice and nothing more: for the DEADLOCK read it is the only facet that
/// applies at all, since deadlock reports need nothing enabled on the target.</para>
///
/// <para>Shared by the WPF tab and the MCP surface so there is one copy of this SQL, per #2530.</para>
/// </summary>
public static class DarlingPgPlanCaptureReadinessReader
{
    /// <param name="Facet">Which fact this row carries.</param>
    /// <param name="IsSatisfied">Whether that fact is in the state plan capture needs.</param>
    /// <param name="Observed">What the monitored server actually answered, verbatim.</param>
    /// <param name="Detail">The consequence and remedy, as the collector framed it against what it saw.</param>
    /// <param name="CaptureTime">When this state was last observed.</param>
    public sealed record PgPlanCaptureReadinessRow(
        string Facet,
        bool IsSatisfied,
        string? Observed,
        string? Detail,
        DateTime CaptureTime)
    {
        /// <summary>#8912: this row is an engine limit: <c>plan_attribution</c> on Aurora before PostgreSQL 14, or <c>log_capture</c> on Azure (#12641). It is unmet, and no setting the
        /// operator can change meets it, so a surface that counts what still needs setup leaves it out and says what it is instead. On Aurora with
        /// PostgreSQL 14 or later the row is an ordinary unmet facet whose detail names <c>log_destination</c> (#12048).</summary>
        public bool IsEngineLimit => IsEngineLimitRow(Facet, IsSatisfied, Detail);
    }

    /// <summary>#8912: whether a stored facet row is an engine limit: <c>log_capture</c> whose detail opens with
    /// <see cref="PgPlanCaptureReadinessCollector.AzureLogCaptureLimitPrefix"/>, or <c>plan_attribution</c>, unmet, whose detail opens with
    /// <see cref="PgPlanCaptureReadinessCollector.AuroraPlanAttributionLimitPrefix"/>. The collector writes the second opening only on an Aurora target
    /// before PostgreSQL 14 (or one whose version it could not read).</summary>
    public static bool IsEngineLimitRow(string? facet, bool isSatisfied, string? detail) =>
        !isSatisfied
        && detail is not null
        && ((string.Equals(facet, "plan_attribution", StringComparison.Ordinal)
             && detail.StartsWith(PgPlanCaptureReadinessCollector.AuroraPlanAttributionLimitPrefix, StringComparison.Ordinal))
            || (string.Equals(facet, "log_capture", StringComparison.Ordinal)
                && detail.StartsWith(PgPlanCaptureReadinessCollector.AzureLogCaptureLimitPrefix, StringComparison.Ordinal)));

    /* DISTINCT ON (facet) ordered by collection_time DESC gives the newest row per facet in one pass — the
       standard PostgreSQL idiom, and cheaper than a correlated MAX per facet on a hypertable.

       The outer ORDER BY re-sorts into CAUSAL order, which the inner one cannot do: DISTINCT ON requires its
       ORDER BY to lead with the distinct key, so picking the newest and presenting in reading order are two
       different sorts and need the subquery.

       The facet order is spelled as a CASE rather than left to alphabetical, which would give
       capture_threshold, extension_available, library_loaded, message_locale, plan_attribution,
       plan_text_setting - close to the reverse of the order somebody has to act in. */
    /// <summary>The facets in the order they have to be fixed in, the same order the SQL below sorts them into (#8572): a facet later in the
    /// list cannot be satisfied until the ones before it are. A caller holding facet names without the SQL (the get_pg_plans precondition
    /// message) sorts by <see cref="CausalRank"/> so it lists them the way the readiness read does.</summary>
    public static readonly IReadOnlyList<string> CausalFacetOrder =
        ["extension_available", "library_loaded", "capture_threshold", "plan_text_setting", "plan_attribution", "message_locale"];

    /// <summary>The position of <paramref name="facet"/> in <see cref="CausalFacetOrder"/>; a facet the list does not know sorts last.</summary>
    public static int CausalRank(string facet)
    {
        for (var i = 0; i < CausalFacetOrder.Count; i++)
        {
            if (string.Equals(CausalFacetOrder[i], facet, StringComparison.Ordinal)) return i;
        }

        return CausalFacetOrder.Count;
    }

    public const string PgPlanCaptureReadinessSql = """
        SELECT facet, is_satisfied, observed, detail, collection_time
        FROM (
            SELECT DISTINCT ON (facet)
                   facet, is_satisfied, observed, detail, collection_time
            FROM pg_plan_capture_readiness
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            ORDER BY facet, collection_time DESC
        ) AS latest
        ORDER BY CASE facet
                     WHEN 'extension_available' THEN 1
                     WHEN 'library_loaded'      THEN 2
                     WHEN 'capture_threshold'   THEN 3
                     WHEN 'plan_text_setting'   THEN 4
                     WHEN 'plan_attribution'    THEN 5
                     WHEN 'message_locale'      THEN 6
                     ELSE 7
                 END,
                 facet
        LIMIT $4
        """;

    /// <summary>#12361: the newest estimated (<c>generic</c>) plan stored for the server, as a UTC time, or null when it has none. Over the whole
    /// table by the server's index, not a window: the readiness tool names when an estimated plan last landed, however long ago.</summary>
    public const string LastGenericPlanSql = "SELECT max(collection_time) FROM pg_plan_capture WHERE server_id = $1 AND plan_source = 'generic'";

    public static async Task<DateTime?> GetLastGenericPlanTimeAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(LastGenericPlanSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime time ? DateTime.SpecifyKind(time, DateTimeKind.Utc) : null;
    }

    /// <summary>#12361: the server's <c>estimated_plans</c> switch (a server action, set with <c>set_server_action</c>). No row is off, as the gate reads it.</summary>
    public const string EstimatedPlansEnabledSql = "SELECT enabled FROM config.config_server_actions WHERE server_id = $1 AND action = 'estimated_plans'";

    public static async Task<bool> GetEstimatedPlansEnabledAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(EstimatedPlansEnabledSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    public static async Task<List<PgPlanCaptureReadinessRow>> GetPgPlanCaptureReadinessAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgPlanCaptureReadinessRow>();
        await using var command = postgres.CreateCommand(PgPlanCaptureReadinessSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, same convention as every other PostgreSQL read here: Npgsql
           does not reject Kind=Utc, it infers timestamptz, and PostgreSQL then resolves the comparison
           against these NAIVE timestamp columns at the store session's TimeZone — so east of UTC the window
           slides off the data and the read returns nothing at all. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgPlanCaptureReadinessRow(
                Facet: reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                /* An unreadable is_satisfied reads as NOT satisfied. Claiming readiness we cannot prove is
                   the failure direction that matters for a facet whose entire job is to be trusted. */
                IsSatisfied: !reader.IsDBNull(1) && reader.GetBoolean(1),
                Observed: reader.IsDBNull(2) ? null : reader.GetString(2),
                Detail: reader.IsDBNull(3) ? null : reader.GetString(3),
                CaptureTime: reader.IsDBNull(4)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc)));
        }

        return rows;
    }
}
