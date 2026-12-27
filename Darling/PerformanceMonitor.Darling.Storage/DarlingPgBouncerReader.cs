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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the three PgBouncer tables (#12844). Every window is (start, end]: <c>$1</c> is the server, <c>$2</c> the start and
/// <c>$3</c> the end.
/// </summary>
public static class DarlingPgBouncerReader
{
    /// <summary>The most points the waiting series holds.</summary>
    public const int MaxWaitingPoints = 120;

    /// <summary>A newest run older than this is stale. The pools are read every minute.</summary>
    public static readonly TimeSpan StaleAfter = TimeSpan.FromMinutes(5);

    /// <summary>Why no console of the newest run answered. A precondition is one a person can fix. <see cref="Line"/> is the short text
    /// a screen shows above older data.</summary>
    public sealed record ConsoleFailure(bool IsPrecondition, string Message, string Line, DateTime FailedAtUtc);

    /// <summary>The newest run in which a console answered, empty when none did, and the failure when the newest run is a later one.</summary>
    public sealed record PoolsView(List<PoolRow> Rows, ConsoleFailure? Failure);

    /// <summary>The addresses whose port several PgBouncer processes share. <see cref="Line"/> and <see cref="Message"/> say why they have no
    /// traffic, <see cref="FiguresLine"/> and <see cref="FiguresMessage"/> that their other figures are of one process.</summary>
    public sealed record SharedPort(IReadOnlyList<string> Addresses, string Line, string Message, string FiguresLine, string FiguresMessage);

    /// <summary>The shared-port addresses of an answer, or null when there is none.</summary>
    public static SharedPort? SharedPorts(IReadOnlyList<ConsoleRow> consoles)
    {
        var shared = consoles.Where(c => c.SharesPort).Select(c => c.Address).ToList();
        if (shared.Count == 0)
        {
            return null;
        }

        return new SharedPort(
            shared,
            shared.Count == consoles.Count
                ? "No traffic: several PgBouncer processes share one port (so_reuseport)."
                : string.Create(CultureInfo.InvariantCulture, $"No traffic for {shared.Count} of {consoles.Count} addresses that share a port (so_reuseport)."),
            "With so_reuseport on, each sign-in can reach another PgBouncer process, and each process has its own totals. "
            + "Give each process its own port and list one address per process in pgBouncer in darling.json. "
            + "Traffic returns when no sample of the window was taken with so_reuseport on.",
            shared.Count == consoles.Count
                ? "Pools, waiting and clients are of one PgBouncer process of several (so_reuseport)."
                : string.Create(CultureInfo.InvariantCulture, $"For {shared.Count} of {consoles.Count} addresses, the figures are of one process of several (so_reuseport)."),
            "With so_reuseport on, each read reaches one of the PgBouncer processes that share the port. The pools, the clients waiting, "
            + "the client counts and the client list are of that process only, so the address can have more, and two reads can differ. "
            + "Give each process its own port and list one address per process in pgBouncer in darling.json.");
    }

    /// <summary>What a list cut at the row limit says, or empty text when it holds every row.</summary>
    public static string CutNote(int shown, long total, string what) =>
        total > shown ? string.Create(CultureInfo.InvariantCulture, $"Showing {shown} of {total} {what}.") : "";

    /// <summary>What the client list says when the console listed more clients than were read.</summary>
    public const string ClientsTruncatedNote = "Client counts are too low: PgBouncer has more clients than one read holds.";

    /// <summary>The pools of a run without its total rows, the most waiting first.</summary>
    public static List<PoolRow> OrderPools(IEnumerable<PoolRow> rows) =>
        rows.Where(p => !p.IsTotal)
            .OrderByDescending(p => p.ClientsWaiting ?? 0)
            .ThenByDescending(p => p.ClientsActive ?? 0)
            .ThenBy(p => p.Address, StringComparer.Ordinal)
            .ThenBy(p => p.Database, StringComparer.Ordinal)
            .ThenBy(p => p.Username, StringComparer.Ordinal)
            .ToList();

    /// <summary>The failure when no console of the newest run answered, or null when at least one did.</summary>
    public static ConsoleFailure? NoConsoleAnswered(string server, IReadOnlyList<PoolRow> newest)
    {
        var consoles = newest.Where(p => p.IsTotal).ToList();
        if (consoles.Count == 0 || consoles.Any(c => c.ConsoleStatus == "ok"))
        {
            return null;
        }

        var at = newest[0].CollectionTimeUtc;
        var said = string.Join(" ", consoles.Select(c => c.ConsoleMessage).Where(m => !string.IsNullOrEmpty(m)).Distinct());

        /* A refused login is the one a person can fix, so it wins over a mix of failures, as the collector's run status does. */
        if (consoles.Any(c => c.ConsoleStatus == "refused_login"))
        {
            return new ConsoleFailure(
                true, $"PgBouncer refused the login for {server}. The login must be in stats_users or admin_users of pgbouncer.ini. {said}".TrimEnd(),
                "PgBouncer refused the login in the newest run. Older data is shown.", at);
        }

        if (consoles.All(c => c.ConsoleStatus == "no_console"))
        {
            return new ConsoleFailure(
                true, $"The PgBouncer address of {server} answered and is not PgBouncer's admin console. {said}".TrimEnd(),
                "The newest run found no PgBouncer console. Older data is shown.", at);
        }

        return new ConsoleFailure(
            false, $"PgBouncer did not answer the read for {server}. {said}".TrimEnd(),
            "PgBouncer did not answer in the newest run. Older data is shown.", at);
    }

    /// <summary>What an address with no stored sample says when the newest run left no error.</summary>
    public static string NoSample(string server) => $"No PgBouncer sample is stored for {server} in this window.";

    /// <summary>What stands beside the pools, or in their place, when the newest run's row could not be read (#13660).</summary>
    public const string RunUnread = "The newest run could not be read, so its error is not known.";

    /// <summary>A pool's PostgreSQL host and port as one text, an IPv6 host in brackets.</summary>
    public static string? Backend(string? host, int? port)
    {
        if (host is null) return null;
        var listed = host.Contains(':', StringComparison.Ordinal) ? "[" + host + "]" : host;
        return port is { } p ? listed + ":" + p.ToString(CultureInfo.InvariantCulture) : listed;
    }

    /// <summary>Whether a PgBouncer address is stored for the server.</summary>
    public static async Task<bool> HasAddressAsync(NpgsqlDataSource dataSource, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            "SELECT pgbouncer_addresses FROM config.config_monitored_servers WHERE server_id = $1");
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is string addresses && !string.IsNullOrWhiteSpace(addresses);
    }

    /// <summary>The status and text of the pools collector's newest run up to <paramref name="endUtc"/>, or null when none ran.</summary>
    public static async Task<(string Status, string? Error)?> GetNewestRunAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = dataSource.CreateCommand(
            @"SELECT status, error_message
              FROM collection_log
              WHERE server_id = $1 AND collector_name = 'pg_pgbouncer_pools' AND collection_time <= $2
              ORDER BY collection_time DESC, log_id DESC
              LIMIT 1");
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return (reader.IsDBNull(0) ? string.Empty : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    /// <summary>One row of the newest pools run, a console's total row or a pool.</summary>
    public sealed record PoolRow(
        DateTime CollectionTimeUtc, string Address, bool IsTotal, string? ConsoleStatus, string? ConsoleMessage, string? Database,
        string? Username, string? PoolMode, long? ClientsActive, long? ClientsWaiting, long? MaxWaitUs, long? ServersActive,
        long? ServersIdle, long? ServersUsed, long? ServersTested, long? ServersLogin, string? BackendHost, int? BackendPort,
        long? PoolSize, bool? Paused);

    /// <summary>An address's newest total row in the window.</summary>
    public sealed record ConsoleRow(
        string Address, string? Status, string? Message, string? Version, long? Clients, long? MaxClientConn,
        long? DefaultPoolSize, DateTime SeenAtUtc, bool SharesPort = false);

    public sealed record WaitingPoint(DateTime TimeUtc, long ClientsWaiting, long? MaxWaitUs);

    public sealed record TrafficRow(
        string Address, string? Database, double? QueriesPerSecond, double? TransactionsPerSecond, double? AvgQueryUs,
        double? AvgTransactionUs, double? AvgWaitUs, long? ReceivedBytes, long? SentBytes, long? ClientLogins);

    public sealed record ClientRow(
        string Address, string? State, string? Database, string? Username, string? Application, string? ClientAddr, long Clients,
        long? MaxWaitUs, bool IsOther);

    /// <summary>The largest rows of the newest clients run. <see cref="CollectedAtUtc"/> is null when no run is stored in the window.</summary>
    public sealed record ClientPage(
        IReadOnlyList<ClientRow> Rows, long GroupsTotal, long RowsTotal = 0, DateTime? CollectedAtUtc = null, bool Truncated = false);

    public sealed record TrafficPage(IReadOnlyList<TrafficRow> Rows, long Total);

    public const string NewestPoolsSql = """
        SELECT
            p.collection_time, p.pgbouncer_address, p.is_total, p.console_status, p.console_message, p.database_name, p.username,
            p.pool_mode, p.clients_active, p.clients_waiting, p.max_wait_us, p.servers_active, p.servers_idle, p.servers_used,
            p.servers_tested, p.servers_login, p.backend_host, p.backend_port, p.pool_size, p.paused
        FROM pg_pgbouncer_pools AS p
        WHERE p.server_id = $1
        AND   p.collection_time = (
                  SELECT MAX(n.collection_time)
                  FROM pg_pgbouncer_pools AS n
                  WHERE n.server_id = $1
                  AND   n.collection_time > $2
                  AND   n.collection_time <= $3)
        ORDER BY p.pgbouncer_address
        """;

    /// <summary><see cref="NewestPoolsSql"/> for the newest run in which a console answered.</summary>
    public static readonly string AnsweredPoolsSql = NewestPoolsSql.Replace(
        "AND   n.collection_time <= $3)", "AND   n.collection_time <= $3 AND n.is_total AND n.console_status = 'ok')", StringComparison.Ordinal);

    /// <summary>The addresses of the newest run. Each run writes a total row for every address set, so an address without one is no longer
    /// set. An address that answered with no pool has 0 clients. One that did not answer has none known.</summary>
    public const string ConsolesSql = """
        WITH newest AS (
            SELECT
                t.pgbouncer_address, t.console_status, t.console_message, t.version, t.max_client_conn, t.default_pool_size,
                t.collection_time
            FROM pg_pgbouncer_pools AS t
            WHERE t.server_id = $1
            AND   t.is_total
            AND   t.collection_time = (
                      SELECT MAX(r.collection_time)
                      FROM pg_pgbouncer_pools AS r
                      WHERE r.server_id = $1
                      AND   r.collection_time > $2
                      AND   r.collection_time <= $3))
        SELECT
            n.pgbouncer_address, n.console_status, n.console_message, n.version,
            CASE WHEN n.console_status = 'ok' THEN COALESCE((
                SELECT SUM(COALESCE(p.clients_active, 0) + COALESCE(p.clients_waiting, 0))
                FROM pg_pgbouncer_pools AS p
                WHERE p.server_id = $1
                AND   p.collection_time = n.collection_time
                AND   p.pgbouncer_address = n.pgbouncer_address
                AND   NOT p.is_total), 0)::bigint END,
            n.max_client_conn, n.default_pool_size, n.collection_time,
            EXISTS (
                SELECT 1
                FROM pg_pgbouncer_pools AS s
                WHERE s.server_id = $1
                AND   s.collection_time > $2
                AND   s.collection_time <= $3
                AND   s.pgbouncer_address = n.pgbouncer_address
                AND   s.is_total
                AND   s.so_reuseport)
        FROM newest AS n
        ORDER BY n.pgbouncer_address
        """;

    /// <summary><c>$4</c> is the seconds one point covers. A run where no console answered is left out, so it stays a gap.</summary>
    public const string WaitingSql = """
        WITH runs AS (
            SELECT
                p.collection_time,
                COALESCE(SUM(p.clients_waiting) FILTER (WHERE NOT p.is_total), 0)::bigint AS clients_waiting,
                COALESCE(MAX(p.max_wait_us) FILTER (WHERE NOT p.is_total), 0) AS max_wait_us
            FROM pg_pgbouncer_pools AS p
            WHERE p.server_id = $1
            AND   p.collection_time > $2
            AND   p.collection_time <= $3
            GROUP BY p.collection_time
            HAVING bool_or(p.console_status = 'ok'))
        SELECT MAX(r.collection_time), MAX(r.clients_waiting), MAX(r.max_wait_us)
        FROM runs AS r
        GROUP BY LEAST(FLOOR(EXTRACT(EPOCH FROM (r.collection_time - $2)) / $4)::int, 119)
        ORDER BY 1
        """;

    /// <summary>
    /// The difference between neighbouring rows of one address and database. A pair in which any total went down is a restart
    /// and counts as nothing. A rate divides by the seconds of the pairs that carried its total. An address whose
    /// port several processes share is left out, because its totals come from different processes. <c>$4</c> is the row limit.
    /// </summary>
    public const string TrafficSql = """
        WITH rows AS (
            SELECT
                s.pgbouncer_address, s.database_name,
                EXTRACT(EPOCH FROM (s.collection_time - LAG(s.collection_time) OVER w)) AS secs,
                s.transactions - LAG(s.transactions) OVER w AS xacts,
                s.queries - LAG(s.queries) OVER w AS queries,
                s.server_assignments - LAG(s.server_assignments) OVER w AS assignments,
                s.received_bytes - LAG(s.received_bytes) OVER w AS received,
                s.sent_bytes - LAG(s.sent_bytes) OVER w AS sent,
                s.transaction_time_us - LAG(s.transaction_time_us) OVER w AS xact_us,
                s.query_time_us - LAG(s.query_time_us) OVER w AS query_us,
                s.wait_time_us - LAG(s.wait_time_us) OVER w AS wait_us,
                s.client_logins - LAG(s.client_logins) OVER w AS logins
            FROM pg_pgbouncer_stats AS s
            WHERE s.server_id = $1
            AND   s.collection_time > $2
            AND   s.collection_time <= $3
            AND   NOT EXISTS (
                      SELECT 1
                      FROM pg_pgbouncer_pools AS t
                      WHERE t.server_id = $1
                      AND   t.collection_time > $2
                      AND   t.collection_time <= $3
                      AND   t.pgbouncer_address = s.pgbouncer_address
                      AND   t.is_total
                      AND   t.so_reuseport)
            WINDOW w AS (PARTITION BY s.pgbouncer_address, s.database_name ORDER BY s.collection_time)),
        pairs AS (
            SELECT *,
                COALESCE(LEAST(xacts, queries, assignments, received, sent, xact_us, query_us, wait_us, logins) < 0, false) AS restarted
            FROM rows)
        SELECT
            pgbouncer_address,
            database_name,
            (SUM(queries) FILTER (WHERE NOT restarted)
                / NULLIF(SUM(secs) FILTER (WHERE NOT restarted AND queries IS NOT NULL), 0))::float8 AS queries_per_second,
            (SUM(xacts) FILTER (WHERE NOT restarted)
                / NULLIF(SUM(secs) FILTER (WHERE NOT restarted AND xacts IS NOT NULL), 0))::float8 AS transactions_per_second,
            (SUM(query_us) FILTER (WHERE NOT restarted AND queries IS NOT NULL)
                / NULLIF(SUM(queries) FILTER (WHERE NOT restarted AND query_us IS NOT NULL), 0))::float8,
            (SUM(xact_us) FILTER (WHERE NOT restarted AND xacts IS NOT NULL)
                / NULLIF(SUM(xacts) FILTER (WHERE NOT restarted AND xact_us IS NOT NULL), 0))::float8,
            (SUM(wait_us) FILTER (WHERE NOT restarted AND xacts IS NOT NULL)
                / NULLIF(SUM(xacts) FILTER (WHERE NOT restarted AND wait_us IS NOT NULL), 0))::float8,
            (SUM(received) FILTER (WHERE NOT restarted))::bigint,
            (SUM(sent) FILTER (WHERE NOT restarted))::bigint,
            (SUM(logins) FILTER (WHERE NOT restarted))::bigint,
            COUNT(*) OVER ()
        FROM pairs
        GROUP BY pgbouncer_address, database_name
        ORDER BY queries_per_second DESC NULLS LAST, transactions_per_second DESC NULLS LAST, pgbouncer_address, database_name
        LIMIT $4
        """;

    /// <summary>The newest clients run in the window. A run without a client has one row with no address. The rows are picked by size, and the rest rows come last. <c>$4</c> is the row limit.</summary>
    public const string ClientsSql = """
        WITH newest AS (
            SELECT c.*
            FROM pg_pgbouncer_clients AS c
            WHERE c.server_id = $1
            AND   c.collection_time = (
                      SELECT MAX(n.collection_time)
                      FROM pg_pgbouncer_clients AS n
                      WHERE n.server_id = $1
                      AND   n.collection_time > $2
                      AND   n.collection_time <= $3)),
        run AS (
            SELECT
                MAX(a.collected_at) AS collected_at, SUM(a.total)::bigint AS groups_total, SUM(a.stored)::bigint AS rows_total,
                bool_or(a.cut) AS rows_cut
            FROM (
                SELECT
                    MAX(collection_time) AS collected_at, MAX(groups_total) AS total, COUNT(*) FILTER (WHERE clients > 0) AS stored,
                    bool_or(rows_cut) AS cut
                FROM newest
                GROUP BY pgbouncer_address) AS a)
        SELECT p.*
        FROM (
            SELECT
                n.pgbouncer_address, n.state, n.database_name, n.username, n.application_name, n.client_addr, n.clients, n.max_wait_us,
                n.is_other, r.groups_total, r.rows_total, r.collected_at, r.rows_cut
            FROM run AS r
            LEFT JOIN newest AS n ON n.clients > 0
            ORDER BY n.clients DESC, n.pgbouncer_address, n.database_name, n.username, n.application_name, n.client_addr, n.state
            LIMIT $4) AS p
        ORDER BY p.is_other, p.clients DESC, p.pgbouncer_address, p.database_name, p.username, p.application_name, p.client_addr, p.state
        """;

    /// <summary>The pools to show: the newest run, or the newest answered one when no console of the newest run answered.</summary>
    public static async Task<PoolsView> GetPoolsViewAsync(
        NpgsqlDataSource dataSource, int serverId, string server, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var newest = await PoolsAsync(dataSource, NewestPoolsSql, serverId, startUtc, endUtc, cancellationToken);
        return NoConsoleAnswered(server, newest) is { } failure
            ? new PoolsView(await PoolsAsync(dataSource, AnsweredPoolsSql, serverId, startUtc, endUtc, cancellationToken), failure)
            : new PoolsView(newest, null);
    }

    private static Task<List<PoolRow>> PoolsAsync(
        NpgsqlDataSource dataSource, string sql, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        ReadAsync(dataSource, sql, serverId, startUtc, endUtc, null, r => new PoolRow(
            Utc(r, 0), r.GetString(1), r.GetBoolean(2), Text(r, 3), Text(r, 4), Text(r, 5), Text(r, 6), Text(r, 7), Number(r, 8),
            Number(r, 9), Number(r, 10), Number(r, 11), Number(r, 12), Number(r, 13), Number(r, 14), Number(r, 15), Text(r, 16),
            r.IsDBNull(17) ? null : r.GetInt32(17), Number(r, 18), r.IsDBNull(19) ? null : r.GetBoolean(19)), cancellationToken);

    public static Task<List<ConsoleRow>> GetConsolesAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadAsync(dataSource, ConsolesSql, serverId, startUtc, endUtc, null, r => new ConsoleRow(
            r.GetString(0), Text(r, 1), Text(r, 2), Text(r, 3), Number(r, 4), Number(r, 5), Number(r, 6), Utc(r, 7), r.GetBoolean(8)), cancellationToken);

    public static Task<List<WaitingPoint>> GetWaitingAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadAsync(
            dataSource, WaitingSql, serverId, startUtc, endUtc, (endUtc - startUtc).TotalSeconds / MaxWaitingPoints,
            r => new WaitingPoint(Utc(r, 0), r.GetInt64(1), Number(r, 2)), cancellationToken);

    public static async Task<TrafficPage> GetTrafficAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = await ReadAsync(dataSource, TrafficSql, serverId, startUtc, endUtc, limit, r => (
            Row: new TrafficRow(
                r.GetString(0), Text(r, 1), Real(r, 2), Real(r, 3), Real(r, 4), Real(r, 5), Real(r, 6), Number(r, 7), Number(r, 8),
                Number(r, 9)),
            Total: r.GetInt64(10)), cancellationToken);

        return new TrafficPage(rows.ConvertAll(x => x.Row), rows.Count == 0 ? 0 : rows[0].Total);
    }

    public static async Task<ClientPage> GetClientsAsync(
        NpgsqlDataSource dataSource, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = await ReadAsync(dataSource, ClientsSql, serverId, startUtc, endUtc, limit, r => (
            Row: r.IsDBNull(0) ? null : new ClientRow(
                r.GetString(0), Text(r, 1), Text(r, 2), Text(r, 3), Text(r, 4), Text(r, 5), r.GetInt64(6), Number(r, 7),
                r.GetBoolean(8)),
            Groups: Number(r, 9) ?? 0,
            Stored: Number(r, 10) ?? 0,
            At: r.IsDBNull(11) ? (DateTime?)null : Utc(r, 11),
            Cut: !r.IsDBNull(12) && r.GetBoolean(12)), cancellationToken);

        return rows.Count == 0
            ? new ClientPage([], 0)
            : new ClientPage(rows.Select(x => x.Row).OfType<ClientRow>().ToList(), rows[0].Groups, rows[0].Stored, rows[0].At, rows[0].Cut);
    }

    private static async Task<List<T>> ReadAsync<T>(
        NpgsqlDataSource dataSource, string sql, int serverId, DateTime startUtc, DateTime endUtc, object? fourth,
        Func<NpgsqlDataReader, T> map, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        if (fourth is not null)
        {
            command.Parameters.AddWithValue(fourth);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = new List<T>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(map(reader));
        }

        return rows;
    }

    private static DateTime Utc(NpgsqlDataReader reader, int ordinal) => DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);

    private static string? Text(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static long? Number(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt64(ordinal);

    private static double? Real(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetDouble(ordinal);
}
