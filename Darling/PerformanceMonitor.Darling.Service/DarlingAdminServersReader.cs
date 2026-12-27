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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The read behind the web Manage Servers grid (#5239): every configured server, enabled or not, with the desktop window's facts.
/// <para>It left-joins the registry row onto <c>config.config_monitored_servers</c>, so a never-connected server still shows.
/// <c>list_servers</c> must keep filtering <c>WHERE s.is_enabled</c>, so it cannot serve this grid.</para>
/// <para><b>Credentials never leave the store.</b> The statement names its columns, none a credential (no <c>username</c>,
/// <c>encrypted_password</c> or remediation login), <c>auth</c> is a mode label, and every column is in the <c>viewer</c> role's grant
/// (<see cref="DarlingManagedRoles.ViewerRestrictedConfigTables"/>).</para>
/// <para>The browser computes nothing: status, auth and cost arrive as display words, rows in a total order.</para>
/// </summary>
internal static class DarlingAdminServersReader
{
    /// <summary>The route the Admin page's Servers tab reads.</summary>
    internal const string Route = "/api/admin/servers";

    /// <summary>
    /// Configured servers with their collected registry row (if any) and newest collection. $-free, so a
    /// test can pin the dialect ungated. The lateral probe is the per-server ordered descent of
    /// <see cref="DarlingDataReader.ServerListSql"/>.
    /// </summary>
    internal const string AdminServersSql = $"""
        SELECT
            c.server_id,
            c.name,
            c.host,
            c.database,
            c.read_only_intent,
            c.engine,
            c.port,
            c.auth,
            c.is_enabled,
            c.monthly_cost_usd,
            c.created_at,
            s.server_name,
            s.display_name,
            s.sql_major_version,
            s.postgres_major_version,
            s.sql_engine_edition,
            s.engine_kind,
            s.created_date,
            latest.collection_time AS last_collection,
            {DarlingDataReader.SameMachineAsColumnSql},
            {ConnectDownSinceSql.Healed} AS connect_down_since,
            {CollectionAttemptSql.Attempted} AS attempted
        FROM config.config_monitored_servers c
        LEFT JOIN servers s ON s.server_id = c.server_id
        LEFT JOIN LATERAL
        (
            SELECT cl.collection_time
            FROM v_collection_log cl
            WHERE cl.server_id = c.server_id
            AND   {CollectionRunSql.SuccessfulCollectorRun}
            ORDER BY cl.collection_time DESC
            LIMIT 1
        ) AS latest ON TRUE
        """;

    /// <summary>One configured server, as read: the config fields plus the collected registry row's, null when
    /// the server has not connected yet.</summary>
    internal sealed record Row(
        int ServerId,
        string Name,
        string Host,
        string? Database,
        bool ReadOnlyIntent,
        string? Engine,
        int Port,
        string? Auth,
        bool IsEnabled,
        decimal MonthlyCostUsd,
        DateTime CreatedAt,
        string? CollectedServerName,
        string? CollectedDisplayName,
        int? SqlMajorVersion,
        int? PostgresMajorVersion,
        int? SqlEngineEdition,
        string? EngineKind,
        DateTime? RegisteredAt,
        DateTime? LastCollection,
        IReadOnlyList<string>? SameMachineAs = null,
        DateTime? ConnectDownSince = null,
        bool Attempted = false);

    internal static async Task<List<Row>> ReadAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        await using var command = postgres.CreateCommand(AdminServersSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.GetBoolean(8),
                reader.GetDecimal(9),
                reader.GetDateTime(10),
                reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.IsDBNull(13) ? null : reader.GetInt32(13),
                reader.IsDBNull(14) ? null : reader.GetInt32(14),
                reader.IsDBNull(15) ? null : reader.GetInt32(15),
                reader.IsDBNull(16) ? null : reader.GetString(16),
                reader.IsDBNull(17) ? null : reader.GetDateTime(17),
                reader.IsDBNull(18) ? null : reader.GetDateTime(18),
                reader.IsDBNull(19) ? null : reader.GetFieldValue<string[]>(19),
                reader.IsDBNull(20) ? null : reader.GetDateTime(20),
                reader.GetBoolean(21)));
        }

        return rows;
    }

    /// <summary>The route's JSON body: <c>{server_count, servers[]}</c>, rows in the total order.</summary>
    internal static string Render(IReadOnlyList<Row> rows, DateTime nowUtc) =>
        JsonSerializer.Serialize(new { server_count = rows.Count, servers = Build(rows, nowUtc) }, McpHelpers.JsonOptions);

    /// <summary>
    /// The display-ready rows, ordered by display name (ordinal, ignoring case) then server name (ordinal), then server id -
    /// the order is total, so two servers that share a display name keep one order on every read.
    /// </summary>
    internal static List<AdminServerRow> Build(IReadOnlyList<Row> rows, DateTime nowUtc)
    {
        var built = rows.Select(r => (Id: r.ServerId, Row: ToAdminServerRow(r, nowUtc))).ToList();
        built.Sort((a, b) =>
        {
            var byDisplay = StringComparer.OrdinalIgnoreCase.Compare(a.Row.display_name, b.Row.display_name);
            if (byDisplay != 0) return byDisplay;
            var byName = string.CompareOrdinal(a.Row.server_name, b.Row.server_name);
            return byName != 0 ? byName : a.Id.CompareTo(b.Id);
        });
        return built.Select(x => x.Row).ToList();
    }

    internal static AdminServerRow ToAdminServerRow(Row r, DateTime nowUtc)
    {
        /* The storage name the collectors stamp when the server has connected; the same name derived from the
           config fields when it has not, so a not-yet-collected server is still named the way it will be. */
        var serverName = string.IsNullOrEmpty(r.CollectedServerName)
            ? ServerIdHelper.BuildStorageName(r.Host, r.Database, r.ReadOnlyIntent, r.Engine, r.Port)
            : r.CollectedServerName;

        /* The CONFIG name first, as the desktop Manage Servers window shows it, so a rename shows at once and not
           only after the server reconnects; the collected name only fills in a blank config name. */
        var displayName = !string.IsNullOrWhiteSpace(r.Name) ? r.Name
            : !string.IsNullOrEmpty(r.CollectedDisplayName) ? r.CollectedDisplayName
            : serverName;

        var engineKind = r.EngineKind
            ?? (MonitoredEngineKind.IsPostgres(r.Engine) ? MonitoredEngineKind.Postgres : MonitoredEngineKind.SqlServer);

        return new AdminServerRow
        {
            server_id = r.ServerId,
            server_name = serverName,
            display_name = displayName,
            engine = engineKind,
            engine_name = MonitoredEngineKind.IsKnown(engineKind)
                ? MonitoredEngineKind.DescribeEngineKind(engineKind, AzureResourceSettings.IsHorizonDbHost(r.Host))
                : engineKind.Trim(),
            version = MonitoredEngineVersion.DescribeEngineVersion(
                engineKind, r.SqlMajorVersion, r.PostgresMajorVersion, r.SqlEngineEdition,
                AzureResourceSettings.IsHorizonDbHost(r.Host)),
            freshness = DarlingMcpDataTools.FreshnessStatus(r.LastCollection, r.RegisteredAt, nowUtc, r.ConnectDownSince, r.Attempted),
            read_only = r.ReadOnlyIntent || serverName.EndsWith(":RO", StringComparison.Ordinal),
            last_collected = r.LastCollection?.ToString("o", CultureInfo.InvariantCulture),
            status = r.IsEnabled ? "Enabled" : "Disabled",
            auth = AuthLabel(r.Auth, engineKind),
            monthly_cost = CostLabel(r.MonthlyCostUsd),
            monthly_cost_usd = r.MonthlyCostUsd,
            added = r.CreatedAt.ToString("o", CultureInfo.InvariantCulture),
            same_machine_as = r.SameMachineAs is { Count: > 0 } peers ? string.Join(", ", peers) : null,
        };
    }

    /// <summary>
    /// The Auth column's words for a row of this engine. A PostgreSQL target stores the same "sql" mode as a SQL Server
    /// login, but "SQL Server" on a PostgreSQL row read as the wrong product, so it reads "Username and password".
    /// Every other mode reads as <see cref="AuthLabel(string?)"/>.
    /// </summary>
    internal static string? AuthLabel(string? auth, string engineKind) =>
        MonitoredEngineKind.IsPostgres(engineKind) && string.Equals(auth, "sql", StringComparison.OrdinalIgnoreCase)
            ? "Username and password"
            : AuthLabel(auth);

    /// <summary>The desktop's words for the stored mode; a mode this build does not know is shown as stored.</summary>
    internal static string? AuthLabel(string? auth) => auth switch
    {
        null or "" => null,
        _ when string.Equals(auth, "sql", StringComparison.OrdinalIgnoreCase) => "SQL Server",
        _ when string.Equals(auth, "integrated", StringComparison.OrdinalIgnoreCase) => "Windows",
        _ => auth,
    };

    /// <summary>"$1,234" (invariant culture, halves away from zero), always formatted like the desktop: 0 is
    /// "$0", 0.4 is "$0", -5 is "-$5". The stored column is NOT NULL, so there is no null case.</summary>
    internal static string CostLabel(decimal monthlyCostUsd) =>
        Math.Round(monthlyCostUsd, 0, MidpointRounding.AwayFromZero).ToString("$#,##0", CultureInfo.InvariantCulture);

    /// <summary>One grid row. Field names are the grid's column keys, except <see cref="server_id"/>.</summary>
    internal sealed class AdminServerRow
    {
        /// <summary>The configured server's id (<c>config_monitored_servers.server_id</c>), the handle the web's Edit action
        /// sends to the by-id read and the edit route (#5240). It is not a grid column and is not a credential: both routes
        /// check that the sign-in may edit before they look at the id.</summary>
        public int server_id { get; init; }

        public string server_name { get; init; } = "";
        public string display_name { get; init; } = "";
        public string engine { get; init; } = "";

        /// <summary>The words the Engine column shows for <see cref="engine"/>. A token this build does not know is shown as stored.</summary>
        public string engine_name { get; init; } = "";
        public string version { get; init; } = "";
        public string freshness { get; init; } = "";
        public bool read_only { get; init; }
        public string? last_collected { get; init; }
        public string status { get; init; } = "";
        public string? auth { get; init; }
        public string? monthly_cost { get; init; }

        /// <summary>The figure behind <see cref="monthly_cost"/>, for the column's sort only.</summary>
        public decimal monthly_cost_usd { get; init; }
        public string added { get; init; } = "";

        /// <summary>The other enabled registrations that last reported this machine's identity (#6351), joined for the grid; null when
        /// there are none. Worked out at read, never stored. An agent-scoped notification route on one does not cover the other.</summary>
        public string? same_machine_as { get; init; }
    }
}
