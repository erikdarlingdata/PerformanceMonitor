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
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Per-server runtime state the collection loop carries: the resolved connection string, the probed target facts (the same
/// detection Lite's ServerManager runs), and the shared-identity server id.
/// </summary>
public sealed class ServerRuntime
{
    public required MonitoredServer Config { get; init; }

    public required string ConnectionString { get; init; }

    public required CollectorTargetInfo Target { get; init; }

    /// <summary>host[:database][:RO] — the shared identity rule, hashed to <see cref="ServerId"/>.</summary>
    public required string StorageName { get; init; }

    public required int ServerId { get; init; }

    /// <summary>
    /// #6771: this server's own plan-capture setting (<see cref="MonitoredServer.CapturePlans"/>): null uses the service-wide setting.
    /// Settable because the worker refreshes it on every registry reload: a plan-capture edit must not reconnect the server.
    /// </summary>
    public bool? CapturePlans { get; set; }

    /// <summary>
    /// The database this connection landed in (<c>DB_NAME()</c>, or <c>current_database()</c> on PostgreSQL), or null when the probe
    /// did not return it (#2228). It differs from <c>Config.Database</c>, which is what the registration asked for: a missing or
    /// overridden Initial Catalog lands elsewhere and stores that database's rows under this registration's identity (#2220).
    /// </summary>
    public string? ConnectedDatabase { get; init; }

    /// <summary>#6285: the machine and instance the SQL Server calls itself (<c>SERVERPROPERTY('ServerName')</c>), read by the
    /// same detection query; null on an Azure SQL Database, which names no machine of its own. #6339: on PostgreSQL, the cluster's
    /// <c>system_identifier</c>, a colon and the server port, or null when the role may not read it.</summary>
    public string? MachineIdentity { get; init; }

    public bool HasMsdbAccess { get; init; }

    /// <summary>
    /// True once the ensure of the server-scoped client-timeout session has dropped and recreated a session of that name that had
    /// another definition (#5640). Per connection: a recreated session that still reads as another definition is not dropped again.
    /// </summary>
    public bool AttentionXeDefinitionReplaced { get; set; }

    public bool IsAwsRds { get; init; }

    /// <summary>
    /// <c>SERVERPROPERTY('IsHadrEnabled')</c>, null when unknown (#14704). Settable because a restart can change it while this
    /// runtime stays: the worker reads it again when it sees the instance's identity move.
    /// </summary>
    public bool? IsHadrEnabled { get; set; }

    /// <summary>
    /// The raw SERVERPROPERTY('EngineEdition') value from the detection probe, carried whole so the servers registry records the real
    /// edition, not just the 5/8 classification booleans on <see cref="Target"/>.
    /// </summary>
    public int EngineEdition { get; init; }

    /// <summary>#6893: <c>SERVERPROPERTY('Edition')</c> (for example <c>Web Edition (64-bit)</c>), or null when the probe did not read it. Web and Standard
    /// share EngineEdition 2, so the add-server result line names the edition from this text.</summary>
    public string? EditionName { get; init; }

    /// <summary>
    /// The <c>pg_extension</c> row for <c>pg_stat_statements</c> in the connected database (#3830). Default
    /// <see cref="PgExtensionRowObservation.NotObserved"/> (SQL Server, hand-built runtimes) means "no answer", not "no row".
    /// Nothing may gate on it: it only moves on reconnect (#2559).
    /// </summary>
    public PgExtensionRowObservation PgStatStatementsExtension { get; init; }
}

/// <summary>
/// Opens the first connection to a monitored server and probes the target facts the collector definitions branch on. The
/// detection query is verbatim from Lite's ServerManager, so both SKUs classify a server identically.
/// </summary>
public static class DarlingServerConnector
{
    /* The scalar detection query - verbatim (modulo whitespace) from Lite's ServerManager
       connectivity check. Deliberately NO FROM sys.dm_os_sys_info: that DMV requires VIEW DATABASE
       STATE, which an Azure SQL DB monitoring login often lacks, so edition detection must not
       depend on it (#1535). sqlserver_start_time - the one column that needs the DMV - is not read
       here (the service never surfaces a start time), so unlike Lite/Dashboard no best-effort
       start-time read is needed. Columns: 0 sql_version, 1 major_version, 2 utc_offset,
       3 engine_edition, 4 is_aws_rds, 5 has_msdb_access, 6 connected_database (#2228), 7 server_name (#6285), 8 edition_name (#6893),
       9 is_cloud_sql (#13192), 10 is_hadr_enabled (#14704).

       #2228 — connected_database is DB_NAME(): the database this connection ACTUALLY reached, which is not
       necessarily the one the registration names. An Initial Catalog that is absent, misspelled or overridden
       lands somewhere else, and every collected row is then stored under this registration's identity while
       describing a different database. DB_NAME() keeps this query's no-permission property: it needs no DMV,
       so it does not reintroduce the VIEW DATABASE STATE dependency #1535 removed. APPENDED, because every
       read above is positional and inserting a column mid-list shifts five other fields onto wrong values.

       Comments inside these probe strings stay to one short line each: the text is sent to the monitored
       server on every connect, so the reasoning belongs here rather than on the wire. */
    public const string DetectionQueryText = @"
SELECT /* PerformanceMonitorLite */
    @@VERSION AS sql_version,
    COALESCE(CONVERT(integer, SERVERPROPERTY('ProductMajorVersion')), CONVERT(integer, PARSENAME(CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion')), 4))) AS major_version,
    DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()) AS utc_offset_minutes,
    CONVERT(integer, SERVERPROPERTY('EngineEdition')) AS engine_edition,
    CASE WHEN DB_ID('rdsadmin') IS NOT NULL THEN 1 ELSE 0 END AS is_aws_rds,
    HAS_DBACCESS(N'msdb') AS has_msdb_access,
    /* #2228: which database this connection actually landed in. Appended; see the comment above. */
    DB_NAME() AS connected_database,
    /* #6285: the machine and instance the server calls itself, appended like the column above. */
    CONVERT(nvarchar(128), SERVERPROPERTY('ServerName')) AS server_name,
    /* #6893: Web and Standard share EngineEdition 2, so RDS Web and Express is told apart by the edition name. */
    CONVERT(nvarchar(128), SERVERPROPERTY('Edition')) AS edition_name,
    /* #13192: Google Cloud SQL for SQL Server. */
    CASE WHEN DB_ID('" + PerformanceMonitor.Common.VendorControlledDatabase.CloudSqlAdmin + @"') IS NOT NULL THEN 1 ELSE 0 END AS is_cloud_sql,
    /* #14704: Always On is on, off, or NULL for unknown. */
    " + AlwaysOnOffRule.PropertySql + @" AS is_hadr_enabled";

    /// <summary>Reads <see cref="ServerRuntime.IsHadrEnabled"/> again on a connected server (#14704).</summary>
    internal static async Task<bool?> ReadIsHadrEnabledAsync(ServerRuntime runtime, CancellationToken cancellationToken)
    {
        using var connection = new SqlConnection(runtime.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        using var command = new SqlCommand("SELECT /* PerformanceMonitorLite */ " + AlwaysOnOffRule.PropertySql + ";", connection) { CommandTimeout = 30 };
        return await command.ExecuteScalarAsync(cancellationToken) is int value ? value == 1 : null;
    }

    /// <summary>
    /// The message to raise when a registration is connected to a database it does not name, or null (#2228). Silent unless
    /// both sides name one: a registration with no <c>database</c> lands wherever the login defaults. Case-insensitive, as
    /// SQL Server database names are. It does not say "N copies": one registration cannot know whether a sibling collides.
    /// </summary>
    public static string? DescribeDatabaseMismatch(string? registeredDatabase, string? connectedDatabase, string displayName)
    {
        if (string.IsNullOrWhiteSpace(registeredDatabase) || string.IsNullOrWhiteSpace(connectedDatabase))
        {
            return null;
        }

        if (string.Equals(registeredDatabase.Trim(), connectedDatabase.Trim(), StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        return $"Registration '{displayName}' is registered for database '{registeredDatabase}' but its connection " +
               $"landed in '{connectedDatabase}'. Everything collected under this registration describes " +
               $"'{connectedDatabase}', stored under this registration's identity. So if another registration " +
               $"names '{connectedDatabase}', both are collecting the same database and its history is duplicated " +
               "under two identities. Check this server's Initial Catalog / database setting in the Viewer's " +
               "Manage Servers, or the 'database' field for it in darling.json.";
    }

    /// <summary>
    /// #6254: the connection string for the server's Query Store replica, null when none is set. The same secret resolution as
    /// <see cref="ResolveConnectionString"/>; the builder is <see cref="MonitoredServerConnection.BuildQueryStoreReplicaConnectionString"/>.
    /// </summary>
    public static string? ResolveQueryStoreReplicaConnectionString(
        MonitoredServer config, bool isAzureSqlDatabase, ILogger? logger = null, IPasswordKeyRing? ring = null) =>
        /* The builder takes the replica from the identity the password seal opens with and resolves the password itself (a stored
           reference only when darling.json declares it), and returns null for an Azure SQL Database. */
        MonitoredServerConnection.BuildQueryStoreReplicaConnectionString(config, isAzureSqlDatabase, ring);

    /// <param name="ring">The key a saved password opens with. Null is the process's <see cref="DarlingPasswordKey.Current"/>, which the
    /// service sets at its start. A command line verb passes the ring it opened from the key file (#12008), because nothing sets
    /// <c>Current</c> in that process.</param>
    public static string ResolveConnectionString(MonitoredServer config, ILogger? logger = null, IPasswordKeyRing? ring = null)
    {
        string? password = null;
        if (config.RequiresResolvedSecret)
        {
            /* SQL auth (password) and service principal (client secret) both resolve their secret here from
               EncryptedPassword; managed identity and integrated resolve none. #3484. */
            /* #5366: one dispatch on every platform. A reference or a sealed value resolves anywhere; an old-format
               DPAPI value opens only on Windows and says so on any other platform. The password slot takes the same
               env:/file: references as everywhere else (#1804); a literal still works and still warns below. */
            password = DarlingSecrets.ResolvePassword(config, out var usedPlaintext, ring);

            if (usedPlaintext)
            {
                logger?.LogWarning(
                    "Server '{Server}' uses a plaintext password in darling.json — run --encrypt-password and switch to encryptedPassword, or reference it via env:/file:.",
                    config.DisplayName);
            }
        }

        WarnIfRemediationCredentialIsInert(config, logger);

        return MonitoredServerConnection.BuildConnectionString(config, password);
    }

    /// <summary>
    /// Says at connect that a remediation login is inert until the server's action switch is on, or that only half of the
    /// credential is set (#2138, #6263, #5632). Once per connect, not per sweep (#2255).
    /// </summary>
    internal static void WarnIfRemediationCredentialIsInert(MonitoredServer config, ILogger? logger)
    {
        var username = !string.IsNullOrWhiteSpace(config.RemediationUsername);
        var secret = !string.IsNullOrWhiteSpace(config.RemediationEncryptedPassword);

        if (username ^ secret)
        {
            logger?.LogWarning(
                "Server '{Server}' has only one half of a remediation credential ({Half} is set, the other is not), so it counts as unarmed. Both remediationUsername and remediationEncryptedPassword are required.",
                config.DisplayName,
                username ? "remediationUsername" : "remediationEncryptedPassword");
            return;
        }

        if (username && secret)
        {
            /* Plan force, unforce and eviction are SQL Server only (Query Store and the plan cache), so a PostgreSQL
               target's login serves kill_session alone (#6263). */
            if (config.IsPostgres)
            {
                logger?.LogInformation(
                    "Server '{Server}' has a remediation login. On a PostgreSQL server Darling uses it only to end a session (kill_session), and only when that server's kill_session switch is on. The monitoring login stays read-only.",
                    config.DisplayName);
                return;
            }

            logger?.LogInformation(
                "Server '{Server}' has a remediation login. Darling uses it only for the server actions an agent asks for at Level 3 (force or unforce a plan, evict a cached plan, kill a session), and only for an action whose switch is on for this server. The monitoring login stays read-only.",
                config.DisplayName);
        }
    }

    /* The PostgreSQL detection query. Deliberately built only from surfaces a pg_monitor-grade login
       can read on Amazon Aurora, verified against live 16.11 and 17.7 clusters:

         current_setting('server_version_num') -> 160011 / 170007, so the major is a division rather
           than string parsing (version() text formatting has changed across releases).
         pg_is_in_recovery()                   -> reader vs writer. On Aurora every reader endpoint is
           its own instance with its own statistics, so this is identity, not a routing hint.

       The Aurora marker is NOT here. It used to be a pg_proc lookup on this query and was wrong on real
       Aurora (#2340) — it now lives in PostgresAuroraProbeQueryText, which CALLS the function instead.

       No timezone offset column: unlike SQL Server's DATEDIFF-on-GETDATE idiom, Postgres timestamps
       here are read as-is and the store's convention is naive UTC either way. */
    public const string PostgresDetectionQueryText = @"
SELECT
    pg_catalog.version() AS server_version_text,
    pg_catalog.current_setting('server_version_num')::int OPERATOR(pg_catalog./) 10000 AS major_version,
    pg_catalog.pg_is_in_recovery() AS is_in_recovery,
    pg_catalog.current_setting('server_version_num')::int AS server_version_num,
    -- #2228: which database this connection actually landed in. Appended; see the comment above.
    pg_catalog.current_database() AS connected_database,
    -- #3830: the pg_stat_statements catalog version in THIS database, or NULL when pg_extension has no
    -- row for it. A column on the read that was already being made rather than a probe of its own: one
    -- scalar on one statement, and pg_extension is world-readable, so it adds no round trip and no grant.
    -- Named as a literal because a const cannot interpolate. PostgresFaultOutcomeTests compares it against
    -- the collector's own RequiredPgExtensions declaration, so the two cannot drift apart unnoticed.
    (SELECT e.extversion
     FROM pg_catalog.pg_extension AS e
     WHERE e.extname OPERATOR(pg_catalog.=) 'pg_stat_statements') AS pg_stat_statements_extversion,
    -- #6143: the search_path this session actually has. The service sends search_path=pg_catalog,pg_temp at
    -- sign-in; a connection pooler can drop that startup option without an error, and then this differs.
    pg_catalog.current_setting('search_path') AS search_path";

    /// <summary>
    /// #6143: refuses a PostgreSQL target whose session lacks the search_path sent at sign-in
    /// (<see cref="MonitoredServerConnection.PinnedSearchPathOption"/>), since the collectors' SQL relies on it. Only the whitespace
    /// PostgreSQL itself skips between schema names (space, tab, LF, CR, FF) is ignored. Other Unicode spaces such as U+00A0 are part
    /// of a schema name to PostgreSQL.
    /// </summary>
    internal static void EnsureSearchPathPinned(string? observedSearchPath, string serverName)
    {
        /* The rule is shared with the kill connection (PostgresSearchPathPin.IsPinned). */
        if (PostgresSearchPathPin.IsPinned(observedSearchPath))
        {
            return;
        }

        throw new InvalidOperationException(
            $"precondition: the monitoring session on PostgreSQL target '{serverName}' has search_path "
            + $"'{CleanServerText(observedSearchPath, MaxSearchPathLength)}', not the 'pg_catalog, pg_temp' this service sends when it signs in, so nothing "
            + "is collected from it. The usual cause is a connection pooler that drops the startup 'options' "
            + "parameter, as PgBouncer does when 'options' is listed in ignore_startup_parameters. Monitoring needs a "
            + "direct connection to the PostgreSQL server: point the target at the server's own host and port.");
    }

    /// <summary>#6143: the characters PostgreSQL's identifier-list parser skips (scanner_isspace).</summary>
    internal static bool IsPgListSpace(char c) => PostgresSearchPathPin.IsPgListSpace(c);

    /// <summary>
    /// #6143: an unpooled data source that loads no types, so a session opened from it runs only the caller's statements. Npgsql
    /// otherwise reads pg_type on first open, naming its relations and operators without a schema.
    /// </summary>
    internal static NpgsqlDataSource OpenWithoutTypeLoading(string connectionString)
    {
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(connectionString);
        builder.ConnectionStringBuilder.Pooling = false;
        builder.ConfigureTypeLoading(typeLoading => typeLoading.EnableTypeLoading(false));
        return builder.Build();
    }

    /// <summary>The most of the observed search_path a message quotes (#6143).</summary>
    internal const int MaxSearchPathLength = 200;

    /// <summary>The most of a pooler's sign-in error a message quotes (#6143).</summary>
    internal const int MaxPoolerTextLength = 300;

    /// <summary>
    /// #6143: text the monitored server or a pooler sent, made fit for a log line: control and line-break characters become a space,
    /// characters that hide or reorder text are dropped, capped at <paramref name="maxLength"/>.
    /// </summary>
    internal static string CleanServerText(string? value, int maxLength) =>
        CustomAlertEvaluator.SanitizeDisplayText(value, maxLength);

    /// <summary>
    /// #6143: PgBouncer refuses an unknown startup parameter with SQLSTATE 08P01 and "unsupported startup parameter: options"
    /// (its own text, never translated). PostgreSQL accepts 'options', so this error at sign-in means a pooler is in the way.
    /// </summary>
    internal static bool IsStartupParameterRejection(PostgresException ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        return string.Equals(ex.SqlState, PostgresErrorCodes.ProtocolViolation, StringComparison.Ordinal)
            && ex.MessageText.Contains("startup parameter", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>#6143: the message for a PostgreSQL target reached through a connection pooler.</summary>
    internal static InvalidOperationException PoolerPrecondition(string serverName, string detail, Exception? inner = null) =>
        new(
            $"precondition: PostgreSQL target '{serverName}' is reached through a connection pooler ({detail}). "
            + "Monitoring needs a direct connection to the PostgreSQL server, because a pooler cannot carry the "
            + "search_path setting this service sends when it signs in. Point the target at the server's own host "
            + "and port; on AWS, use the instance or cluster endpoint, not the RDS Proxy endpoint.",
            inner);

    /// <summary>
    /// The Aurora probe (#2340) calls the marker function: a <c>pg_monitor</c>-only role may not see <c>aurora_version</c> in
    /// <c>pg_proc</c> on Aurora, so a catalog lookup would silently drop the <c>IsAurora</c> collectors. It is a separate
    /// statement so stock PostgreSQL's <c>42883</c> does not fail the whole probe.
    /// <para>#6143: <c>{0}</c> is the quoted schema from <see cref="ResolveAuroraFunctionSchemaAsync"/>, always pg_catalog for
    /// <c>aurora_version</c>, so a same-named function elsewhere is never called.</para>
    /// <para>#6888: the DO block catches <c>undefined_function</c> because PostgreSQL writes a failed statement to the server's
    /// own log. The answer passes to the second statement in a transaction-local setting, <c>off</c> unless the call returned
    /// a value. It is read-only and every role may run plpgsql.</para>
    /// </summary>
    public const string PostgresAuroraProbeQueryText = @"DO $aurora_probe$
BEGIN
    PERFORM pg_catalog.set_config('performance_monitor.is_aurora', 'off', true);
    BEGIN
        IF {0}.aurora_version() IS NOT NULL THEN
            PERFORM pg_catalog.set_config('performance_monitor.is_aurora', 'on', true);
        END IF;
    EXCEPTION WHEN undefined_function THEN
        NULL;
    END;
END
$aurora_probe$;
SELECT pg_catalog.current_setting('performance_monitor.is_aurora', true)";

    /// <summary>
    /// #7567: marks BOTH statements of <see cref="PostgresAuroraProbeQueryText"/> (the DO block and the SELECT) as the
    /// service's own, so neither one is counted as the application's in pg_stat_statements.
    /// </summary>
    internal static string MarkAuroraProbe(string probeSql) =>
        PerformanceMonitor.Collectors.PgOwnStatement.Mark(
            probeSql.Replace("$aurora_probe$;", "$aurora_probe$\n" + PerformanceMonitor.Collectors.PgOwnStatement.Marker + ";", StringComparison.Ordinal));

    /// <summary>
    /// Whether this target is Aurora, decided by calling <c>aurora_version()</c> (#2340). <c>42883 undefined_function</c> is stock
    /// PostgreSQL's expected negative. Any other error also reads as "not Aurora": this probe only decides which optional collectors
    /// apply, and a target that trips over it must still be monitored for everything else. Failures log at debug so "why does this
    /// Aurora cluster read as stock PostgreSQL" is answerable from the service log.
    /// </summary>
    internal static async Task<bool> ProbeAuroraAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, ILogger? logger = null)
    {
        try
        {
            var schema = await ResolveAuroraFunctionSchemaAsync(connection, "aurora_version", cancellationToken);
            using var command = new NpgsqlCommand(
                MarkAuroraProbe(PostgresAuroraProbeQueryText.Replace("{0}", schema, StringComparison.Ordinal)), connection) { CommandTimeout = 15 };
            /* Both statements go in one batch, so they share one implicit transaction and the is_local setting the DO
               block wrote is still there for the SELECT. The DO block returns no rows: the answer is the SELECT's.
               That holds only because Npgsql sends both statements before ONE Sync, and the server runs everything up
               to a Sync in one implicit transaction, so set_config(..., true) persists from the DO block to the SELECT.
               Two NpgsqlCommands, or anything else that ends the transaction between them, would make current_setting
               return NULL here with no error, and every Aurora cluster would silently read as stock PostgreSQL (#2340:
               pg_wait_stats and pg_statement_stats dropped). Keep them one command. */
            string? answer = null;
            using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                do
                {
                    if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
                    {
                        answer = reader.GetString(0);
                    }
                }
                while (await reader.NextResultAsync(cancellationToken));
            }

            return string.Equals(answer, "on", StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "aurora_version() probe did not succeed; treating the target as stock PostgreSQL");
            return false;
        }
    }

    /// <summary>
    /// #12297: asked of every PostgreSQL target, whether the server defines the <c>azure.extensions</c> setting, which only Azure
    /// Database for PostgreSQL does. <c>current_setting(name, true)</c> answers NULL for an unknown name instead of raising, so other
    /// targets read as not Azure without an error in the server's log. The host name is not consulted: a custom domain or private
    /// link name carries no Azure marker.
    /// </summary>
    internal const string PostgresAzureProbeQueryText = "SELECT pg_catalog.current_setting('azure.extensions', true) IS NOT NULL";

    /// <summary>
    /// Runs <see cref="PostgresAzureProbeQueryText"/>'s query. Fails closed to false on any error but cancellation, as
    /// <see cref="ProbeAuroraAsync"/> does: the probe only narrows optional collectors and the target must still connect.
    /// </summary>
    internal static async Task<bool> ProbeAzurePostgresAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, ILogger? logger = null)
    {
        try
        {
            using var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(PostgresAzureProbeQueryText), connection) { CommandTimeout = 15 };
            var answer = await command.ExecuteScalarAsync(cancellationToken);
            return answer is bool b && b;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "azure.extensions probe did not succeed; treating the target as not Azure (#12297)");
            return false;
        }
    }

    /// <summary>
    /// #13195: whether the server defines the setting that only Google Cloud SQL, or only Google AlloyDB, defines. <c>version()</c>
    /// names neither. An unknown name answers NULL, as in <see cref="PostgresAzureProbeQueryText"/>.
    /// </summary>
    internal const string PostgresGoogleProbeQueryText =
        "SELECT pg_catalog.current_setting('cloudsql.supported_extensions', true) IS NOT NULL, "
        + "pg_catalog.current_setting('alloydb.supported_extensions', true) IS NOT NULL";

    /// <summary>
    /// Runs <see cref="PostgresGoogleProbeQueryText"/>. Fails closed to neither on any error but cancellation, as
    /// <see cref="ProbeAzurePostgresAsync"/> does.
    /// </summary>
    internal static async Task<(bool IsCloudSqlPostgres, bool IsAlloyDb)> ProbeGooglePostgresAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, ILogger? logger = null)
    {
        try
        {
            using var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(PostgresGoogleProbeQueryText), connection) { CommandTimeout = 15 };
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await reader.ReadAsync(cancellationToken) ? (reader.GetBoolean(0), reader.GetBoolean(1)) : (false, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "Google PostgreSQL probe did not succeed; treating the target as neither Cloud SQL nor AlloyDB (#13195)");
            return (false, false);
        }
    }

    /// <summary>
    /// #6143: the quoted schema to call an Aurora built-in by, from <see cref="DarlingCollectorRunner.PgExtensionSchemasSql"/> and
    /// <see cref="CollectorContext.ChoosePgFunctionSchemas"/>: pg_catalog, or for the function the pg_stat_statements extension ships
    /// and only as a member of it, the extension's schema. Never any other schema.
    /// </summary>
    internal static async Task<string> ResolveAuroraFunctionSchemaAsync(
        NpgsqlConnection connection, string functionName, CancellationToken cancellationToken)
    {
        string? statementsSchema = null;
        var functions = new List<(string Function, string Schema)>();
        using (var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(DarlingCollectorRunner.PgExtensionSchemasSql), connection)
               { CommandTimeout = DarlingCollectorRunner.PgExtensionSchemasTimeoutSeconds })
        {
            command.Parameters.AddWithValue("functions", new[] { functionName });
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.GetString(0) == "function")
                {
                    functions.Add((reader.GetString(1), reader.GetString(2)));
                }
                else if (reader.GetString(1) == "pg_stat_statements")
                {
                    statementsSchema = reader.GetString(2);
                }
            }
        }

        /* #6143: when pg_proc shows nothing (measured on Aurora for a pg_monitor login, #2340), the call goes to
           pg_catalog: aurora_version is not shipped by pg_stat_statements, so no other schema is looked in. */
        var chosen = CollectorContext.ChoosePgFunctionSchemas(functions, statementsSchema);
        return CollectorContext.QuotePgFunctionSchema(chosen, functionName);
    }

    /// <summary>
    /// Whether <c>pg_wait_sampling</c> is created in the database this connection landed in and its library is loaded at server
    /// start (#3604, #13230): <c>pg_settings</c> lists <c>profile_period</c> only then, and without it the profile raises. It picks
    /// <c>PgWaitSamplingCollector</c>'s arm on a stock target: the extension's own profile, else the service-side
    /// <c>pg_stat_activity</c> sampler. <c>pg_extension</c> is per database, and the collector reads the profile from exactly this
    /// one (<c>pg_available_extensions</c> would only say "installable").
    /// </summary>
    public const string PostgresWaitSamplingProbeQueryText =
        @"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_wait_sampling')
   AND EXISTS (SELECT 1 FROM pg_catalog.pg_settings WHERE name = 'pg_wait_sampling.profile_period')";

    /// <summary>
    /// Runs <see cref="PostgresWaitSamplingProbeQueryText"/>. Fails closed to false on any error but cancellation, as
    /// <see cref="ProbeAuroraAsync"/> does. False (not created, or created and not loaded) routes to the sampler arm, which reads only
    /// <c>pg_stat_activity</c>: a coarser wait history, not none.
    /// </summary>
    internal static async Task<bool> ProbeWaitSamplingExtensionAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, ILogger? logger = null)
    {
        try
        {
            using var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(PostgresWaitSamplingProbeQueryText), connection) { CommandTimeout = 15 };
            var present = await command.ExecuteScalarAsync(cancellationToken);
            return present is bool b && b;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "pg_wait_sampling extension probe did not succeed; using the service sampler (#3604)");
            return false;
        }
    }

    /// <summary>Connects, probes, and returns the runtime state for one configured server.</summary>
    public static async Task<ServerRuntime> ConnectAsync(
        MonitoredServer config, ILogger? logger, CancellationToken cancellationToken, IPasswordKeyRing? ring = null)
    {
        if (config.IsPostgres)
        {
            return await ConnectPostgresAsync(config, logger, ring, cancellationToken);
        }

        var connectionString = ResolveConnectionString(config, logger, ring);
        var storageName = config.StorageName;

        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);

        using var command = new SqlCommand(DetectionQueryText, connection) { CommandTimeout = 30 };
        using var reader = await command.ExecuteReaderAsync(cancellationToken);

        int majorVersion = 0, engineEdition = 0;
        bool isAwsRds = false, isCloudSql = false, hasMsdbAccess = true;
        bool? isHadrEnabled = null;
        string? connectedDatabase = null, machineIdentity = null, editionName = null;
        if (await reader.ReadAsync(cancellationToken))
        {
            // Column indices per DetectionQueryText: 1 major_version, 3 engine_edition,
            // 4 is_aws_rds, 5 has_msdb_access (sqlserver_start_time was dropped in #1535).
            majorVersion = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            engineEdition = reader.IsDBNull(3) ? 0 : reader.GetInt32(3);
            isAwsRds = !reader.IsDBNull(4) && reader.GetInt32(4) == 1;
            hasMsdbAccess = reader.IsDBNull(5) || reader.GetInt32(5) == 1;
            connectedDatabase = reader.IsDBNull(6) ? null : reader.GetString(6);   /* #2228 */
            /* #6285: the server's own name, for the add and edit tools' same-machine check. An Azure SQL Database has no
               machine of its own to name, so it reports none. */
            machineIdentity = reader.IsDBNull(7) || engineEdition == 5 ? null : reader.GetString(7);
            editionName = reader.IsDBNull(8) ? null : reader.GetString(8);   /* #6893 */
            isCloudSql = !reader.IsDBNull(9) && reader.GetInt32(9) == 1;
            isHadrEnabled = reader.IsDBNull(10) ? null : reader.GetInt32(10) == 1;
        }

        /* #6893: Amazon RDS refuses every Extended Events session create on the Web and Express editions. */
        var isAwsRdsWebOrExpress = isAwsRds && CollectorEngineCapability.IsWebOrExpressEditionName(editionName);

        return new ServerRuntime
        {
            Config = config,
            CapturePlans = config.CapturePlans,
            ConnectionString = connectionString,
            Target = new CollectorTargetInfo
            {
                IsAzureSqlDb = engineEdition == 5,
                IsAzureManagedInstance = engineEdition == 8,
                IsAwsRds = isAwsRds,
                IsAwsRdsWebOrExpress = isAwsRdsWebOrExpress,
                IsCloudSql = isCloudSql,
                AzureResourceId = AzureResourceSettings.Normalize(config.AzureResourceId),
                GoogleResourceName = GoogleResourceSettings.Normalize(config.GoogleResourceName),
                SqlMajorVersion = majorVersion,
                /* Already probed above via HAS_DBACCESS(N'msdb'); wiring it into the gate is the fix —
                   before this it rode only on ServerRuntime and never reached the collectors' AppliesTo,
                   so Darling attempted running_jobs/job_history/agent_status every cycle on a no-msdb login. */
                HasMsdbAccess = hasMsdbAccess,
            },
            StorageName = storageName,
            /* #2218: the STORED identity, not a fresh hash of storageName. This is the runtime's only
               identity stamp — DarlingCollectorRunner copies it onto every CollectorContext, so every
               collected row keys on whatever this says — which is why it has to read the registry rather
               than re-derive from the connection fields the operator can edit. */
            ServerId = config.ServerId,
            HasMsdbAccess = hasMsdbAccess,
            IsAwsRds = isAwsRds,
            IsHadrEnabled = isHadrEnabled,
            EngineEdition = engineEdition,
            EditionName = editionName,
            ConnectedDatabase = connectedDatabase,
            MachineIdentity = machineIdentity,
        };
    }

    /// <summary>
    /// The PostgreSQL connect-and-probe. Same contract as the SQL Server path, with the SQL Server-only facts at their defaults.
    /// <para><c>HasMsdbAccess</c> stays <c>true</c> and the Azure flags <c>false</c>: no Postgres definition consults them, and the
    /// engine check in <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/> keeps T-SQL definitions away.</para>
    /// </summary>
    private static Task<ServerRuntime> ConnectPostgresAsync(
        MonitoredServer config, ILogger? logger, IPasswordKeyRing? ring, CancellationToken cancellationToken) =>
        ConnectPostgresAsync(config, ResolveConnectionString(config, logger, ring), logger, cancellationToken);

    /// <summary><see cref="ConnectPostgresAsync(MonitoredServer, ILogger?, IPasswordKeyRing?, CancellationToken)"/> over a connection
    /// string already resolved from <paramref name="config"/>; a test passes one without the pin, as a pooler that
    /// drops the startup options would leave it (#6143).</summary>
    internal static async Task<ServerRuntime> ConnectPostgresAsync(
        MonitoredServer config, string connectionString, ILogger? logger, CancellationToken cancellationToken)
    {
        var storageName = config.StorageName;

        /* #12824: an entry stored before the rule still connects, and says so once per connect. */
        if (PostgresHostSetting.Refusal(config.Host) is { } commaHost)
        {
            logger?.LogWarning("Server '{Server}': {Problem}", config.DisplayName, commaHost);
        }

        /* #6143: an RDS Proxy endpoint accepts only the startup parameters AWS lists, and 'options' is not one. */
        var host = new NpgsqlConnectionStringBuilder(connectionString).Host;
        if (RdsEndpoint.IsProxyHost(host))
        {
            throw PoolerPrecondition(config.DisplayName, $"'{host}' is an RDS Proxy endpoint");
        }

        /* #6143: no type loading and no pool, so the only statement this session runs before EnsureSearchPathPinned
           is the detection query itself. Npgsql's type-loading query names pg_type and its operators without a schema,
           and on a session whose pin a pooler dropped it would resolve them through the database's own search_path.
           Unpooled, so this session is never handed to a collector either. The detection and probe reads that follow
           use only built-in types. */
        await using var detectionSource = OpenWithoutTypeLoading(connectionString);
        using var connection = detectionSource.CreateConnection();
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (PostgresException ex) when (IsStartupParameterRejection(ex))
        {
            throw PoolerPrecondition(
                config.DisplayName, $"it refused the sign-in: {CleanServerText(ex.MessageText, MaxPoolerTextLength)}", ex);
        }

        using var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(PostgresDetectionQueryText), connection) { CommandTimeout = 30 };
        using var reader = await command.ExecuteReaderAsync(cancellationToken);

        int majorVersion = 0, versionNum = 0;
        bool isInRecovery = false;
        string versionText = "";
        string? connectedDatabase = null;
        var statementsExtension = PgExtensionRowObservation.NotObserved;
        string? observedSearchPath = null;
        if (await reader.ReadAsync(cancellationToken))
        {
            versionText = reader.IsDBNull(0) ? "" : reader.GetString(0);
            majorVersion = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
            isInRecovery = !reader.IsDBNull(2) && reader.GetBoolean(2);
            versionNum = reader.IsDBNull(3) ? 0 : reader.GetInt32(3);
            connectedDatabase = reader.IsDBNull(4) ? null : reader.GetString(4);   /* #2228 */

            /* #3830: the row, observed. A NULL scalar is "pg_extension has no row for it", which is a
               different answer from "nothing read it" - so the observation is built on the row being
               present in the result, never inferred from the value being null. */
            statementsExtension = PgExtensionRowObservation.From(
                reader.IsDBNull(5) ? null : reader.GetString(5), connectedDatabase);
            observedSearchPath = reader.IsDBNull(6) ? null : reader.GetString(6);   /* #6143 */
        }

        /* The reader must be closed before another command runs on this connection. */
        await reader.CloseAsync();

        /* #6143: before any other read, and before the runtime exists, so no collector runs on this session. */
        EnsureSearchPathPinned(observedSearchPath, config.DisplayName);

        var isAurora = await ProbeAuroraAsync(connection, cancellationToken, logger);
        var isAzurePostgres = await ProbeAzurePostgresAsync(connection, cancellationToken, logger);
        var (isCloudSqlPostgres, isAlloyDb) = isAurora || isAzurePostgres
            ? (false, false)
            : await ProbeGooglePostgresAsync(connection, cancellationToken, logger);

        /* #6339: which cluster this is, for the add and edit tools' same-machine check. After the facts the collectors depend on,
           and on its own statement, so a role that may not read it costs nothing but the identity. */
        var machineIdentity = await ProbePostgresIdentityAsync(connection, logger, cancellationToken, isAurora);

        /* #3604: the wait-tier decision's second fact. Probed AFTER Aurora-ness and independently of it —
           an Aurora cluster cannot load the module, so the answer there is false by construction, but the
           gate reads the two facts separately and the sweep varies them separately. */
        var hasWaitSampling = await ProbeWaitSamplingExtensionAsync(connection, cancellationToken, logger);

        logger?.LogInformation(
            "Connected to PostgreSQL target '{Server}': major {Major} (server_version_num {Num}), {Role}, Aurora: {Aurora}, Azure: {Azure}, Cloud SQL: {CloudSql}, AlloyDB: {AlloyDb}, pg_wait_sampling: {WaitSampling}, pg_stat_statements: {StatementsExtension} — {VersionText}",
            config.DisplayName, majorVersion, versionNum, isInRecovery ? "reader (in recovery)" : "writer", isAurora, isAzurePostgres, isCloudSqlPostgres, isAlloyDb,
            hasWaitSampling ? "present (extension_sampled tier)" : isAurora ? "n/a (engine_cumulative tier, service_sampled by statement)" : "absent or not loaded (service_sampled tier)",
            statementsExtension.ExtensionVersion is { } extversion
                ? "extension " + extversion
                : "no pg_extension row in this database",
            versionText);

        /* A Postgres target reached through the SQL Server path would have failed on the detection
           query, so an engine mismatch is loud. The reverse — a SQL Server host configured as
           "postgres" — fails at connect, which is equally loud. */
        return new ServerRuntime
        {
            Config = config,
            CapturePlans = config.CapturePlans,
            ConnectionString = connectionString,
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = majorVersion,
                PostgresVersionNum = versionNum,
                IsAurora = isAurora,
                IsAzurePostgres = isAzurePostgres,
                IsCloudSqlPostgres = isCloudSqlPostgres,
                IsAlloyDb = isAlloyDb,
                /* V390 (#12299): the stored resource id, which turns the Azure Monitor read on for this server. */
                AzureResourceId = AzureResourceSettings.Normalize(config.AzureResourceId),
                GoogleResourceName = GoogleResourceSettings.Normalize(config.GoogleResourceName),
                PgBouncerAddresses = Targets.PgBouncerSettings.Normalize(config.PgBouncer),
                PatroniUrls = PatroniUrlsSetting.Normalize(config.PatroniUrls),
                /* #2633: derived from the ENDPOINT, because nothing else here can see it. IsAwsRds is
                   probed with a T-SQL detection query on the SQL Server path, so before this it was
                   silently false for every PostgreSQL target — which made the second half of
                   pg_plan_capture's `IsAurora || IsAwsRds` dispatch unreachable and sent plain RDS
                   PostgreSQL down the pg_read_file route, where a managed instance has no filesystem to
                   read and the failure names a grant that would never have helped. Aurora was unaffected
                   because IsAurora carries it, which is why the fleet never showed this. */
                IsAwsRds = RdsEndpoint.TryParse(
                    new NpgsqlConnectionStringBuilder(connectionString).Host) is not null,
                IsInRecovery = isInRecovery,
                /* #3604: which stock-PostgreSQL wait instrument this target gets, decided here once. */
                HasPgWaitSamplingExtension = hasWaitSampling,
            },
            StorageName = storageName,
            ServerId = config.ServerId,
            ConnectedDatabase = connectedDatabase,
            MachineIdentity = machineIdentity,
            /* #3830: on the runtime rather than on Target, because nothing dispatches on it - it feeds one
               fault sentence - and CollectorTargetInfo is the type whose facts the engine-capability sweep
               has to vary or fix. */
            PgStatStatementsExtension = statementsExtension,
        };
    }

    /// <summary>
    /// #6339: <c>system_identifier</c>, a colon and the port, so one cluster under two host names reads as one machine.
    /// Null when the role may not call <c>pg_control_system()</c>, and the caller then matches by host text. Never throws
    /// except for cancellation. Runs outside any transaction so a refusal leaves the session usable. Streaming replicas share
    /// the identifier and usually the port, so they read as one cluster.
    /// </summary>
    internal const string PostgresIdentityQueryText = @"
SELECT s.system_identifier::text AS system_identifier,
       pg_catalog.current_setting('port') AS port
FROM pg_catalog.pg_control_system() AS s";

    /// <summary>
    /// #6888: asked first, on its own round trip, whether this role may call <c>pg_control_system()</c>. PostgreSQL checks a
    /// function's privilege when the statement starts, so a <c>CASE</c> or <c>WHERE</c> in <see cref="PostgresIdentityQueryText"/>
    /// would still raise 42501 and write <c>permission denied for function pg_control_system</c> to the server's log on every
    /// connect. <c>has_function_privilege</c> is callable by any role and <c>to_regprocedure</c> makes a missing function NULL.
    /// </summary>
    internal const string PostgresIdentityPrivilegeQueryText =
        "SELECT COALESCE(pg_catalog.has_function_privilege(current_user, "
        + "pg_catalog.to_regprocedure('pg_catalog.pg_control_system()'), 'EXECUTE'), false)";

    internal static async Task<string?> ProbePostgresIdentityAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken, bool isAurora = false)
    {
        /* #6340 round 2 (N4): none on Aurora. No AWS documentation shows system_identifier to be unique per Aurora cluster (the control
           file is virtual there, and one report has RDS instances sharing one), so a value that two clusters could share would only
           make the add and edit tools refuse unrelated clusters. The host-text match decides there. */
        if (isAurora)
        {
            return null;
        }

        try
        {
            /* #6888: a refused role is told apart BEFORE the call, so the server never raises (and logs) 42501 for it. */
            using (var privilege = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(PostgresIdentityPrivilegeQueryText), connection) { CommandTimeout = 30 })
            {
                if (await privilege.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    logger?.LogDebug("pg_control_system() is not callable by this role; the target is matched by host text alone");
                    return null;
                }
            }

            using var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark(PostgresIdentityQueryText), connection) { CommandTimeout = 30 };
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0) && !reader.IsDBNull(1))
            {
                return reader.GetString(0) + ":" + reader.GetString(1);
            }

            return null;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger?.LogDebug("pg_control_system() is not readable on this target ({Message}); it is matched by host text alone", ex.Message);
            return null;
        }
    }

    /// <summary>
    /// Non-throwing connect-and-probe: runs <see cref="ConnectAsync"/> and packages the outcome as a
    /// <see cref="ConnectionProbeResult"/>: the probed facts on success, the error message (never credentials) on failure. Shared by
    /// the <c>test_connect</c> command and the <c>--test-connection</c>/<c>--validate-config</c> verb so both classify a server
    /// identically. <see cref="OperationCanceledException"/> propagates (shutdown).
    /// </summary>
    public static async Task<ConnectionProbeResult> ProbeAsync(
        MonitoredServer config, ILogger? logger, CancellationToken cancellationToken, bool runsAsConsoleUser = false,
        IReadOnlyList<string>? columnStatsDatabases = null, IPasswordKeyRing? ring = null)
    {
        if (config is null)
        {
            throw new ArgumentNullException(nameof(config));
        }

        try
        {
            var runtime = await ConnectAsync(config, logger, cancellationToken, ring);
            var isPostgres = runtime.Target.Engine == CollectorTargetEngine.PostgreSql;
            /* #6254: a server with a Query Store replica is tested on both connections, so a replica that cannot be reached shows now
               and not as a collection that quietly reads the primary. Its failure is a warning: the primary answered. */
            var (replicaHost, replicaError, replicaErrorKind) = await ProbeQueryStoreReplicaAsync(config, runtime.Target.IsAzureSqlDb, logger, cancellationToken, ring: ring);
            /* #6459: an Azure SQL Database has no readable-replica Query Store read, so the setting is saved and never used. The
               replica is not opened (nothing to test), and the result says so, so the operator is told at save time and not left
               to notice that read_source never fills in. */
            var ignoredReplica = IgnoredQueryStoreReplica(config, runtime.Target.IsAzureSqlDb);
            var replicaIgnored = ignoredReplica is not null;
            replicaHost ??= ignoredReplica;

            /* #6472: the base grants the connecting login lacks, each with the statement that adds it. A warning only: the connection worked. */
            /* The CLI runs this in its own process: with Windows authentication the connecting login is the console user, not the account
               the service collects as, so a grant check would name the wrong principal. It says nothing then; the service's own test
               (test_connect) checks the right one. */
            var checksTheWrongPrincipal = runsAsConsoleUser && !config.UsesSqlAuth && !config.UsesEntra;
            var missingGrants = isPostgres || checksTheWrongPrincipal
                ? null
                : await ProbeMissingGrantsAsync(runtime.ConnectionString, runtime.Target.IsAzureSqlDb, logger, cancellationToken, isAwsRds: runtime.Target.IsAwsRds, columnStatsDatabases: columnStatsDatabases, isCloudSql: runtime.Target.IsCloudSql);

            return new ConnectionProbeResult(
                Success: true,
                MajorVersion: runtime.Target.SqlMajorVersion,
                EngineEdition: runtime.EngineEdition,
                /* No edition on a PostgreSQL target, and DescribeEngineEdition(0) would say
                   "Unknown (0)" — which reads as a probe that half-failed rather than one that
                   succeeded against a different engine. */
                EngineEditionDescription: isPostgres ? null : DescribeEditionForProbe(runtime.EngineEdition, runtime.EditionName),
                IsAzureSqlDb: runtime.Target.IsAzureSqlDb,
                IsAzureManagedInstance: runtime.Target.IsAzureManagedInstance,
                IsAwsRds: runtime.IsAwsRds,
                HasMsdbAccess: runtime.HasMsdbAccess,
                Error: null,
                ConnectedDatabase: runtime.ConnectedDatabase,
                MachineIdentity: runtime.MachineIdentity,
                Engine: runtime.Target.Engine,
                PostgresMajorVersion: runtime.Target.PostgresMajorVersion,
                PostgresVersionNum: runtime.Target.PostgresVersionNum,
                IsAurora: runtime.Target.IsAurora,
                IsAzurePostgres: runtime.Target.IsAzurePostgres,
                IsCloudSqlPostgres: runtime.Target.IsCloudSqlPostgres,
                IsAlloyDb: runtime.Target.IsAlloyDb,
                IsInRecovery: runtime.Target.IsInRecovery,
                HasPgWaitSamplingExtension: runtime.Target.HasPgWaitSamplingExtension,
                QueryStoreReplica: replicaHost,
                QueryStoreReplicaError: replicaError,
                QueryStoreReplicaErrorKind: replicaErrorKind,
                QueryStoreReplicaIgnoredOnAzureSqlDb: replicaIgnored,
                MissingGrantsNote: missingGrants,
                GateTarget: runtime.Target,
                IsCloudSql: runtime.Target.IsCloudSql,
                IsHorizonDb: runtime.Target.IsAzurePostgres && AzureResourceSettings.IsHorizonDbHost(config.Host));
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            return new ConnectionProbeResult(
                Success: false,
                MajorVersion: 0,
                EngineEdition: 0,
                EngineEditionDescription: null,
                IsAzureSqlDb: false,
                IsAzureManagedInstance: false,
                IsAwsRds: false,
                HasMsdbAccess: false,
                /* #6183: SqlClient's native library failing to load reads "The type initializer for ... TdsParser
                   threw an exception" and says nothing about why. One shared explanation, for every caller.
                   #9692: a server certificate this machine rejects reads "error occurred during the pre-login handshake", so
                   the shared sentence that says so follows the driver's text. */
                Error: SqlClientNativeLoadFailure.Describe(ex, AppContext.BaseDirectory) ?? ServerCertificateTrustFailure.Append(ex.Message, ex, ConnectsStrict(config)),
                SqlClientNativeLoadFailed: SqlClientNativeLoadFailure.IsMatch(ex),
                TransportFailure: IsTransportFailure(ex),
                ErrorKind: FailureKindOf(ex));
        }
    }

    /// <summary>
    /// #9693: what a failure is called when its text cannot be shown: the SQL Server error number, the PostgreSQL SqlState, or the
    /// exception's type. None holds anything a caller typed, so a reply that withholds a driver's text still says which failure it was.
    /// </summary>
    internal static string FailureKindOf(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        if ((ex as SqlException ?? ex.InnerException as SqlException) is { } sql)
        {
            return "SQL Server error " + sql.Number.ToString(CultureInfo.InvariantCulture);
        }

        if ((ex as PostgresException ?? ex.InnerException as PostgresException) is { } pg)
        {
            return "SqlState " + pg.SqlState;
        }

        return ex.GetType().Name;
    }

    /// <summary>
    /// #9674: true when <paramref name="ex"/> is a <see cref="SqlException"/> (or wraps one) none of whose errors the server sent. A
    /// server-sent error has a class below 20 and a positive number (a login failure, 4064, 40613). A reset connection (10054), a
    /// certificate chain failure, a refused port and a timeout are transport failures. A non-SqlException, such as an unreadable
    /// secret, is not.
    /// </summary>
    internal static bool IsTransportFailure(Exception ex)
    {
        var sql = ex as SqlException ?? ex.InnerException as SqlException;
        if (sql is null)
        {
            return false;
        }

        foreach (SqlError error in sql.Errors)
        {
            if (error.Class < 20 && error.Number > 0)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// #6472: checks the required base grants of <see cref="PerformanceMonitor.Darling.Storage.MonitoringGrantScript"/> on the
    /// tested login. Returns the sentence naming each missing grant and its statement, or null. Never throws except for
    /// cancellation. An unreadable answer (NULL on an old version) says nothing.
    /// <paramref name="createConnection"/> is a test seam. <paramref name="isAwsRds"/> leaves out grants RDS refuses (#6889),
    /// <paramref name="isCloudSql"/> the ones Google Cloud SQL refuses (#13192).
    /// <paramref name="columnStatsDatabases"/> (#8798) are checked for database-level SELECT, only when column_stats is
    /// enabled. Null or empty checks nothing, since an empty scope means "every database".
    /// </summary>
    internal static async Task<string?> ProbeMissingGrantsAsync(
        string connectionString, bool isAzureSqlDatabase, ILogger? logger, CancellationToken cancellationToken,
        Func<string, System.Data.Common.DbConnection>? createConnection = null,
        bool isAwsRds = false,
        IReadOnlyList<string>? columnStatsDatabases = null,
        bool isCloudSql = false)
    {
        /* #6889, #13192: Amazon RDS and Cloud SQL refuse CONNECT ANY DATABASE, so asking for it there names a statement that cannot succeed. */
        var platform = isCloudSql ? PerformanceMonitor.Darling.Storage.GrantPlatform.CloudSql
            : isAwsRds ? PerformanceMonitor.Darling.Storage.GrantPlatform.AwsRds
            : PerformanceMonitor.Darling.Storage.GrantPlatform.SqlServer;
        var entries = isAzureSqlDatabase
            ? PerformanceMonitor.Darling.Storage.MonitoringGrantScript.RequiredAzureGrants
            : platform switch
            {
                PerformanceMonitor.Darling.Storage.GrantPlatform.CloudSql => PerformanceMonitor.Darling.Storage.MonitoringGrantScript.RequiredCloudSqlServerGrants,
                PerformanceMonitor.Darling.Storage.GrantPlatform.AwsRds => PerformanceMonitor.Darling.Storage.MonitoringGrantScript.RequiredRdsServerGrants,
                _ => PerformanceMonitor.Darling.Storage.MonitoringGrantScript.RequiredServerGrants,
            };
        try
        {
            await using var connection = createConnection is null ? new SqlConnection(connectionString) : createConnection(connectionString);
            await connection.OpenAsync(cancellationToken);
            string who;
            string? missingText;
            string? noUserText;
            await using (var command = connection.CreateCommand())
            {
                command.CommandText = PerformanceMonitor.Darling.Storage.MonitoringGrantScript.BuildPermissionCheckSql(entries);
                command.CommandTimeout = 15;
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return null;
                }

                var held = new List<int?>();
                for (var i = 0; i < entries.Count; i++)
                {
                    held.Add(reader.IsDBNull(i) ? null : Convert.ToInt32(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture));
                }

                who = reader.IsDBNull(entries.Count) ? PerformanceMonitor.Darling.Storage.MonitoringGrantScript.PlaceholderLogin : reader.GetString(entries.Count);
                /* The column after the login name: the database checked for Azure SQL Database (#13060), else a count (#6889). */
                var hasLast = reader.FieldCount > entries.Count + 1 && !reader.IsDBNull(entries.Count + 1);
                missingText = PerformanceMonitor.Darling.Storage.MonitoringGrantScript.DescribeMissingGrants(
                    PerformanceMonitor.Darling.Storage.MonitoringGrantScript.MissingGrants(entries, held, who, platform),
                    isAzureSqlDatabase && hasLast ? reader.GetString(entries.Count + 1) : null);

                /* #6889: the online user databases the login cannot enter (server scope only). */
                long noUserDatabases = 0;
                if (!isAzureSqlDatabase && hasLast)
                {
                    noUserDatabases = Convert.ToInt64(reader.GetValue(entries.Count + 1), System.Globalization.CultureInfo.InvariantCulture);
                }

                noUserText = PerformanceMonitor.Darling.Storage.MonitoringGrantScript.DescribeNoUserDatabases(noUserDatabases, who, platform);
            }

            var columnStatsText = columnStatsDatabases is { Count: > 0 } && !isAzureSqlDatabase
                ? await ProbeMissingColumnStatsSelectAsync(connection, columnStatsDatabases, who, cancellationToken)
                : null;
            var parts = new[] { missingText, noUserText, columnStatsText }.Where(t => t is not null).ToList();
            return parts.Count == 0 ? null : string.Join(" ", parts);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger?.LogDebug("The grant check did not run ({Message}); the connection result stands without it", ex.Message);
            return null;
        }
    }

    /// <summary>
    /// #8798: the listed databases where the login lacks database-level SELECT (the grant DBCC SHOW_STATISTICS needs), described, or null when none is
    /// missing. One <c>HAS_PERMS_BY_NAME</c> per database in a single query. Only a 0 counts as missing: NULL (a name this server does not know) is no claim.
    /// </summary>
    private static async Task<string?> ProbeMissingColumnStatsSelectAsync(
        System.Data.Common.DbConnection connection, IReadOnlyList<string> databases, string who, CancellationToken cancellationToken)
    {
        var listed = databases.Where(d => !string.IsNullOrWhiteSpace(d)).Select(d => d.Trim()).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        if (listed.Count == 0)
        {
            return null;
        }

        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT " + string.Join(", ", listed.Select((d, i) =>
            "HAS_PERMS_BY_NAME(N'" + d.Replace("'", "''", StringComparison.Ordinal) + "', N'DATABASE', N'SELECT') AS d" + i)) + ";";
        command.CommandTimeout = 15;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var missing = new List<string>();
        for (var i = 0; i < listed.Count; i++)
        {
            if (!reader.IsDBNull(i) && Convert.ToInt32(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture) == 0)
            {
                missing.Add(listed[i]);
            }
        }

        return PerformanceMonitor.Darling.Storage.MonitoringGrantScript.DescribeMissingColumnStatsSelect(missing, who);
    }

    /// <summary>
    /// #6254: opens the Query Store replica connection the way collection does
    /// (<see cref="ResolveQueryStoreReplicaConnectionString"/>). No host for a server with no replica, PostgreSQL or Azure SQL
    /// Database, else the host, plus the error and its kind (<see cref="FailureKindOf"/>) on failure. Never throws except for
    /// cancellation. <paramref name="createConnection"/> is a test seam.
    /// </summary>
    internal static async Task<(string? Host, string? Error, string? ErrorKind)> ProbeQueryStoreReplicaAsync(
        MonitoredServer config, bool isAzureSqlDatabase, ILogger? logger, CancellationToken cancellationToken,
        Func<string, System.Data.Common.DbConnection>? createConnection = null, IPasswordKeyRing? ring = null)
    {
        if (config.IsPostgres || isAzureSqlDatabase
            || PerformanceMonitor.Darling.Storage.QueryStoreReplicaSetting.Normalize(config.ConnectionIdentity.QueryStoreReplica) is not { } host)
        {
            return (null, null, null);
        }

        try
        {
            var connectionString = ResolveQueryStoreReplicaConnectionString(config, isAzureSqlDatabase, logger, ring);
            if (connectionString is null)
            {
                return (null, null, null);
            }

            await using var connection = createConnection is null ? new SqlConnection(connectionString) : createConnection(connectionString);
            await connection.OpenAsync(cancellationToken);
            return (host, null, null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            return (host, SqlClientNativeLoadFailure.Describe(ex, AppContext.BaseDirectory) ?? ServerCertificateTrustFailure.Append(ex.Message, ex, ConnectsStrict(config)), FailureKindOf(ex));
        }
    }

    /// <summary>
    /// True when the service connects with <c>encrypt_mode</c> Strict, which ignores <c>trust_server_certificate</c>: a SQL Server
    /// target whose stored mode folds to Strict. A PostgreSQL target reads Strict as Mandatory and honours the trust setting. The
    /// certificate sentence (<see cref="ServerCertificateTrustFailure"/>) and the Strict line (<see cref="StrictEncryptionHint"/>)
    /// read the mode the same way.
    /// </summary>
    internal static bool ConnectsStrict(MonitoredServer server) => !server.IsPostgres && StrictEncryptionHint.IsStrict(server.EncryptMode);

    /// <summary>
    /// #6459: the Query Store replica a SQL Server target has set and an Azure SQL Database will never read, or null (no replica set,
    /// a PostgreSQL target, or not an Azure SQL Database). The one place the "set but unusable" rule is decided
    /// (<see cref="ProbeQueryStoreReplicaAsync"/> is its twin: the same targets, opened).
    /// </summary>
    internal static string? IgnoredQueryStoreReplica(MonitoredServer config, bool isAzureSqlDatabase) =>
        isAzureSqlDatabase && !config.IsPostgres
            ? PerformanceMonitor.Darling.Storage.QueryStoreReplicaSetting.Normalize(config.ConnectionIdentity.QueryStoreReplica)
            : null;

    /// <summary>
    /// #6254: the one line a connection test says about the Query Store replica, or null when the probed server has none.
    /// <paramref name="revealError"/> says whether the driver's text may be shown (CLI and Viewer). MCP and web replies get a fixed
    /// sentence and log the text. A failing replica is a warning: collection reads the primary.
    /// </summary>
    public static string? DescribeQueryStoreReplica(ConnectionProbeResult probe, bool revealError = true)
    {
        ArgumentNullException.ThrowIfNull(probe);
        if (string.IsNullOrEmpty(probe.QueryStoreReplica))
        {
            return null;
        }

        if (probe.QueryStoreReplicaIgnoredOnAzureSqlDb)
        {
            return $"Query Store replica {probe.QueryStoreReplica}: not used. Azure SQL Database has no readable-replica Query Store read, " +
                   "so this setting has no effect and collection reads Query Store from the database itself. Remove query_store_replica.";
        }

        if (string.IsNullOrEmpty(probe.QueryStoreReplicaError))
        {
            return $"Query Store replica {probe.QueryStoreReplica}: connected.";
        }

        return revealError
            ? $"Query Store replica {probe.QueryStoreReplica}: could not connect ({probe.QueryStoreReplicaError}). Collection reads Query Store from the primary until it can."
            : $"Query Store replica {probe.QueryStoreReplica}: could not connect. Collection reads Query Store from the primary until it can. The service log has the details.";
    }

    /// <summary>
    /// The probed facts for a reachable target as one clause, shared by the <c>--test-connection</c> PASS line and the
    /// <c>add_servers</c> detail text. Azure SQL Database has no SQL Agent, so it reports Agent as not applicable (#3237).
    /// </summary>
    public static string DescribeProbeFacts(ConnectionProbeResult probe)
    {
        ArgumentNullException.ThrowIfNull(probe);

        if (probe.Engine != CollectorTargetEngine.PostgreSql)
        {
            var edition = string.IsNullOrEmpty(probe.EngineEditionDescription)
                ? DescribeEngineEdition(probe.EngineEdition)
                : probe.EngineEditionDescription;
            var agentClause = probe.IsAzureSqlDb
                ? "Agent surface: not applicable (Azure SQL Database)"
                : probe.HasMsdbAccess
                    ? "msdb access: yes"
                    : "msdb access: NO (failed-job alerts unavailable)";
            return $"SQL major version {probe.MajorVersion}, {edition}, {agentClause}";
        }

        var target = probe.ToTargetInfo();
        var postgresDefinitions = CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql)
            .ToList();
        var skipped = postgresDefinitions
            .Where(d => !CollectorCatalog.AppliesTo(d, target))
            .Select(d => d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

        var role = probe.IsInRecovery ? "reader (in recovery)" : "writer";
        var flavour = probe.IsAurora ? "Aurora" : "not Aurora";
        var applies = skipped.Count == 0
            ? $"all {postgresDefinitions.Count} PostgreSQL collectors apply"
            : $"{postgresDefinitions.Count - skipped.Count} of {postgresDefinitions.Count} PostgreSQL collectors apply " +
              $"(skipped: {string.Join(", ", skipped)})";

        return $"PostgreSQL {probe.PostgresMajorVersion} (server_version_num {probe.PostgresVersionNum}), " +
            $"{role}, {flavour}: {applies}";
    }

    /// <summary>Human-readable SERVERPROPERTY('EngineEdition') description for the probe result.
    /// <para>Delegates to <see cref="CollectorEngineCapability.DescribeEngineEdition"/> (#2511), so the edition table is not duplicated.</para>
    /// </summary>
    public static string DescribeEngineEdition(int engineEdition) =>
        CollectorEngineCapability.DescribeEngineEdition(engineEdition);

    /// <summary>
    /// #6893: the edition the add-server result line names. EngineEdition 2 is Standard AND Web, so a box that says <c>Web Edition</c> or
    /// <c>Express Edition</c> in <c>SERVERPROPERTY('Edition')</c> is named from that text. Anything else keeps the engine edition's description.
    /// </summary>
    public static string DescribeEditionForProbe(int engineEdition, string? editionName)
    {
        if (!string.IsNullOrWhiteSpace(editionName))
        {
            var trimmed = editionName.TrimStart();
            if (trimmed.StartsWith("Web Edition", StringComparison.OrdinalIgnoreCase))
            {
                return "Web";
            }

            if (trimmed.StartsWith("Express Edition", StringComparison.OrdinalIgnoreCase))
            {
                return "Express";
            }
        }

        return DescribeEngineEdition(engineEdition);
    }

    /// <summary>
    /// #9697: the facts the service's "Connected" line names. A SQL Server target gives its major version, engine type (<c>Box</c>,
    /// <c>AzureSqlDb</c> or <c>ManagedInstance</c>) and edition, in the words <c>--test-connection</c> prints
    /// (<see cref="DescribeEditionForProbe"/>). A PostgreSQL target gives its major version and
    /// <see cref="MonitoredEngineKind.DescribeEngineKind"/>'s words.
    /// </summary>
    public static string DescribeConnectedFacts(CollectorTargetInfo target, int engineEdition, string? editionName, bool isHorizonDb = false)
    {
        ArgumentNullException.ThrowIfNull(target);

        if (target.Engine == CollectorTargetEngine.PostgreSql)
        {
            return $"major {target.PostgresMajorVersion}, engine {MonitoredEngineKind.DescribeEngineKind(MonitoredEngineKind.For(target), isHorizonDb)}";
        }

        var engineType = target.IsAzureSqlDb ? "AzureSqlDb" : target.IsAzureManagedInstance ? "ManagedInstance" : "Box";
        return $"major {target.SqlMajorVersion}, engine {engineType}, edition {DescribeEditionForProbe(engineEdition, editionName)}";
    }
}

/// <summary>
/// The outcome of <see cref="DarlingServerConnector.ProbeAsync"/>. Carries no credentials, so it is safe in
/// <c>config_command.result_json</c> and the CLI. PostgreSQL facts are trailing optional parameters. On PostgreSQL
/// <see cref="MajorVersion"/> and <see cref="EngineEdition"/> are 0 and <see cref="HasMsdbAccess"/> is meaningless.
/// </summary>
public sealed record ConnectionProbeResult(
    bool Success,
    int MajorVersion,
    int EngineEdition,
    string? EngineEditionDescription,
    bool IsAzureSqlDb,
    bool IsAzureManagedInstance,
    bool IsAwsRds,
    bool HasMsdbAccess,
    string? Error,
    CollectorTargetEngine Engine = CollectorTargetEngine.SqlServer,
    int PostgresMajorVersion = 0,
    int PostgresVersionNum = 0,
    bool IsAurora = false,
    bool IsInRecovery = false,
    /* #2280: the database the connection ACTUALLY reached, so a registration-time collision check can compare
       what the SERVER says against what other registrations claim, rather than comparing two claims. Trailing
       and defaulted, so every existing construction of this record still compiles unchanged. */
    string? ConnectedDatabase = null,
    /* #3604: the wait-tier fact, so --test-connection's "which collectors would run" count is computed
       against the same shape the gate reads. Trailing and defaulted for the #2280 reason. */
    bool HasPgWaitSamplingExtension = false,
    /* #6183: the failure was SqlClient's native library not loading. No SQL Server connection can work from this
       install, so a caller that probes several servers says so once instead of once per server. Trailing and
       defaulted, like the fields above. */
    bool SqlClientNativeLoadFailed = false,
    /* #6285: the machine and instance name the SQL Server reached calls itself (SERVERPROPERTY('ServerName')), read on this
       same connection, so add_servers and edit_server can tell one machine reached under two names. Null when the probe
       read none: a failed connection, an Azure SQL Database, or a PostgreSQL role that may not read the cluster identity (#6339). Trailing and defaulted, like the fields above. */
    string? MachineIdentity = null,
    /* #6254: the Query Store replica host the test also opened, and the error when it would not open. Null host: the server has no
       replica (or is a PostgreSQL target or an Azure SQL Database). A set error leaves Success alone, because collection reads
       the primary when the replica cannot be reached. Trailing and defaulted, like the fields above. */
    string? QueryStoreReplica = null,
    string? QueryStoreReplicaError = null,
    /* #6459: the server has a Query Store replica set and is an Azure SQL Database, which has no readable-replica Query Store read:
       the setting is saved and never used, the replica was not opened, and the note says so. Trailing and defaulted. */
    bool QueryStoreReplicaIgnoredOnAzureSqlDb = false,
    /* #6472: the sentence naming each missing base grant with the statement that adds it, or null when none is missing (or the check could
       not read). A warning beside a successful connection. Trailing and defaulted, like the fields above. */
    string? MissingGrantsNote = null,
    /* #9674: true when a failed SQL Server connect was a transport failure (a SqlException none of whose errors the server sent, see
       DarlingServerConnector.IsTransportFailure). False for a success, a server-sent error such as a login failure, any other exception
       (a secret that could not be read) and a PostgreSQL target. A failed Strict connection test gives the Strict hint only when it is
       true. Trailing and defaulted, like the fields above. */
    bool TransportFailure = false,
    /* #9693: what the failure is called when its text is withheld (DarlingServerConnector.FailureKindOf): the SQL Server error number,
       the PostgreSQL SqlState or the exception's type, for the primary and for the Query Store replica. Null for a success and for a
       result built without one. Trailing and defaulted, like the fields above. */
    string? ErrorKind = null,
    string? QueryStoreReplicaErrorKind = null,
    /* #12297: Azure Database for PostgreSQL, probed at connect, so test_connect and the registry stamp the same engine kind. Trailing and defaulted, like the fields above. */
    bool IsAzurePostgres = false,
    /* #13195: Google Cloud SQL and AlloyDB for PostgreSQL, for the same reason. */
    bool IsCloudSqlPostgres = false,
    bool IsAlloyDb = false,
    /* The target the connect built. It holds the settings some collectors need besides the engine (an Azure resource id, PgBouncer and Patroni
       addresses, an RDS endpoint). Null for a failure and for a result built without one. Never write it to an answer: it names addresses. */
    CollectorTargetInfo? GateTarget = null,
    /* #13192: Google Cloud SQL for SQL Server, probed at connect. */
    bool IsCloudSql = false,
    /* #13196: an Azure PostgreSQL target whose host is an Azure HorizonDB cluster. */
    bool IsHorizonDb = false)
{
    /// <summary>
    /// The gate's view of this target, so a count derived from <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>
    /// is exact. A result with no <see cref="GateTarget"/> is rebuilt from its own fields.
    /// </summary>
    public CollectorTargetInfo ToTargetInfo() => GateTarget ?? new()
    {
        Engine = Engine,
        IsAzureSqlDb = IsAzureSqlDb,
        IsAzureManagedInstance = IsAzureManagedInstance,
        IsAwsRds = IsAwsRds,
        IsCloudSql = IsCloudSql,
        SqlMajorVersion = MajorVersion,
        HasMsdbAccess = HasMsdbAccess,
        PostgresMajorVersion = PostgresMajorVersion,
        PostgresVersionNum = PostgresVersionNum,
        IsAurora = IsAurora,
        IsAzurePostgres = IsAzurePostgres,
        IsCloudSqlPostgres = IsCloudSqlPostgres,
        IsAlloyDb = IsAlloyDb,
        IsInRecovery = IsInRecovery,
        HasPgWaitSamplingExtension = HasPgWaitSamplingExtension,
    };
}
