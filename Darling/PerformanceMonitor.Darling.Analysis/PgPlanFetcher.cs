/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Darling's <see cref="IPlanFetcher"/>: fetches plan XML live from the MONITORED SQL Server's plan cache, never stored in Postgres.
/// The constructor takes a <c>Func&lt;int serverId, string?&gt;</c> resolver because this project does not reference the Service
/// project. A null (unknown or disconnected server), a plan missing from the cache, or any failure gives null, so a plan fetch never
/// fails an analysis run. Connect and command budgets are clamped onto the resolved connection string.
/// </summary>
public sealed class PgPlanFetcher : IPlanFetcher
{
    /// <summary>The Dashboard twin's query verbatim — plan_handle arrives as the '0x...' hex
    /// string the collectors persist and converts server-side (CONVERT style 1).</summary>
    public const string PlanQuery = @"
SET NOCOUNT ON;
SELECT query_plan
FROM sys.dm_exec_query_plan(CONVERT(varbinary(64), @plan_handle, 1));";

    /// <summary>
    /// The plan of one statement of the batch (#9195): the same plan_handle, narrowed by the statement's byte offsets into the batch text.
    /// <c>@statement_end_offset</c> of -1 runs to the end of the batch. The text DMV returns the plan as <c>nvarchar(max)</c>, which the live
    /// plan read takes in chunks like the batch plan's <c>xml</c>.
    /// </summary>
    public const string StatementPlanQuery = @"
SET NOCOUNT ON;
SELECT query_plan
FROM sys.dm_exec_text_query_plan(CONVERT(varbinary(64), @plan_handle, 1), @statement_start_offset, @statement_end_offset);";

    /// <summary>
    /// The command that fetches a live plan: the one statement's plan when <paramref name="statement"/> carries its
    /// byte offsets (the end offset is passed as it is, -1 included), otherwise the whole batch's plan.
    /// </summary>
    internal static SqlCommand CreatePlanCommand(SqlConnection connection, string planHandle, (int Start, int End)? statement)
    {
        SqlCommand command;
        if (statement is { } offsets)
        {
            command = new SqlCommand(StatementPlanQuery, connection);
            command.Parameters.AddWithValue("@plan_handle", planHandle);
            command.Parameters.Add(new SqlParameter("@statement_start_offset", SqlDbType.Int) { Value = offsets.Start });
            command.Parameters.Add(new SqlParameter("@statement_end_offset", SqlDbType.Int) { Value = offsets.End });
        }
        else
        {
            command = new SqlCommand(PlanQuery, connection);
            command.Parameters.AddWithValue("@plan_handle", planHandle);
        }

        command.CommandTimeout = 15;
        return command;
    }

    private readonly Func<int, string?> _connectionStringResolver;
    private readonly ILogger? _logger;
    private readonly Func<int, CancellationToken, Task<bool>>? _isAzureSqlDatabase;

    /// <param name="connectionStringResolver">The registration's connection string of a server id, or null.</param>
    /// <param name="logger">Where a failed fetch is logged.</param>
    /// <param name="isAzureSqlDatabase">Whether a server id is an Azure SQL Database (#13652). Without it, every plan is read on the
    /// registration's connection.</param>
    public PgPlanFetcher(
        Func<int, string?> connectionStringResolver, ILogger? logger = null,
        Func<int, CancellationToken, Task<bool>>? isAzureSqlDatabase = null)
    {
        _connectionStringResolver = connectionStringResolver ?? throw new ArgumentNullException(nameof(connectionStringResolver));
        _logger = logger;
        _isAzureSqlDatabase = isAzureSqlDatabase;
    }

    public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken) =>
        FetchAsync(serverId, null, planHandle, null, cancellationToken);

    public Task<string?> FetchStatementPlanXmlAsync(
        int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken) =>
        FetchAsync(serverId, null, planHandle, (statementStartOffset, statementEndOffset), cancellationToken);

    public Task<string?> FetchPlanXmlAsync(int serverId, string? databaseName, string planHandle, CancellationToken cancellationToken) =>
        FetchAsync(serverId, databaseName, planHandle, null, cancellationToken);

    public Task<string?> FetchStatementPlanXmlAsync(
        int serverId, string? databaseName, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken) =>
        FetchAsync(serverId, databaseName, planHandle, (statementStartOffset, statementEndOffset), cancellationToken);

    /// <summary>
    /// The connection string a plan of <paramref name="databaseName"/> is read on (#13652), Lite's <c>GetLivePlanConnectionString</c>: an Azure
    /// SQL Database shows only the connected database's plans and refuses a call into another one, so there it targets that database. Any other
    /// or unknown edition, and an unknown database, keep the registration's. Null for an unknown or disconnected server.
    /// </summary>
    internal async Task<string?> LivePlanConnectionStringAsync(int serverId, string? databaseName, CancellationToken cancellationToken)
    {
        var connectionString = _connectionStringResolver(serverId);
        if (string.IsNullOrEmpty(connectionString) || string.IsNullOrWhiteSpace(databaseName) || _isAzureSqlDatabase is null)
        {
            return connectionString;
        }

        bool isAzureSqlDatabase;
        try
        {
            isAzureSqlDatabase = await _isAzureSqlDatabase(serverId, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug("[PgPlanFetcher] The engine edition of server {ServerId} is not known: {Message}", serverId, ex.Message);
            return connectionString;
        }

        return isAzureSqlDatabase
            ? new SqlConnectionStringBuilder(connectionString) { InitialCatalog = databaseName }.ConnectionString
            : connectionString;
    }

    private async Task<string?> FetchAsync(
        int serverId, string? databaseName, string planHandle, (int Start, int End)? statement, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(planHandle))
        {
            return null;
        }

        try
        {
            var connectionString = await LivePlanConnectionStringAsync(serverId, databaseName, cancellationToken);
            if (string.IsNullOrEmpty(connectionString))
            {
                /* Unknown or not-currently-connected server — degrade like Lite's lookup miss. */
                return null;
            }

            var builder = new SqlConnectionStringBuilder(connectionString)
            {
                ConnectTimeout = 10,
                CommandTimeout = 15
            };

            await using var connection = new SqlConnection(builder.ConnectionString);
            await connection.OpenAsync(cancellationToken);

            await using var command = CreatePlanCommand(connection, planHandle, statement);

            // #9195: a batch plan can be ten megabytes, and ExecuteScalarAsync's CPU grows faster than the plan does.
            return await LivePlanXmlRead.FirstValueAsync(command, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #2443: an abandoned fetch is not a plan that failed to come back. Degrading it to null
               here would log an ERROR for work we called off AND let the pass carry on enriching
               against a token that has already fired — the sibling by-sql_handle fetch has excluded
               cancellation from this arm since it was written, and this one now agrees. */
            _logger?.LogError("[PgPlanFetcher] Failed to fetch plan for handle {PlanHandle}: {Message}", planHandle, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// The database-name to QUOTENAME validation (Lite's <c>GetValidatedDatabaseNameAsync</c>): resolves the caller-supplied database name to its
    /// quoted form via <c>sys.databases</c>, so the by-sql_handle fetch's three-part <c>[db].sys.sp_executesql</c> is never a SQL-injection
    /// vector. Public const so a test can pin the shape.
    /// </summary>
    public const string ValidateDatabaseSql = @"
SELECT
    quoted_name = QUOTENAME(d.name)
FROM sys.databases AS d
WHERE d.name = @database_name;";

    /// <summary>
    /// The by-sql_handle plan fetch's inner statement (Lite's <c>FetchPlanBySqlHandleAsync</c> body): the stored statement's plan by
    /// sql_handle + the exact statement offsets, newest execution first. A deadlock-graph process or blocked-process-report frame carries this
    /// key and no plan_handle. Public const so a test can pin the DMV shape and read-only-ness.
    /// </summary>
    public const string SqlHandlePlanInnerSql = @"
SELECT TOP (1)
    query_plan_text = tqp.query_plan
FROM sys.dm_exec_query_stats AS qs
OUTER APPLY sys.dm_exec_text_query_plan(qs.plan_handle, qs.statement_start_offset, qs.statement_end_offset) AS tqp
WHERE qs.sql_handle = @h
AND   qs.statement_start_offset = @stmt_start
AND   qs.statement_end_offset = @stmt_end
AND   tqp.query_plan IS NOT NULL
ORDER BY
    qs.last_execution_time DESC
OPTION(RECOMPILE);";

    /// <summary>
    /// Fetches a cached plan BY SQL_HANDLE + statement offsets, for deadlock-graph and blocked-process-report XE payloads that carry only
    /// a sql_handle. Same degrade semantics as the plan_handle fetch for <paramref name="serverId"/>. Validates the database
    /// name to QUOTENAME (without a known one it runs in the connected database) and never throws.
    /// </summary>
    public async Task<string?> FetchPlanBySqlHandleAsync(
        int serverId, string? databaseName, string sqlHandleHex,
        int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(sqlHandleHex))
        {
            return null;
        }

        var handleBytes = HexStringToBytes(sqlHandleHex);
        if (handleBytes is null || handleBytes.Length == 0)
        {
            return null;
        }

        try
        {
            var connectionString = await LivePlanConnectionStringAsync(serverId, databaseName, cancellationToken);
            if (string.IsNullOrEmpty(connectionString))
            {
                return null;
            }

            var builder = new SqlConnectionStringBuilder(connectionString)
            {
                ConnectTimeout = 10,
                CommandTimeout = 30,
            };

            await using var connection = new SqlConnection(builder.ConnectionString);
            await connection.OpenAsync(cancellationToken);

            var query = PlanBySqlHandleStatement(await GetValidatedDatabaseNameAsync(connection, databaseName, cancellationToken));

            await using var command = new SqlCommand(query, connection) { CommandTimeout = 30 };
            command.Parameters.Add(new SqlParameter("@h", SqlDbType.VarBinary, 64) { Value = handleBytes });
            command.Parameters.Add(new SqlParameter("@stmt_start", SqlDbType.Int) { Value = statementStartOffset });
            command.Parameters.Add(new SqlParameter("@stmt_end", SqlDbType.Int) { Value = statementEndOffset });

            // #11484: read in chunks, as the batch plan fetch above does (#9195).
            return await LivePlanXmlRead.FirstValueAsync(command, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogError("[PgPlanFetcher] Failed to fetch plan for sql_handle {SqlHandle}: {Message}", sqlHandleHex, ex.Message);
            return null;
        }
    }

    /// <summary>
    /// The by-sql_handle read for an already quoted database name. Without a known database it runs in the connected one: an Azure SQL
    /// Database refuses a call into any other, <c>master</c> included (#13652).
    /// </summary>
    internal static string PlanBySqlHandleStatement(string? quotedDbName)
    {
        var prefix = quotedDbName is null ? "" : quotedDbName + ".";
        return $@"
EXECUTE {prefix}sys.sp_executesql
    N'{SqlHandlePlanInnerSql}',
    N'@h varbinary(64), @stmt_start integer, @stmt_end integer',
    @h, @stmt_start, @stmt_end;";
    }

    /// <summary>Resolves a database name to its QUOTENAME'd form (null when unknown) — the injection guard for
    /// the three-part <c>sp_executesql</c>. A null/blank name short-circuits to null (the read runs in the connected database).</summary>
    private static async Task<string?> GetValidatedDatabaseNameAsync(
        SqlConnection connection, string? databaseName, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(databaseName))
        {
            return null;
        }

        await using var command = new SqlCommand(ValidateDatabaseSql, connection) { CommandTimeout = 30 };
        command.Parameters.Add(new SqlParameter("@database_name", SqlDbType.NVarChar, 128) { Value = databaseName });
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result as string;
    }

    /// <summary>Parses a '0x…' (or bare) hex handle to bytes; null for a malformed / odd-length string (Lite's
    /// <c>HexStringToBytes</c> verbatim).</summary>
    internal static byte[]? HexStringToBytes(string hex)
    {
        if (string.IsNullOrEmpty(hex))
        {
            return null;
        }

        var start = hex.StartsWith("0x", StringComparison.OrdinalIgnoreCase) ? 2 : 0;
        var len = hex.Length - start;
        if (len <= 0 || (len % 2) != 0)
        {
            return null;
        }

        var bytes = new byte[len / 2];
        for (int i = 0; i < bytes.Length; i++)
        {
            if (!byte.TryParse(hex.AsSpan(start + i * 2, 2), NumberStyles.HexNumber, CultureInfo.InvariantCulture, out bytes[i]))
            {
                return null;
            }
        }

        return bytes;
    }
}
