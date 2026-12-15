/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Remediation;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The kill tool as a prepare step and a write step (#7108, child of #6980). The prepare step runs every check that follows the gate, and the
/// dry run, and takes stored facts (the server id and the parsed target fields), never <c>agent_action</c>. The write step takes the binding the
/// prepare step returned and sends the kill. <c>kill_session</c> calls the two in order, so its answers are what they were.
/// <para>The permit is the one proof a caller brings in: the executor refuses a call without it, and the gate that issues it needs the agent's
/// request. The write checks the binding (#7109): on SQL Server and Azure the kill batch compares the session id, the login time and
/// <c>last_request_end_time</c>, and on PostgreSQL the statement compares the pid, the start second, <c>xact_start</c> and <c>state_change</c>. A
/// session that ran something new since the dry run is refused as <c>session_changed</c> and nothing is killed. On an idle session the prepare and the
/// write in one call see the same values, so the agent's path answers as it did.</para>
/// </summary>
public sealed partial class DarlingMcpPlanForceTools
{
    /// <summary>What the prepare step stops on, shared by both engines. At most one of <see cref="FixedAnswer"/> and <see cref="NotDone"/> is set.</summary>
    internal abstract record KillPrepareStop(string? FixedAnswer, string? RecordReason, RemediationResult? NotDone)
    {
        /// <summary>True when every check passed and the dry run read the session.</summary>
        public bool Proceed => FixedAnswer is null && NotDone is null;
    }

    /// <summary>
    /// The facts that decide a SQL Server or Azure kill. Times are UTC, with the server-local value the kill batch compares kept beside it.
    /// <see cref="LoginTimeServerLocal"/> is the value the dry run matched, and the write sends it unchanged. <see cref="DatabaseId"/> is the database the
    /// dry run read the session in; the write sends it too, so a session whose running request moved it to another database is refused by the batch.
    /// </summary>
    internal sealed record SqlKillBinding(int SessionId, DateTime LoginTimeUtc, DateTime LoginTimeServerLocal, DateTime? LastRequestEndTimeUtc,
        DateTime? LastRequestEndTimeServerLocal, string? Status, int? OpenTransactionCount, int? DatabaseId = null);

    /// <summary>The facts that decide a PostgreSQL kill. <see cref="BackendStartEpoch"/> is the start second the statement compares.</summary>
    internal sealed record PgKillBinding(int Pid, string? BackendId, long BackendStartEpoch, DateTime? XactStartUtc, DateTime? StateChangeUtc, string? State);

    /// <summary>A PostgreSQL kill's binding as a proposal stores it (#7109), and as a press compares it: one shape for both.</summary>
    internal static object PgKillBindingImage(PgKillBinding binding) => new
    {
        pid = binding.Pid,
        backend_id = binding.BackendId,
        backend_start_epoch = binding.BackendStartEpoch,
        xact_start = binding.XactStartUtc,
        state_change = binding.StateChangeUtc,
        state = binding.State,
    };

    internal sealed record SqlKillPrepared(SqlKillBinding? Binding, SqlServerRemediationExecutor? Executor, ServerClock? Clock, RemediationResult? Dry,
        object? Before, string[] Warnings, string? FixedAnswer, string? RecordReason, RemediationResult? NotDone)
        : KillPrepareStop(FixedAnswer, RecordReason, NotDone);

    internal sealed record PgKillPrepared(PgKillBinding? Binding, PostgresRemediationExecutor? Executor, RemediationResult? Dry,
        object? Before, string[] Warnings, string? FixedAnswer, string? RecordReason, RemediationResult? NotDone)
        : KillPrepareStop(FixedAnswer, RecordReason, NotDone);

    /// <summary>
    /// A kill names a session id and a login time that no row Darling collected for that server holds, in the request's window (#11727). Plan force refuses an
    /// uncollected plan the same way (<see cref="PlanNotCollected"/>). Nothing is run, and the engine is not asked.
    /// </summary>
    internal const string SessionNotCollected = "session_not_collected";

    /// <summary>
    /// One row when the session is part of what Darling collected for the server since the request's window opened. $1 server_id, $2 request_id, $3 session id,
    /// $4 login_time as the server's own clock stored it, $5 login_time in UTC, $6 the database an Azure SQL Database kill is aimed at, or NULL for SQL Server. The window opens a day before the request did (the lookback the request grouping uses) and the
    /// request row is read for it, so a call whose request is unknown falls back to the last day. <c>opened_at</c> is a timestamptz, so the window start is converted
    /// to a UTC timestamp once, whatever the session's TimeZone is; <c>collection_time</c> is a naive UTC timestamp. A head blocker counts when its stored sign-in
    /// time is the one named, which is the value <c>get_blocking</c> hands out as blocking_login_time. A blocked session, a blocked-process report's blocked side and an
    /// active query count by session id: the collectors store no sign-in time for them, so only a row collected at or after the named session's login counts, and a
    /// row an earlier holder of the same id left cannot vouch for this one. The kill batch still compares the login time named with the engine's.
    /// On Azure SQL Database one server_id covers many databases and a session id is only unique inside one, so every arm also needs the row's <c>database_name</c> to be the target
    /// database ($6); a row with no database_name cannot be placed there and does not count. All three tables store <c>database_name</c>, so no arm goes unfiltered.
    /// </summary>
    internal const string SessionCollectedSql = @"
WITH w AS (SELECT (COALESCE((SELECT r.opened_at FROM config.investigation_requests AS r WHERE r.request_id = $2), now()) AT TIME ZONE 'UTC') - interval '1 day' AS since)
SELECT EXISTS (SELECT 1 FROM collect.dmv_blocking_snapshots AS b, w
               WHERE b.server_id = $1 AND b.collection_time >= w.since AND ($6::text IS NULL OR b.database_name = $6)
                 AND ((b.blocking_spid = $3 AND b.blocking_login_time = $4) OR (b.blocked_spid = $3 AND b.collection_time >= $5)))
    OR EXISTS (SELECT 1 FROM collect.blocked_process_reports AS b, w
               WHERE b.server_id = $1 AND b.collection_time >= w.since AND b.collection_time >= $5 AND b.blocked_spid = $3 AND ($6::text IS NULL OR b.database_name = $6))
    OR EXISTS (SELECT 1 FROM collect.query_snapshots AS q, w
               WHERE q.server_id = $1 AND q.collection_time >= w.since AND q.collection_time >= $5 AND q.session_id = $3 AND ($6::text IS NULL OR q.database_name = $6))";

    /// <summary>
    /// True when <see cref="SessionCollectedSql"/> finds the session. <paramref name="loginServerLocal"/> is the login time on the monitored server's own clock, the
    /// frame <c>blocking_login_time</c> is stored in. <paramref name="loginUtc"/> is the same instant in UTC, the frame every <c>collection_time</c> is stored in
    /// (the collector runner stamps each run with <c>DateTime.UtcNow</c> before it reads the DMV, so a row stamped at or after a login was read after it).
    /// <paramref name="azureDatabase"/> is the Azure SQL Database the kill is aimed at, null on SQL Server.
    /// </summary>
    internal static async Task<bool> SessionIsCollectedAsync(NpgsqlDataSource owner, int serverId, Guid requestId, int sessionId, DateTime loginServerLocal, DateTime loginUtc, string? azureDatabase, CancellationToken ct)
    {
        await using var command = owner.CreateCommand(SessionCollectedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = requestId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = sessionId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(loginServerLocal, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(loginUtc, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)azureDatabase ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        return await command.ExecuteScalarAsync(ct) is true;
    }

    /// <summary>The refusal for <see cref="SessionNotCollected"/>.</summary>
    internal static string SessionNotCollectedMessage(string serverDisplayName, int sessionId) =>
        $"Session {sessionId} with that login_time is in none of the blocking or active-query rows Darling collected for {serverDisplayName} in this request's window, so it is not killed from here. Take session_id and login_time from get_blocking. Nothing was run.";

    /// <summary>
    /// One row when the backend is part of what Darling collected for a PostgreSQL server since the request's window opened (#11727). $1 server_id, $2 request_id,
    /// $3 the backend_id the collectors store (the start second and the pid, <see cref="PostgresBackendId.Pack"/>), $4 the backend's start time in UTC. The window is the one
    /// <see cref="SessionCollectedSql"/> uses. Both collectors store the backend_id, so a row names the pid and its start second together, and only a row collected at or
    /// after the start counts.
    /// </summary>
    internal const string BackendCollectedSql = @"
WITH w AS (SELECT (COALESCE((SELECT r.opened_at FROM config.investigation_requests AS r WHERE r.request_id = $2), now()) AT TIME ZONE 'UTC') - interval '1 day' AS since)
SELECT EXISTS (SELECT 1 FROM collect.pg_blocking_edges AS e, w
               WHERE e.server_id = $1 AND e.collection_time >= w.since AND e.collection_time >= $4
                 AND (e.blocked_backend_id = $3 OR e.blocking_backend_id = $3))
    OR EXISTS (SELECT 1 FROM collect.pg_session_states AS s, w
               WHERE s.server_id = $1 AND s.collection_time >= w.since AND s.collection_time >= $4 AND s.backend_id = $3)";

    /// <summary>
    /// True when <see cref="BackendCollectedSql"/> finds the backend. The collector derives the start second with <c>extract(epoch ...)::bigint</c>, which rounds to the
    /// nearest second, so the lower bound is one second before the named start: a row written in the half second the rounding moved the start forward still counts.
    /// </summary>
    internal static async Task<bool> BackendIsCollectedAsync(NpgsqlDataSource owner, int serverId, Guid requestId, int pid, long startEpoch, CancellationToken ct)
    {
        var startUtc = DateTimeOffset.FromUnixTimeSeconds(startEpoch).UtcDateTime.AddSeconds(-1);
        await using var command = owner.CreateCommand(BackendCollectedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = requestId, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Uuid });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = PostgresBackendId.Pack(startEpoch, pid), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        return await command.ExecuteScalarAsync(ct) is true;
    }

    /// <summary>The refusal for <see cref="SessionNotCollected"/> on a PostgreSQL target.</summary>
    internal static string BackendNotCollectedMessage(string serverDisplayName, int pid) =>
        $"Backend {pid} with that backend_id is in none of the blocking or session-state rows Darling collected for {serverDisplayName} in this request's window, so it is not killed from here. Take session_id and backend_id from get_pg_blocking or get_pg_session_states. Nothing was run.";

    /// <summary>The kill batch of either SQL Server engine. The Azure kill reads its database from the permit, the one the gate was asked about.</summary>
    private static Task<RemediationResult> KillSqlBatchAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, bool azure,
        int sessionId, DateTime loginServerLocal, bool dryRun, CancellationToken ct, KillExpectedActivity? expected = null) =>
        !azure
            ? executor.KillSessionAsync(permit, sessionId, loginServerLocal, dryRun, ct, expected)
            : executor.KillAzureSessionAsync(permit, sessionId, loginServerLocal, dryRun, ct, expected);

    /// <summary>
    /// The Azure SQL Database kill's database refusals (<c>database_excluded</c>, <c>database_not_monitored</c>) as a stop the caller records and answers, or null
    /// when the database passes (#11770). They read only the store: the server's entry and the database names Darling collected. The kill tool asks them before the
    /// collected-session check, so a database the target may not act in is refused as such rather than as an uncollected session. <paramref name="clock"/> rides
    /// along on the stop for a caller that has it.
    /// </summary>
    private static async Task<SqlKillPrepared?> AzureKillDatabaseStopAsync(NpgsqlDataSource postgres, int serverId, ServerRow row, string database,
        ServerClock? clock, CancellationToken ct)
    {
        var refusal = await AzureKillDatabaseAsync(postgres, serverId, row, database, ct);
        return refusal is null
            ? null
            : new SqlKillPrepared(null, null, clock, null, null, [], DarlingAgentActionGate.RefusalAnswer(refusal), refusal.Reason, null);
    }

    /// <summary>
    /// Prepare step, SQL Server and Azure SQL Database: the server's clock, its settings row, the Azure database checks, the dry-run batch and, on SQL Server, the
    /// exclusion list against the database the batch read the session in.
    /// <paramref name="postgres"/> is the store's read data source and <paramref name="owner"/> the store owner's. The caller records
    /// <see cref="KillPrepareStop.RecordReason"/> as a refusal on its request, then answers <see cref="KillPrepareStop.FixedAnswer"/>, or renders
    /// <see cref="KillPrepareStop.NotDone"/> with its own dry-run flag. <paramref name="knownClock"/> is the server's clock when the caller already read it.
    /// <paramref name="azureDatabaseChecked"/> is true when the caller already ran the Azure database checks (<see cref="AzureKillDatabaseStopAsync"/>) and they
    /// passed, so this step does not run them again (#11770).
    /// </summary>
    internal static async Task<SqlKillPrepared> PrepareKillSessionAsync(NpgsqlDataSource postgres, NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit,
        int serverId, string displayName, bool azure, int sessionId, DateTime loginUtc, string? targetDatabase, CancellationToken ct, ServerClock? knownClock = null,
        bool azureDatabaseChecked = false)
    {
        /* login_time is the engine's own local clock. Without the server's clock Darling cannot say what the UTC value means there, and it does not guess.
           The kill tool reads the clock once for its collected-session check and passes it in, so both see one answer (#11727). */
        var clock = knownClock ?? await DarlingServerClockReader.ReadOrNullAsync(postgres, serverId, ct);
        if (clock is null)
        {
            return new SqlKillPrepared(null, null, null, null, null, [],
                Answer("refused", ServerClockUnknown,
                    $"Darling has not collected {displayName}'s clock yet, so it cannot turn login_time into that server's own time. Nothing was run."),
                ServerClockUnknown, null);
        }

        var loginLocal = clock.ToServerLocal(loginUtc);

        var row = await ReadServerRowAsync(owner, serverId, ct);
        if (row is null)
        {
            return new SqlKillPrepared(null, null, clock, null, null, [],
                Answer("failed", "server_row_missing", $"{displayName} has no row in the monitored-server settings."), null, null);
        }

        var executor = new SqlServerRemediationExecutor(serverId, row.Server, row.UserName, row.SecretSlot, logger, row.MonitoringUserName);

        /* Azure SQL Database: the database is never free-form, it is checked against the registry entry and the collected data. The kill tool checks it
           before its collected-session check and says so (#11770). */
        if (azure && !azureDatabaseChecked && await AzureKillDatabaseStopAsync(postgres, serverId, row, targetDatabase!, clock, ct) is { } databaseStop)
            return databaseStop;

        /* One batch decides, for a dry run and before a write: the engine, own session, gone, reused, not a user session, the grant. */
        var dry = await KillSqlBatchAsync(executor, permit, azure, sessionId, loginLocal, dryRun: true, ct);
        if (dry.Outcome != RemediationOutcome.Done)
        {
            var reason = dry.Outcome == RemediationOutcome.Refused && dry.Reason is not null ? dry.Reason : null;
            return new SqlKillPrepared(null, executor, clock, dry, null, [], null, reason, dry);
        }

        var facts = dry.Session;

        /* SQL Server: the session's current database, read in the batch that bound login_time. A database the server's entry excludes is one Darling does not act in,
           and the kill batch runs server-wide, so the exclusion list is applied here to the database the session is in, on a dry run and before a write alike; a
           database the login cannot name is refused too while the entry excludes any. Azure SQL Database checked the database it was asked about before the batch
           ran, and the batch itself refuses a session in another database. */
        if (!azure && SqlKillDatabaseRefusal(row.ExcludedDatabases, facts, sessionId) is { } databaseRefusal)
            return new SqlKillPrepared(null, executor, clock, dry, null, [], DarlingAgentActionGate.RefusalAnswer(databaseRefusal), databaseRefusal.Reason, null);

        var binding = new SqlKillBinding(
            sessionId,
            facts?.LoginTime is { } login ? clock.ToUtc(login) : loginUtc,
            loginLocal,
            facts?.LastRequestEndTime is { } ended ? clock.ToUtc(ended) : null,
            facts?.LastRequestEndTime,
            facts?.Status,
            facts?.OpenTransactionCount,
            facts?.DatabaseId);
        return new SqlKillPrepared(binding, executor, clock, dry, KillSessionImage(facts, clock), KillWarnings(facts), null, null, null);
    }

    /// <summary>
    /// SQL Server: the refusal the session's current database earns, or null when the kill may go on. A database on the server's exclusion list is one
    /// Darling does not act in (<c>database_excluded</c>). A database the remediation login cannot name (<c>DB_NAME</c> is NULL when VIEW ANY DATABASE is
    /// denied and the login has no user there) is refused whenever the entry excludes any database (<c>session_database_unknown</c>): the kill cannot show
    /// that the database is not an excluded one, so it does not run. With no exclusions there is nothing the name could be on, and the kill goes on.
    /// </summary>
    internal static AgentActionRefusal? SqlKillDatabaseRefusal(string[]? excludedDatabases, KillSessionFacts? facts, int sessionId)
    {
        if (facts?.DatabaseName is { } database)
        {
            return IsExcludedDatabase(excludedDatabases, database)
                ? ExcludedDatabaseRefusal(database, $"Session {sessionId} is connected to that database, so it is not killed from here.")
                : null;
        }

        if (excludedDatabases is null || !excludedDatabases.Any(e => !string.IsNullOrWhiteSpace(e)))
            return null;

        var id = facts?.DatabaseId is { } databaseId ? $" (database_id {databaseId})" : "";
        return new AgentActionRefusal(SessionDatabaseUnknown,
            $"The database session {sessionId} is in{id} could not be named: the remediation login cannot see it, as when VIEW ANY DATABASE is denied and the login has no user in that database. "
            + "This server's entry excludes databases, so the kill does not run until the session's database is known not to be one of them. "
            + "A person can run GRANT VIEW ANY DATABASE TO <remediation login>, or give the login a user in that database. Nothing was run.");
    }

    /// <summary>
    /// Write step, SQL Server and Azure SQL Database: sends the kill batch for the session the binding names. The batch checks the session id, the
    /// login time, <c>last_request_end_time</c> and the session's <c>database_id</c> (a NULL equals only a NULL), and kills nothing when the last end
    /// time or the database changed. The caller wraps this in its journal.
    /// </summary>
    internal static Task<RemediationResult> WriteKillSessionAsync(SqlServerRemediationExecutor executor, ServerActionPermit permit, bool azure,
        SqlKillBinding binding, CancellationToken ct) =>
        KillSqlBatchAsync(executor, permit, azure, binding.SessionId, binding.LoginTimeServerLocal, dryRun: false, ct,
            new KillExpectedActivity(binding.LastRequestEndTimeServerLocal, binding.DatabaseId));

    /// <summary>
    /// Prepare step, PostgreSQL: the settings row and the dry-run read of the backend (gone, own session, start time, reused, client session, and
    /// what the login may do).
    /// </summary>
    internal static async Task<PgKillPrepared> PrepareKillBackendAsync(NpgsqlDataSource owner, ILogger logger, ServerActionPermit permit,
        int serverId, string displayName, int pid, long startEpoch, CancellationToken ct)
    {
        var row = await ReadServerRowAsync(owner, serverId, ct);
        if (row is null)
        {
            return new PgKillPrepared(null, null, null, null, [],
                Answer("failed", "server_row_missing", $"{displayName} has no row in the monitored-server settings."), null, null);
        }

        var executor = new PostgresRemediationExecutor(serverId, row.Server, row.UserName, row.SecretSlot, logger, row.MonitoringUserName);
        var dry = await executor.KillBackendAsync(permit, pid, startEpoch, dryRun: true, ct);
        if (dry.Outcome != RemediationOutcome.Done)
        {
            var reason = dry.Outcome == RemediationOutcome.Refused && dry.Reason is not null ? dry.Reason : null;
            return new PgKillPrepared(null, executor, dry, null, [], null, reason, dry);
        }

        var facts = dry.PgSession;
        var binding = new PgKillBinding(pid, facts?.BackendId, startEpoch, facts?.XactStartUtc, facts?.StateChangeUtc, facts?.State);
        return new PgKillPrepared(binding, executor, dry, PgKillSessionImage(facts), PgKillWarnings(facts), null, null, null);
    }

    /// <summary>
    /// Write step, PostgreSQL: ends the backend the binding names. The statement checks the pid, the start second, <c>xact_start</c> and
    /// <c>state_change</c> (a NULL equals only a NULL), and ends nothing when either changed. The caller wraps this in its journal.
    /// </summary>
    internal static Task<RemediationResult> WriteKillBackendAsync(PostgresRemediationExecutor executor, ServerActionPermit permit, PgKillBinding binding,
        CancellationToken ct) =>
        executor.KillBackendAsync(permit, binding.Pid, binding.BackendStartEpoch, dryRun: false, ct,
            new PgKillExpectedActivity(binding.XactStartUtc, binding.StateChangeUtc));
}
