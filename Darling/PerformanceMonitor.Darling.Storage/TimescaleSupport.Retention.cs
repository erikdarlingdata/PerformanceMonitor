/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /// <summary>Raw-tier retention horizon: past the hourly CAGG's <see cref="HourlyRefreshStartOffset"/> refresh window (#3012),
    /// so the raw drop never outruns the aggregate that preserves it.</summary>
    public const string RawRetentionInterval = "4 days";

    /// <summary>
    /// Hourly-CAGG-tier retention horizon, past the daily CAGG's 4-day refresh window (5 days for a daily-parented daily)
    /// so the hourly drop never outruns the daily aggregate. The interval-grain daily carries
    /// <see cref="IntervalDailyRetentionInterval"/> (#1958).
    ///
    /// <para>90 days (#1937) so month-plus viewer windows find hourly data. Raising it needs
    /// <see cref="RetentionTierRouter.HourlyMaxAge"/> and, for existing stores, <see cref="ConvergeRetentionHorizonSql"/>
    /// to follow.</para>
    /// </summary>
    public const string HourlyRetentionInterval = "90 days";

    /// <summary>
    /// Retention horizon for the INTERVAL-grain dedup layer (#1849): keep <see cref="QueryStoreStatsIntervalHourlyView"/>
    /// 7 days, sized in #1849 and #1581.
    ///
    /// <para>It must exceed <see cref="RawRetentionInterval"/> with margin, because the raw purge is gated on this view
    /// covering raw's oldest row and equal horizons would race. Nothing reads this view, and its consumers refresh over
    /// at most <see cref="DailyRefreshStartOffset"/>.</para>
    /// </summary>
    public const string IntervalRetentionInterval = "7 days";

    /// <summary>
    /// Retention horizon for the interval-grain DAILY dedup layer (#1869): keep
    /// <see cref="QueryStoreStatsIntervalDailyView"/> 12 days, sized in #1581.
    ///
    /// <para>The interval-grain hourly's purge is gated on THIS view covering it, so this view must outlive its source or
    /// that gate never releases. 12 against 7 leaves a margin, pinned as a test invariant.
    /// <see cref="QueryStoreStatsDayGrainDailyView"/> is kept indefinitely like every other daily.</para>
    /// </summary>
    public const string IntervalDailyRetentionInterval = "12 days";

    /// <summary>
    /// A TimescaleDB retention policy: a background job that DROPs chunks older than <paramref name="dropAfter"/>.
    /// <c>if_not_exists</c> so a restart re-converges. The drop is a chunk-level DROP TABLE, so it needs no off-hours
    /// window.
    ///
    /// <para>No <c>scheduled</c> argument (#1705): <c>add_retention_policy</c> has never accepted one on TimescaleDB 2.x
    /// and passing it fails with <c>42883</c>. The caller creates and pauses inside ONE transaction instead
    /// (<see cref="PauseJobSql"/>, #1680).</para>
    ///
    /// <para>Returns the new policy's <c>job_id</c>, or <c>-1</c> when <c>if_not_exists</c> matched an existing policy.
    /// The caller must not feed that -1 to <c>alter_job</c>.</para>
    /// </summary>
    public static string AddRetentionPolicySql(string relation, string dropAfter)
        => $"SELECT add_retention_policy('collect.{relation}', drop_after => INTERVAL '{dropAfter}', if_not_exists => true)";

    /// <summary>
    /// Pauses a just-created job by id. Run in the SAME transaction as <see cref="AddRetentionPolicySql"/>: the job
    /// scheduler cannot see the <c>bgw_job</c> row until commit, and by then it reads <c>scheduled = false</c> (#1680).
    /// <c>job_id</c> is <c>integer</c>, not bigint (the #1586 cast trap). $1 the job id.
    /// </summary>
    public const string PauseJobSql = "SELECT alter_job($1::integer, scheduled => false)";

    /// <summary>
    /// Arms a retention policy that was created paused. Separated from creation because TimescaleDB runs a new
    /// policy's first check IMMEDIATELY at creation, not on its next interval (#1680).
    /// </summary>
    public static string ArmRetentionPolicySql(string relation)
        => SetRetentionScheduleSql(relation, scheduled: true);

    /// <summary>
    /// Moves an EXISTING retention policy onto the current horizon constant (#1937) and touches nothing else.
    /// <c>add_retention_policy(if_not_exists =&gt; true)</c> returns -1 for an existing policy and leaves its old
    /// <c>drop_after</c> in place, so an upgraded store would keep the old horizon.
    ///
    /// <para>The <c>IS DISTINCT FROM</c> guard compares as INTERVAL, so a policy on the right horizon is a no-op. Only
    /// <c>config</c> is named, so the job's SCHEDULED state and <c>next_start</c> are preserved: a policy #1877 holds
    /// paused stays paused, and converging never triggers an immediate purge.</para>
    /// </summary>
    public static string ConvergeRetentionHorizonSql(string relation)
        => $@"SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{{drop_after}}', to_jsonb($1::text)))
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'
AND   (j.config->>'drop_after')::interval IS DISTINCT FROM $1::interval";

    /// <summary>
    /// #4299: the three raw retention jobs (<see cref="RawTierCoverage"/>) are NEVER scheduled by TimescaleDB's job
    /// runner. This forces <c>scheduled = false</c> and records the coverage gate's verdict in
    /// <c>config-&gt;&gt;'darling_armed'</c>, so the service triggers the purge with <c>CALL run_job(id)</c> from the
    /// hourly Periodic pass (never Startup).
    ///
    /// <para>The <c>||</c> merge keeps the existing keys (<c>drop_after</c>), which a bare <c>config =</c> would drop.
    /// <c>$1</c> is the armed verdict (<c>true</c> = covered, <c>false</c> = held), measured by the caller.</para>
    /// </summary>
    public static string ConvergeRawArmedStateSql(string relation)
        => $@"SELECT alter_job(j.job_id, scheduled => false, config => j.config || jsonb_build_object('darling_armed', $1::boolean))
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'
AND   (j.scheduled OR (j.config->>'darling_armed')::boolean IS DISTINCT FROM $1::boolean)";

    /// <summary>
    /// #4299: the shared read for a raw job's armed verdict. A missing <c>darling_armed</c> key reads as HELD, never armed, and a key
    /// that is present but not a boolean raises, the same fail-closed posture as <see cref="MeasureRetentionCoverageAsync"/>.
    /// </summary>
    public const string RawArmedReadExpression = "COALESCE((j.config->>'darling_armed')::boolean, false)";

    /// <summary>
    /// Reads <paramref name="relation"/>'s raw-job armed verdict through <see cref="RawArmedReadExpression"/>, for the service's
    /// Periodic trigger. Zero rows when the policy does not exist, like <see cref="RetentionPolicyScheduledSql"/>.
    /// </summary>
    public static string RawArmedStateSql(string relation)
        => $@"SELECT {RawArmedReadExpression}
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'";

    /// <summary>
    /// #4299/#4391: the trigger's record of its last decision for <paramref name="relation"/>, the key
    /// <c>darling_last_purge</c> in the job <c>config</c>. Built server-side with <c>jsonb_build_object</c> so no
    /// hand-built JSON string is involved. A <c>||</c> merge, because a plain <c>config =</c> would drop every other key.
    /// </summary>
    public static string SetRawLastPurgeOutcomeSql(string relation)
        => $@"SELECT alter_job(j.job_id, config => j.config || jsonb_build_object('darling_last_purge', jsonb_build_object('at', now(), 'outcome', $1::text, 'sql_state', $2::text, 'elapsed_ms', $3::bigint)))
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'";

    /// <summary>
    /// #4299: reads <paramref name="relation"/>'s <c>darling_last_purge</c> record back as raw JSON text. <c>NULL</c> when the key
    /// has never been written. It is not coalesced, so the caller can tell "never recorded" from any real outcome.
    /// </summary>
    public static string ReadRawLastPurgeOutcomeSql(string relation)
        => $@"SELECT j.config->>'darling_last_purge'
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'";

    /// <summary>
    /// #4299: writes <paramref name="relation"/>'s <see cref="SetRawLastPurgeOutcomeSql"/> record. Never throws outward,
    /// so a failure to WRITE the record is not confused with a failure of the purge decision.
    /// <paramref name="outcome"/> is one of <c>not_covered</c>, <c>epoch_stale</c>, <c>hole</c>, <c>run_failed</c>,
    /// <c>no_chunks</c> or <c>ran</c>, not validated here.
    /// </summary>
    public static async Task RecordRawLastPurgeOutcomeAsync(
        NpgsqlConnection connection, string relation, string outcome, string? sqlState, long? elapsedMs,
        ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            await using var write = new NpgsqlCommand(SetRawLastPurgeOutcomeSql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
            write.Parameters.AddWithValue(outcome);
            write.Parameters.AddWithValue((object?)sqlState ?? DBNull.Value);
            write.Parameters.AddWithValue((object?)elapsedMs ?? DBNull.Value);
            await write.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not record the {Outcome} purge outcome for {Relation}: {Message}", outcome, relation, ex.Message);
        }
    }

    /// <summary>
    /// #4299/#4391: <paramref name="relation"/>'s <see cref="ReadRawLastPurgeOutcomeSql"/> record, or <c>null</c> when
    /// never written or unparseable. See <see cref="ReadRawLastPurgeStateAsync"/> for the tri-state read.
    /// </summary>
    public static async Task<RawLastPurgeRecord?> ReadRawLastPurgeOutcomeAsync(
        NpgsqlConnection connection, string relation, ILogger? logger, CancellationToken cancellationToken = default)
    {
        var (_, record) = await ReadRawLastPurgeStateAsync(connection, relation, logger, cancellationToken);
        return record;
    }

    /// <summary>
    /// #4299/#4391: the state of <paramref name="relation"/>'s last-purge record. <see cref="ReadFailed"/> (the read threw or the
    /// value did not parse) is distinct from <see cref="NeverWritten"/>: an unreadable record must not be reported as "never covered".
    /// </summary>
    public enum RawLastPurgeReadState
    {
        Present,
        NeverWritten,
        ReadFailed,
    }

    /// <summary>
    /// #4299/#4391: reads <paramref name="relation"/>'s <see cref="ReadRawLastPurgeOutcomeSql"/> record and reports
    /// which <see cref="RawLastPurgeReadState"/> applies. Never throws outward, like
    /// <see cref="ReadJobCadenceReadingsAsync"/>.
    /// </summary>
    public static async Task<(RawLastPurgeReadState State, RawLastPurgeRecord? Record)> ReadRawLastPurgeStateAsync(
        NpgsqlConnection connection, string relation, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            await using var read = new NpgsqlCommand(ReadRawLastPurgeOutcomeSql(relation), connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
            var value = await read.ExecuteScalarAsync(cancellationToken);
            if (value is not string json || string.IsNullOrWhiteSpace(json))
            {
                return (RawLastPurgeReadState.NeverWritten, null);
            }

            using var document = System.Text.Json.JsonDocument.Parse(json);
            var root = document.RootElement;

            DateTime? at = root.TryGetProperty("at", out var atElement) && atElement.ValueKind == System.Text.Json.JsonValueKind.String
                && DateTime.TryParse(atElement.GetString(), CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal, out var parsedAt)
                ? parsedAt
                : null;

            string outcome = root.TryGetProperty("outcome", out var outcomeElement) && outcomeElement.ValueKind == System.Text.Json.JsonValueKind.String
                ? outcomeElement.GetString() ?? ""
                : "";

            string? sqlState = root.TryGetProperty("sql_state", out var sqlStateElement) && sqlStateElement.ValueKind == System.Text.Json.JsonValueKind.String
                ? sqlStateElement.GetString()
                : null;

            long? elapsedMs = root.TryGetProperty("elapsed_ms", out var elapsedElement) && elapsedElement.ValueKind == System.Text.Json.JsonValueKind.Number
                ? elapsedElement.GetInt64()
                : null;

            if (at is null || string.IsNullOrEmpty(outcome))
            {
                return (RawLastPurgeReadState.ReadFailed, null);
            }

            return (RawLastPurgeReadState.Present, new RawLastPurgeRecord(at.Value, outcome, sqlState, elapsedMs));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("Could not read the last-purge record for {Relation}: {Message}", relation, ex.Message);
            return (RawLastPurgeReadState.ReadFailed, null);
        }
    }

    /// <summary>
    /// #4299: the PostgreSQL start time as epoch MICROSECONDS, which compares exactly as a bigint. Read BEFORE the repair
    /// starts (<c>DarlingWorker.RunMaterializationHoleRepairAsync</c>) so the stamp is the postmaster start the repair ran
    /// under.
    /// </summary>
    public const string PostmasterStartEpochMicrosecondsSql =
        "SELECT floor(extract(epoch FROM pg_postmaster_start_time()) * 1e6)::bigint";

    /// <summary>
    /// #4299: stamps <paramref name="relation"/>'s raw retention job with the repair epoch that just finished. <c>$1</c>
    /// is the <see cref="PostmasterStartEpochMicrosecondsSql"/> value read BEFORE the repair started. Reached only from a
    /// completion that neither threw nor was cancelled (<c>DarlingWorker.RunMaterializationHoleRepairAsync</c>), so an
    /// incomplete repair never makes the trigger's epoch check pass. Guarded with <c>IS DISTINCT FROM</c> so a repeat
    /// stamp writes no row. A <c>||</c> merge keeps <c>drop_after</c> and <c>darling_armed</c>.
    /// </summary>
    public static string RawRepairEpochStampSql(string relation)
        => $@"SELECT alter_job(j.job_id, config => j.config || jsonb_build_object('darling_repair_epoch', $1::bigint))
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'
AND   (j.config->>'darling_repair_epoch')::bigint IS DISTINCT FROM $1::bigint";

    /// <summary>
    /// #4299: the trigger's epoch check: does <paramref name="relation"/>'s raw job carry a <c>darling_repair_epoch</c>
    /// stamp equal to the CURRENT <c>pg_postmaster_start_time()</c>? A missing key, a missing job row or an earlier stamp
    /// reads <c>false</c> (fail-closed, like <see cref="RawArmedReadExpression"/>).
    /// </summary>
    public static string RawRepairEpochMatchesSql(string relation)
        => $@"SELECT (j.config->>'darling_repair_epoch')::bigint = ({PostmasterStartEpochMicrosecondsSql})
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'
AND   j.config->>'darling_repair_epoch' IS NOT NULL";

    /// <summary>
    /// #4299: <c>lock_timeout</c> for the service's OWN <c>CALL run_job(id)</c> against a raw retention job. Bounded
    /// because <c>drop_chunks</c> takes <c>ACCESS EXCLUSIVE</c> on the hypertable and every chunk it touches, so a run
    /// queued behind a live reader would hold up every later reader, the hazard
    /// <see cref="PgTableTuning.DropLockTimeoutSeconds"/> guards for its <c>DROP INDEX</c>. A blocked run raises
    /// <c>55P03 lock_not_available</c> and the next hourly pass retries.
    /// </summary>
    private const string RunRetentionPurgeJobLockTimeout = "5s";

    /// <summary>
    /// <c>CommandTimeout</c> for <see cref="RunRetentionPurgeJobSql"/> once it has the lock. <c>drop_chunks</c> on a bounded number of
    /// expired chunks is metadata work, so it reuses <see cref="SetupTimeoutSeconds"/>.
    /// </summary>
    private const int RunRetentionPurgeJobTimeoutSeconds = SetupTimeoutSeconds;

    /// <summary>
    /// #4299: the SET LOCAL statement, run first inside the transaction <see cref="RunRetentionPurgeJobAsync"/> opens.
    /// The bound applies INSIDE <c>run_job</c>: a blocked run raises <c>55P03 lock_not_available</c> and aborts the
    /// transaction, so <see cref="RunRetentionPurgeJobAsync"/> issues a best-effort <c>ROLLBACK</c> on every caught
    /// failure. Its own command because Npgsql's extended protocol rejects several statements in one
    /// <see cref="NpgsqlCommand"/> (<c>42601</c>).
    /// </summary>
    private const string RunRetentionPurgeJobSetLocalSql = "SET LOCAL lock_timeout = '" + RunRetentionPurgeJobLockTimeout + "'";

    /// <summary>
    /// #4299: the CALL, its own <see cref="NpgsqlCommand"/> (see <see cref="RunRetentionPurgeJobSetLocalSql"/>). <c>$1</c> is the
    /// job's <c>job_id</c>, from the <see cref="RawArmedStateSql"/> catalog read.
    /// </summary>
    public const string RunRetentionPurgeJobSql = "CALL run_job($1::integer)";

    /// <summary>
    /// #4299: why the CALL did not run. <paramref name="SqlState"/> is the <see cref="PostgresException.SqlState"/> for a
    /// <see cref="PostgresException"/> and <c>null</c> otherwise, so a pin can tell a lock timeout (<c>55P03</c>, retried
    /// next pass) from any other failure.
    /// </summary>
    public sealed record RetentionPurgeOutcome(bool Ran, string? SqlState);

    /// <summary>
    /// Runs <see cref="RunRetentionPurgeJobSql"/> for <paramref name="jobId"/>, the service triggering ITS OWN raw purge
    /// from the hourly Periodic pass only. A failure is logged at Warning and swallowed: the next hourly pass is the
    /// retry. <see cref="RetentionPurgeOutcome.Ran"/> is true only when the CALL completed inside both bounds.
    ///
    /// <para>#4299: an explicit <see cref="NpgsqlTransaction"/>, because Npgsql's positional-parameter mode cannot send
    /// <c>BEGIN; SET LOCAL lock_timeout; CALL run_job(&lt;id&gt;); COMMIT;</c> as ONE command (see
    /// <see cref="RunRetentionPurgeJobSetLocalSql"/>).</para>
    /// </summary>
    public static async Task<RetentionPurgeOutcome> RunRetentionPurgeJobAsync(
        NpgsqlConnection connection, long jobId, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        NpgsqlTransaction? transaction = null;
        try
        {
            transaction = await connection.BeginTransactionAsync(cancellationToken);

            using (var setLocal = new NpgsqlCommand(RunRetentionPurgeJobSetLocalSql, connection, transaction) { CommandTimeout = RunRetentionPurgeJobTimeoutSeconds })
            {
                await setLocal.ExecuteNonQueryAsync(cancellationToken);
            }

            using (var call = new NpgsqlCommand(RunRetentionPurgeJobSql, connection, transaction) { CommandTimeout = RunRetentionPurgeJobTimeoutSeconds })
            {
                call.Parameters.AddWithValue(jobId);
                await call.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            return new RetentionPurgeOutcome(Ran: true, SqlState: null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var sqlState = (ex as PostgresException)?.SqlState;

            logger?.LogWarning(
                "Raw retention purge job {JobId} did not complete (lock_timeout={LockTimeout}, CommandTimeout={CommandTimeout}s, SqlState={SqlState}) — the next hourly pass retries it: {Message}",
                jobId, RunRetentionPurgeJobLockTimeout, RunRetentionPurgeJobTimeoutSeconds, sqlState ?? "(none)", ex.Message);

            try
            {
                if (transaction is not null)
                {
                    await transaction.RollbackAsync(cancellationToken);
                }
                else
                {
                    using var rollback = new NpgsqlCommand("ROLLBACK", connection) { CommandTimeout = SetupTimeoutSeconds };
                    await rollback.ExecuteNonQueryAsync(cancellationToken);
                }
            }
            catch (Exception rollbackEx) when (rollbackEx is not OperationCanceledException)
            {
                /* Best-effort: PgTableTuning.ApplyAsync's ROLLBACK-after-every-failure is the same discipline,
                   for the same reason — a connection left "in failed transaction" would take the NEXT
                   statement run on it down too, and this connection is shared across the rest of the sweep. */
                logger?.LogWarning("ROLLBACK after a failed raw retention purge job {JobId} also failed: {Message}", jobId, rollbackEx.Message);
            }

            return new RetentionPurgeOutcome(Ran: false, SqlState: sqlState);
        }
        finally
        {
            if (transaction is not null)
            {
                await transaction.DisposeAsync();
            }
        }
    }

    /// <summary>
    /// Re-holds a retention policy that is ALREADY ARMED (#1877), the mirror of <see cref="ArmRetentionPolicySql"/>.
    /// <c>add_retention_policy(if_not_exists =&gt; true)</c> returns -1 for an existing policy, so nothing else pauses
    /// one whose COVERAGE LIST GREW. Reached ONLY from a positive coverage measurement, never from an indeterminate
    /// one (see <c>RetentionCoverage</c>).
    /// </summary>
    public static string HoldRetentionPolicySql(string relation)
        => SetRetentionScheduleSql(relation, scheduled: false);

    /// <summary>
    /// The shared body of <see cref="ArmRetentionPolicySql"/> and <see cref="HoldRetentionPolicySql"/>. Idempotent, so
    /// the sweep re-asserts the verdict on every evaluation (#3812). Not conditional on the flag: the prior state is
    /// read separately (<see cref="RetentionPolicyScheduledSql"/>).
    /// </summary>
    private static string SetRetentionScheduleSql(string relation, bool scheduled)
        => $@"SELECT alter_job(j.job_id, scheduled => {(scheduled ? "true" : "false")})
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'";

    /// <summary>
    /// The <c>WHERE</c> predicate the interval-honest successor hourlies bake into their CREATE, excluding first-pass rows
    /// stored with <c>sample_interval_seconds = 0</c>. <see cref="RetentionArmSafetySql"/> applies it to the
    /// <c>source_oldest</c> subquery for <c>query_stats</c> and <c>procedure_stats</c>, so a 0-interval row older than
    /// every bucket cannot hold the purge gate open (#3653).
    /// </summary>
    public const string IntervalHonestSourceFilter = "sample_interval_seconds IS DISTINCT FROM 0";

    /// <summary>
    /// The placeholder <see cref="RetentionArmSafetySql"/> writes where a stitched slot's fallback horizon goes (#4981).
    /// The horizon is BOUND, not computed in the statement: <c>now()::timestamp</c> renders in the session's TimeZone
    /// while every <c>bucket</c> and <c>collection_time</c> is naive UTC (see
    /// <see cref="BaselineBackfillProbeSql(string, string)"/>). The caller binds <see cref="RetentionArmSafetyHorizon"/>
    /// only when the text carries the placeholder.
    /// </summary>
    public const string RetentionArmSafetyHorizonPlaceholder = "$1";

    /// <summary>
    /// The value bound to <see cref="RetentionArmSafetyHorizonPlaceholder"/>: <paramref name="utcNow"/> minus
    /// <see cref="HourlyRefreshStartSpan"/>, the reach of the successor's first refresh. Kind
    /// <see cref="DateTimeKind.Unspecified"/> so Npgsql sends <c>timestamp</c>, not <c>timestamptz</c>.
    /// </summary>
    public static DateTime RetentionArmSafetyHorizon(DateTime utcNow)
        => DateTime.SpecifyKind(utcNow - HourlyRefreshStartSpan, DateTimeKind.Unspecified);

    /// <summary>
    /// #10567: does this store's TimescaleDB catalog have the compression settings columns <see cref="OldestRowSql"/>
    /// reads with <c>batchMetadata</c>? One boolean row. When false the gate statement uses the plain <c>min</c>, so a
    /// TimescaleDB that renames them still parses it. #11141: it also checks the catalog table and the two functions the
    /// walk of a real-time continuous aggregate reads its watermark with.
    /// </summary>
    internal const string BatchMetadataCatalogSql =
        "SELECT (SELECT count(*) FROM pg_attribute"
        + " WHERE attrelid = to_regclass('_timescaledb_catalog.compression_settings')"
        + " AND attname IN ('relid', 'compress_relid', 'orderby') AND NOT attisdropped) = 3"
        + " AND (SELECT count(*) FROM pg_attribute"
        + " WHERE attrelid = to_regclass('_timescaledb_catalog.continuous_agg')"
        + " AND attname IN ('mat_hypertable_id', 'user_view_schema', 'user_view_name') AND NOT attisdropped) = 3"
        + " AND to_regprocedure('_timescaledb_functions.cagg_watermark(integer)') IS NOT NULL"
        + " AND to_regprocedure('_timescaledb_functions.to_timestamp_without_timezone(bigint)') IS NOT NULL";

    /// <summary>
    /// #10567: the oldest <paramref name="column"/> value of <c>collect.<paramref name="relation"/></c> that
    /// <paramref name="filter"/> admits (no filter when empty), always the value of
    /// <c>(SELECT min(column) FROM collect.relation WHERE filter)</c>.
    ///
    /// <para>With a filter, or without <paramref name="batchMetadata"/>, it is that plain <c>min</c>. Otherwise the
    /// relation's chunks (a continuous aggregate's sit under its materialization hypertable) are walked oldest range
    /// first and the walk stops at the first chunk that holds a row. A compressed chunk is answered from its batches'
    /// <c>_ts_meta_min_N</c> metadata plus the minimum of its uncompressed rows, so no batch is decompressed, where the
    /// plain <c>min</c> decompresses and sorts every row of a partly compressed chunk whose orderby does not lead with
    /// the column (the query store rollups). An empty chunk moves the walk on, and a range bound is never the
    /// answer.</para>
    ///
    /// <para>The plain <c>min</c> answers when the walk cannot: a compressed chunk with no metadata column stops the
    /// walk, and no chunk, only empty chunks or a non-hypertable leaves it with no row.</para>
    ///
    /// <para>#11141: a real-time continuous aggregate (<c>materialized_only = false</c>) is walked too, but only rows of
    /// its materialization hypertable below the aggregate's watermark count, since the view adds raw-computed buckets at
    /// or above it. A walk value at or above the watermark, or a NULL watermark, leaves the plain <c>min</c> through
    /// the view to answer.</para>
    /// </summary>
    internal static string OldestRowSql(string relation, string column, string filter, bool batchMetadata)
        => OldestRowWalkSql("collect", relation, $"collect.{relation}", column, filter, batchMetadata);

    /// <summary>
    /// #11494: the oldest <c>bucket</c> of a materialization hypertable, read through <see cref="OldestRowSql"/>'s walk.
    /// Every row of <paramref name="materialization"/> (<see cref="ResolveMaterializationAsync"/>) is materialized, so no
    /// watermark applies.
    /// </summary>
    internal static string MaterializationOldestRowSql((string Schema, string Name) materialization, bool batchMetadata)
        => OldestRowWalkSql(materialization.Schema, materialization.Name, MaterializationQualifiedName(materialization), "bucket", string.Empty, batchMetadata);

    /// <summary>The quoted <c>schema.name</c> of a materialization hypertable.</summary>
    internal static string MaterializationQualifiedName((string Schema, string Name) materialization)
        => $"{QuoteIdentifier(materialization.Schema)}.{QuoteIdentifier(materialization.Name)}";

    /// <summary>
    /// #11494: the newest <c>bucket</c> of a materialization hypertable. The newest chunk's range comes from the chunk
    /// catalog and the <c>ORDER BY bucket DESC LIMIT 1</c> read is bounded to it, so the planner opens that chunk alone.
    /// The plain <c>max</c> answers when that chunk holds no row, when the relation has no chunk, and without
    /// <paramref name="batchMetadata"/>.
    /// </summary>
    internal static string MaterializationNewestRowSql((string Schema, string Name) materialization, bool batchMetadata)
    {
        var qualified = MaterializationQualifiedName(materialization);
        var plain = $"(SELECT max(bucket) FROM {qualified})";
        if (!batchMetadata)
        {
            return plain;
        }

        return $"COALESCE((SELECT (SELECT n.bucket FROM {qualified} AS n WHERE n.bucket >= newest.lo AND n.bucket < newest.hi ORDER BY n.bucket DESC LIMIT 1)"
            + $" FROM (SELECT ch.range_start AT TIME ZONE 'UTC' AS lo, ch.range_end AT TIME ZONE 'UTC' AS hi"
            + $" FROM timescaledb_information.chunks AS ch"
            + $" WHERE ch.hypertable_schema = '{SqlLiteral(materialization.Schema)}' AND ch.hypertable_name = '{SqlLiteral(materialization.Name)}'"
            + $" ORDER BY ch.range_start DESC LIMIT 1) AS newest), {plain})";
    }

    private static string SqlLiteral(string value) => value.Replace("'", "''", StringComparison.Ordinal);

    /// <summary>
    /// The walk <see cref="OldestRowSql"/> describes, over the hypertable <paramref name="qualified"/> whose chunks the
    /// catalog lists under <paramref name="schema"/> and <paramref name="relation"/>. For a continuous aggregate's view
    /// those are the view's own names and the walk reads its materialization chunks. For a materialization hypertable no
    /// aggregate matches them.
    /// </summary>
    private static string OldestRowWalkSql(string schema, string relation, string qualified, string column, string filter, bool batchMetadata)
    {
        var filterWhere = filter.Length == 0 ? string.Empty : $" WHERE {filter}";
        var plain = $"(SELECT min({column}) FROM {qualified}{filterWhere})";
        if (!batchMetadata || filter.Length > 0)
        {
            /* Batch metadata cannot apply a filter on another column, and a walk probe bounded to one chunk's range
               loses the plain min's ordered batch path on a fully compressed chunk and decompresses the chunk. */
            return plain;
        }

        /* The metadata minimum and the chunk table's own minimum are read in one dynamic query: a chunk's name is
           known only from the catalog, and query_to_xml runs it inside this statement. An uncompressed chunk of a
           real-time aggregate is read the same way, from its own table (#11141): a read through the aggregate's view
           would add the view's raw-computed rows above the watermark, which is the cost this walk exists to avoid. */
        string Probe(string step) =>
            $"CASE WHEN {step}.batch_min IS NOT NULL"
            + $" THEN (xpath('/table/row/m/text()', query_to_xml(format('SELECT LEAST((SELECT min(%I) FROM %s), (SELECT min(%I) FROM ONLY %s)) AS m',"
            + $" {step}.batch_min, {step}.batches, '{column}', {step}.chunk), false, false, '')))[1]::text::timestamp"
            + $" WHEN NOT {step}.compressed"
            + $" THEN CASE WHEN {step}.realtime"
            + $" THEN (xpath('/table/row/m/text()', query_to_xml(format('SELECT min(%I) AS m FROM %s', '{column}', {step}.chunk_rel), false, false, '')))[1]::text::timestamp"
            + $" ELSE (SELECT min({column}) FROM {qualified} WHERE {column} >= {step}.lo AND {column} < {step}.hi) END END";
        string Blind(string step) => $"{step}.compressed AND {step}.batch_min IS NULL";

        /* The bound a walked value must be under to be a row the relation shows (#11141): infinity for a hypertable and a
           materialized-only aggregate (their view is every materialized row), the aggregate's watermark for a real-time one,
           and infinity when the relation is no aggregate at all. The watermark is read only for a real-time aggregate, as
           the engine reads it for the view's own rewrite. */
        var schemaLiteral = SqlLiteral(schema);
        var relationLiteral = SqlLiteral(relation);
        var visibleBelow = $"(CASE WHEN EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates AS rt"
            + $" WHERE rt.view_schema = '{schemaLiteral}' AND rt.view_name = '{relationLiteral}' AND rt.materialized_only = false)"
            + $" THEN (SELECT _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(cc.mat_hypertable_id))"
            + $" FROM _timescaledb_catalog.continuous_agg AS cc WHERE cc.user_view_schema = '{schemaLiteral}' AND cc.user_view_name = '{relationLiteral}')"
            + $" ELSE 'infinity'::timestamp END)";

        /* Recursive, so the walk stops by construction: each step reads the next chunk only while the step before
           found no row and could read its chunk. A join to the chunk list under ORDER BY ... LIMIT 1 is not lazy,
           because the planner sorts above the join and probes every chunk first. */
        return $"COALESCE((WITH RECURSIVE chunk_ranges AS ("
            + $"SELECT ch.range_start AT TIME ZONE 'UTC' AS lo, ch.range_end AT TIME ZONE 'UTC' AS hi, ch.is_compressed AS compressed,"
            + $" format('%I.%I', ch.chunk_schema, ch.chunk_name) AS chunk_rel, COALESCE(ca.materialized_only = false, false) AS realtime,"
            + $" m.chunk, m.batches, m.batch_min"
            + $" FROM timescaledb_information.chunks AS ch"
            + $" LEFT JOIN timescaledb_information.continuous_aggregates AS ca ON ca.view_schema = '{schemaLiteral}' AND ca.view_name = '{relationLiteral}'"
            + $" LEFT JOIN LATERAL (SELECT cs.relid AS chunk, cs.compress_relid AS batches, a.attname AS batch_min"
            + $" FROM _timescaledb_catalog.compression_settings AS cs"
            + $" JOIN pg_attribute AS a ON a.attrelid = cs.compress_relid AND a.attname = '_ts_meta_min_' || array_position(cs.orderby, '{column}')"
            + $" AND a.atttypid = 'timestamp'::regtype AND NOT a.attisdropped"
            + $" WHERE cs.relid = to_regclass(format('%I.%I', ch.chunk_schema, ch.chunk_name)) AND cs.compress_relid IS NOT NULL) AS m ON true"
            + $" WHERE ch.hypertable_schema = COALESCE(ca.materialization_hypertable_schema, '{schemaLiteral}')"
            + $" AND ch.hypertable_name = COALESCE(ca.materialization_hypertable_name, '{relationLiteral}')"
            + $"),"
            + $" walk (lo, mn, blind) AS ("
            + $"SELECT first_chunk.lo, {Probe("first_chunk")}, {Blind("first_chunk")}"
            + $" FROM (SELECT cr.* FROM chunk_ranges AS cr ORDER BY cr.lo LIMIT 1) AS first_chunk"
            + $" UNION ALL"
            + $" SELECT next_chunk.lo, {Probe("next_chunk")}, {Blind("next_chunk")}"
            + $" FROM walk CROSS JOIN LATERAL (SELECT cr.* FROM chunk_ranges AS cr WHERE cr.lo > walk.lo ORDER BY cr.lo LIMIT 1) AS next_chunk"
            + $" WHERE walk.mn IS NULL AND NOT walk.blind)"
            + $" SELECT walk.mn FROM walk WHERE walk.mn IS NOT NULL AND walk.mn < {visibleBelow} LIMIT 1),"
            + $" {plain})";
    }

    /// <summary>
    /// Is it safe to arm <paramref name="relation"/>'s retention policy, i.e. does EVERY tier below it already cover
    /// everything this relation holds? Emits the source's oldest row followed by one <c>min(bucket)</c> column per
    /// coverage relation, in <paramref name="coverageRelations"/> order. A store that is not yet covered stays paused and
    /// arms on the first evaluation after a backfill (#3812).
    ///
    /// <para>The verdict is an AND over all coverage relations (#1849), evaluated in
    /// <see cref="MeasureRetentionCoverageAsync"/>, not folded into SQL: <c>GREATEST</c> skips NULLs, so an empty new
    /// rollup would vanish from the comparison.</para>
    ///
    /// <para>Stitched coverage (#3653, #4186): a coverage relation that is an interval-honest successor
    /// (<see cref="SupersededHourlyRollups"/>) stitches the legacy's floor with the successor's, so an upgrading store
    /// whose successor is still empty does not read Short forever. The stitch is NOT gap-free: a store stopped longer
    /// than <see cref="HourlyRefreshStartOffset"/> before the successor's first refresh leaves raw rows between the
    /// legacy's last bucket and the successor's floor that neither materializes (see <c>MaterializationHoles.cs</c>). So
    /// the SQL probes bucket by bucket over the legacy's interior and the seam together (#4301), sharing
    /// <see cref="LegacySuccessorHoleExistsSql"/> text-identically with the repair walk. The probe runs from raw's own
    /// filtered floor to the successor's first bucket above the legacy's last, minus one bucket width. It is not bounded
    /// on the successor's <c>min(bucket)</c>, because an interior repair moves that floor down and would hide the seam.
    /// Any hole makes the slot NULL, which <c>MeasureRetentionCoverageAsync</c> reads as <c>Short</c>. With no hole, or a
    /// legacy that never materialized (<c>l.mx IS NULL</c>), the slot is <c>LEAST(legacy.min, successor.min)</c>.</para>
    ///
    /// <para><see cref="RepairMaterializationHolesAsync"/> repairs seam and interior holes with a SEAM scan window down to
    /// the legacy's last bucket (#4186), PROVIDED the raw purge was held when the store stopped: PostgreSQL runs its
    /// overdue retention jobs at start, before the service's start sweep (#4299). The hourly Periodic pass runs a
    /// seam-only repair before it re-judges coverage (#4300). Gaps below the raw floor cannot be detected or repaired,
    /// and the frozen views never re-enter the walk (<see cref="MaterializationHoleTargets"/>).
    /// <c>--backfill-rollups</c> (<see cref="RollupBackfill"/>) fills a successor down to raw's oldest row, which the
    /// gate cannot.</para>
    ///
    /// <para>Each coverage slot has its own filtered floor, <c>source_oldest_i</c>, from that slot's own CREATE through
    /// <see cref="MaterializationHoleSourceFilterFor"/> (#4300, #4423). A slot with no <c>WHERE</c> of its own, or not
    /// found, uses <see cref="IntervalHonestSourceFilter"/>. <c>query_stats</c> has two consumers with different row
    /// filters, and one shared filter could pin a slot's floor to a row its rollup never materializes. The FIRST,
    /// unfiltered <c>source_oldest</c> column is the empty-store check and sees every row.</para>
    ///
    /// <para>The raw purge never runs by itself (#4299). The three raw jobs (<see cref="RawRelations"/>) stay
    /// unscheduled (<see cref="ConvergeRawArmedStateSql"/>) and the verdict goes to <c>config-&gt;&gt;'darling_armed'</c>.
    /// The service triggers the purge (<see cref="RunRetentionPurgeJobAsync"/>) from the hourly Periodic pass only, gated
    /// on a fresh Covered verdict AND a repair finished under the CURRENT <c>pg_postmaster_start_time()</c>, never on
    /// Startup, so PostgreSQL's start-time run of an overdue job cannot race the repair. A DBA's own
    /// <c>alter_job</c>/<c>run_job</c> against a raw job executes immediately.</para>
    ///
    /// <para>One parameter (#4981): a stitched slot's fallback horizon is
    /// <see cref="RetentionArmSafetyHorizonPlaceholder"/>, bound as <see cref="RetentionArmSafetyHorizon"/>, so the
    /// verdict does not move with the session's time zone.</para>
    ///
    /// <para><paramref name="batchMetadata"/> (#10567, from <see cref="BatchMetadataCatalogSql"/>) reads each unfiltered
    /// oldest row through <see cref="OldestRowSql"/>'s walk. An oldest-row expression the statement names more than once
    /// (#11141) is read once, from a materialized CTE.</para>
    /// </summary>
    public static string RetentionArmSafetySql(
        string relation, string sourceTimeColumn, IReadOnlyList<string> coverageRelations, IReadOnlySet<string>? absentRelations = null,
        bool batchMetadata = false)
    {
        if (coverageRelations is null)
        {
            throw new ArgumentNullException(nameof(coverageRelations));
        }

        if (!batchMetadata)
        {
            /* The plain min statement, text unchanged: it is what a catalog without the walk's columns builds. */
            return BuildRetentionArmSafetySql(relation, sourceTimeColumn, coverageRelations, absentRelations, batchMetadata, expression => expression);
        }

        /* #11141: an oldest-row expression the statement names more than once is read once. A leaf slot (a baseline
           aggregate gated on itself) names its relation in source_oldest, source_oldest_0 and coverage_oldest_0, and
           PostgreSQL runs each copy of an identical subquery. A first pass counts the identical expressions, and the
           second reads each repeated one from a MATERIALIZED CTE, so it is evaluated once whatever the planner would
           have inlined. Every reference is the one value the expression gave, so no answer changes. */
        var uses = new List<(string Expression, int Count)>();
        BuildRetentionArmSafetySql(relation, sourceTimeColumn, coverageRelations, absentRelations, batchMetadata, expression =>
        {
            var at = uses.FindIndex(u => string.Equals(u.Expression, expression, StringComparison.Ordinal));
            if (at < 0)
            {
                uses.Add((expression, 1));
            }
            else
            {
                uses[at] = (expression, uses[at].Count + 1);
            }

            return expression;
        });

        var shared = uses.Where(u => u.Count > 1).Select(u => u.Expression).ToList();
        var body = BuildRetentionArmSafetySql(relation, sourceTimeColumn, coverageRelations, absentRelations, batchMetadata, expression =>
        {
            var at = shared.FindIndex(s => string.Equals(s, expression, StringComparison.Ordinal));
            return at < 0 ? expression : $"(SELECT mn FROM oldest_{at})";
        });

        if (shared.Count == 0)
        {
            return body;
        }

        return "WITH " + string.Join("," + Environment.NewLine + "     ", shared.Select((expression, at) => $"oldest_{at} AS MATERIALIZED (SELECT {expression} AS mn)"))
            + Environment.NewLine + body;
    }

    private static string BuildRetentionArmSafetySql(
        string relation, string sourceTimeColumn, IReadOnlyList<string> coverageRelations, IReadOnlySet<string>? absentRelations,
        bool batchMetadata, Func<string, string> shareOldest)
    {

        /* The FIRST column stays one shared, unfiltered source_oldest — the empty-store check
           (MeasureRetentionCoverageAsync reads column 0 only for that) must see every row regardless of
           any slot's own filter. */
        var sourceOldest = $"{shareOldest(OldestRowSql(relation, sourceTimeColumn, string.Empty, batchMetadata))} AS source_oldest";

        /* Per-slot source filter (#4300, #4423) applies ONLY to query_stats and procedure_stats — the two
           relations whose successors bake IntervalHonestSourceFilter (or an equivalent WHERE) into their
           CREATE. Every other coverage-gated relation (query_store_stats, and every layered CAGG whose own
           retention is gated on ITS consumer — the query-store corrected interval layer, an hourly tier
           gated on its daily) keeps NO filter, exactly as before #4300: those relations' consumers read
           columns (e.g. bucket) that do not exist on the raw source this filter would be applied to, so
           reusing MaterializationHoleSourceFilterFor's clause there is not merely unnecessary, it is wrong —
           the coverage SQL would error, which the caller reads as Unknown and logs as a Warning, or filter
           by a column collect.{relation} does not carry. Within query_stats/procedure_stats the slot's OWN
           CreateSql is still looked up first (MaterializationHoleSourceFilterFor, the same extraction the
           hole probe trusts), falling back to IntervalHonestSourceFilter only when that lookup finds nothing
           or the CreateSql carries no WHERE of its own. This is what lets query_stats's TWO #4423 consumers
           (the query-grain successor and query_stats_db_interval_hourly) each pin their own floor: a shared
           filter could only honor one of them, so a CPU-unknown row one filter admits and the other rejects
           could hold a slot Short against a row its own rollup will never materialize. Both #4423 consumers
           are themselves sourced FROM collect.{relation} (query_stats), so this filter's columns are always
           columns relation actually carries. */
        string SlotSourceFilterFor(string coverageRelation) => CoverageSlotSourceFilter(relation, coverageRelation);

        /* Coverage SQL: for a coverage relation that is an interval-honest successor, stitch it with
           its frozen legacy so an empty successor on an upgrading store falls back to the legacy's
           floor — BUT ONLY WHEN THE SEAM (AND THE LEGACY'S OWN INTERIOR) IS GAP-FREE (#4186, #4301).
           The legacy stopped refreshing at the freeze; if the store was down past HourlyRefreshStartOffset
           before the successor's first refresh, the raw rows collected between the legacy's last bucket
           and the successor's floor were never materialized by either side (see MaterializationHoles.cs's
           class doc for the shape). A stitch that ignores that seam reports Covered over history nobody
           holds. This is now a BUCKET-LEVEL probe over the legacy's interior AND the seam, sharing its
           hole definition TEXT-IDENTICAL with the repair walk via LegacySuccessorHoleExistsSql (#4301) —
           the gate and the walk must never disagree about what a hole is, or a bucket the gate calls Short
           that the walk never repairs holds the raw purge forever with no self-release. The scanned range
           runs from raw's own filtered floor (below it raw admits no row, so no hole can exist there — a
           gap left by an EARLIER version's purge below that floor is invisible here BY CONSTRUCTION, not
           merely undetected) up to the successor's first bucket strictly ABOVE the legacy's last bucket
           (or, when the successor holds nothing that high, the bound horizon, the service clock minus
           HourlyRefreshStartOffset — the successor's own first refresh reaches every bucket newer than that, so
           a bare empty successor is not a hole; see RetentionArmSafetyHorizonPlaceholder for why it is bound and
           not computed here) minus one bucket width. That
           upper bound is deliberately NOT s.mn: an interior repair materializes successor buckets AT OR
           BELOW l.mx, which moves s.mn itself down, and a probe bounded on s.mn would then miss the seam
           entirely once even one such repair has run. Bounding instead on the successor's first bucket
           ABOVE l.mx holds the seam '(l.mx, that bucket)' fully probed no matter how many interior repairs
           ran; buckets from that point up are the successor's own span, which the walk's ordinary window
           repairs, so they are left out of this gate exactly as before. WHEN THE PROBE FINDS ANY HOLE the
           slot is NULL — MeasureRetentionCoverageAsync reads a NULL coverage column as Short — rather than
           falling back to s.mn: s.mn could read back as Covered by the same interior-repair shape the
           bound above exists to catch. LEGACY.mx is NULL for a legacy that never materialized anything; the
           WHEN branch below only applies when l.mx IS NOT NULL, and in that case the stitch behaves exactly
           as it did before this probe existed (today's plain LEAST). LegacyOf() returns null for any
           relation that is not a successor in SupersededHourlyRollups or an io hourly in IoSupersededHourlyRollups
           (dailies, query_store_stats, baseline aggregates), keeping those as simple min(bucket). An io hourly's
           legacy is its frozen interval hourly (#10226), so the seam probed there is the one between them. PostgreSQL's LEAST ignores NULL arguments (returns NULL only
           when EVERY argument is NULL), so LEAST(l.mn, s.mn) already is what
           COALESCE(LEAST(l.mn, s.mn), l.mn, s.mn) computed. */
        /* #10226: an io daily slot (the io hourly's coverage) stitches the same way, one day wide: its legacy is the frozen interval daily it
           stands for (IoSupersededDailyRollups), so the io hourly's retention arms once the two together cover its oldest row, with every day
           between them probed against the io hourly's own rows. A store with no frozen interval daily (absentRelations) reads the io daily alone. */
        var columns = coverageRelations.Select((c, i) =>
        {
            var legacy = LegacyOf(c);
            var dailyLegacy = legacy is null ? IoSupersededDailyRollups.FirstOrDefault(p => string.Equals(p.IoDaily, c, StringComparison.Ordinal)).IntervalDaily : null;
            if (dailyLegacy is not null && absentRelations?.Contains(dailyLegacy) == true)
            {
                dailyLegacy = null;
            }

            var width = dailyLegacy is not null ? "INTERVAL '1 day'" : "INTERVAL '1 hour'";
            legacy ??= dailyLegacy;
            var successorFilter = legacy is not null
                ? MaterializationHoleSourceFilterFor((dailyLegacy is not null ? DailyAggregates : HourlyAggregates).Single(a => a.View == c).CreateSql)
                : string.Empty;
            var successorFloorWhere = successorFilter.Length == 0 ? string.Empty : $" WHERE {successorFilter}";
            var successorFloor = batchMetadata && successorFilter.Length == 0
                ? shareOldest(OldestRowSql(relation, sourceTimeColumn, string.Empty, batchMetadata: true))
                : $"(SELECT min(src.{sourceTimeColumn}) FROM collect.{relation} AS src{successorFloorWhere})";
            var legacySpan = legacy is null
                ? string.Empty
                : batchMetadata
                    ? $"(SELECT {shareOldest(OldestRowSql(legacy, "bucket", string.Empty, batchMetadata: true))} AS mn, (SELECT max(bucket) FROM collect.{legacy}) AS mx)"
                    : $"(SELECT min(bucket) AS mn, max(bucket) AS mx FROM collect.{legacy})";
            var successorOldest = batchMetadata
                ? $"(SELECT {shareOldest(OldestRowSql(c, "bucket", string.Empty, batchMetadata: true))} AS mn)"
                : $"(SELECT min(bucket) AS mn FROM collect.{c})";
            var subquery = legacy is not null
                ? $"(SELECT CASE{Environment.NewLine}"
                + $"                WHEN l.mx IS NULL THEN LEAST(l.mn, s.mn){Environment.NewLine}"
                + $"                WHEN {LegacySuccessorHoleExistsSql(
                        relation, sourceTimeColumn, successorFilter, legacy, c,
                        fromExpr: $"time_bucket({width}, {successorFloor})",
                        toExpr: $"COALESCE((SELECT min(sa.bucket) FROM collect.{c} AS sa WHERE sa.bucket > l.mx), time_bucket({width}, {RetentionArmSafetyHorizonPlaceholder})) - {width}",
                        bucketWidthLiteral: width)}{Environment.NewLine}"
                + $"                THEN NULL{Environment.NewLine}"
                + $"                ELSE LEAST(l.mn, s.mn){Environment.NewLine}"
                + $"           END{Environment.NewLine}"
                + $"     FROM {legacySpan} l{Environment.NewLine}"
                + $"     CROSS JOIN {successorOldest} s)"
                : shareOldest(OldestRowSql(c, "bucket", string.Empty, batchMetadata));
            var slotSourceOldest = $"    {shareOldest(OldestRowSql(relation, sourceTimeColumn, SlotSourceFilterFor(c), batchMetadata))} AS source_oldest_{i}";
            return $"{slotSourceOldest},{Environment.NewLine}    {subquery} AS coverage_oldest_{i}";
        });

        return $"SELECT{Environment.NewLine}    {sourceOldest},{Environment.NewLine}"
            + string.Join("," + Environment.NewLine, columns);
    }

    /// <summary>
    /// The source filter one coverage slot judges its raw relation by (#4300, #4423): the consumer's own CREATE filter for
    /// <c>query_stats</c> and <c>procedure_stats</c>, none for any other raw relation. Shared by the gate
    /// (<see cref="RetentionArmSafetySql"/>) and <see cref="FillSmallFloorGapsAsync"/> so they agree on which raw rows a
    /// consumer owes a bucket for.
    /// </summary>
    private static string CoverageSlotSourceFilter(string relation, string coverageRelation)
    {
        if (relation is not ("query_stats" or "procedure_stats"))
        {
            return string.Empty;
        }

        var createSql = HourlyAggregates.Concat(DailyAggregates).Concat(FrozenRollupAggregates).Concat(BaselineAggregates)
            .FirstOrDefault(a => string.Equals(a.View, coverageRelation, StringComparison.Ordinal)).CreateSql;

        var filter = createSql is null ? string.Empty : MaterializationHoleSourceFilterFor(createSql);
        return filter.Length == 0 ? IntervalHonestSourceFilter : filter;
    }

    /// <summary>
    /// The raw relations (<see cref="RawRelations"/>) that are hypertables here, the ones only the gated raw purge drops,
    /// at <see cref="RawRetentionSpan"/>. Empty when the timescaledb extension is not created. One catalog read, shared by
    /// the retention sweep's probe and the clutter rollups' unstamp.
    /// </summary>
    public static async Task<IReadOnlySet<string>> ReadRawHypertablesAsync(NpgsqlConnection connection, int timeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var hypertables = new HashSet<string>(StringComparer.Ordinal);
        if (!await DetectAsync(connection, cancellationToken))
        {
            return hypertables;
        }

        await using var command = new NpgsqlCommand(
            "SELECT hypertable_name FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect' AND hypertable_name = ANY($1)",
            connection) { CommandTimeout = timeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = RawRelations.ToArray() });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            hypertables.Add(reader.GetString(0));
        }

        return hypertables;
    }

    /// <summary>
    /// Is <paramref name="relation"/> one of the coverage-gated raw tiers? Lets a caller skip a connection for tables the gate does
    /// not apply to, from the same <see cref="RawTierCoverage"/> map the gate reads.
    /// </summary>
    public static bool IsCoverageGatedRelation(string relation)
    {
        foreach (var (tierRelation, _, _) in RawTierCoverage)
        {
            if (string.Equals(tierRelation, relation, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// May <paramref name="relation"/>'s expired chunks be dropped right now without destroying history no aggregate holds
    /// (#1784)? True for any table that is not coverage-gated. It is the SAME predicate the #1680 arming gate uses and
    /// inherits its fail-closed behavior: an indeterminate coverage state answers "not safe".
    ///
    /// <para>The judgement is binary, not a clamped cutoff: <c>drop_chunks</c> removes only the OLDEST chunks, and when
    /// coverage lags those are the uncovered ones, so no cutoff drops the covered tail and spares the uncovered
    /// head.</para>
    /// </summary>
    public static async Task<bool> IsRawTierDropSafeAsync(
        NpgsqlConnection connection, string relation, CancellationToken cancellationToken = default)
    {
        foreach (var (tierRelation, timeColumn, coverage) in RawTierCoverage)
        {
            if (string.Equals(tierRelation, relation, StringComparison.Ordinal))
            {
                var (verdict, _) = await MeasureRetentionCoverageAsync(connection, tierRelation, timeColumn, coverage, cancellationToken);

                /* Only a POSITIVE all-clear permits a drop. Short and Unknown both answer "no", exactly as they
                   did when this probe was a bool — the tristate exists for the ARMING side, which alone needs
                   to tell a measured regression apart from a failed measurement (#1877). Collapsing it here
                   keeps the #1793 property intact: both purge paths still judge the same drop identically. */
                return verdict == RetentionCoverage.Covered;
            }
        }

        return true;
    }

    /// <summary>
    /// #7961: the full coverage measure for one raw relation on the clock the caller passes, so the raw purge trigger can
    /// start each rollup's hole scan at the horizon floor the measure judged it within
    /// (<see cref="RawPurgeHoleScanFrom"/>). A relation that is not coverage-gated is Covered, as in
    /// <see cref="IsRawTierDropSafeAsync"/>.
    /// </summary>
    internal static async Task<RetentionCoverageMeasure> MeasureRawTierCoverageAsync(
        NpgsqlConnection connection, string relation, DateTime utcNow, CancellationToken cancellationToken)
    {
        foreach (var (tierRelation, timeColumn, coverage) in RawTierCoverage)
        {
            if (string.Equals(tierRelation, relation, StringComparison.Ordinal))
            {
                return await MeasureRetentionCoverageAsync(connection, tierRelation, timeColumn, coverage, utcNow, cancellationToken);
            }
        }

        return new RetentionCoverageMeasure(RetentionCoverage.Covered, Array.Empty<string>(), Array.Empty<HorizonCoveredConsumer>());
    }

    /// <summary>
    /// #7961: where the raw purge's hole scan of <paramref name="view"/> starts. A rollup judged only within its own armed
    /// retention (<paramref name="horizonCovered"/>, #7114) drops its older buckets on its own, so a missing bucket below
    /// that horizon is not a hole the raw purge must wait for. Its scan starts at the bucket that holds now - R + one
    /// bucket width, where the measure's gap check starts. Every other rollup is scanned from
    /// <paramref name="dropFrom"/>.
    /// </summary>
    internal static DateTime RawPurgeHoleScanFrom(
        DateTime dropFrom, string view, TimeSpan bucketWidth, IReadOnlyList<HorizonCoveredConsumer> horizonCovered, DateTime utcNow)
    {
        foreach (var consumer in horizonCovered)
        {
            if (string.Equals(consumer.Consumer, view, StringComparison.Ordinal))
            {
                var floor = AlignDown(utcNow - TimeSpan.FromSeconds(consumer.DropAfterSeconds) + bucketWidth, bucketWidth);
                return floor > dropFrom ? DateTime.SpecifyKind(floor, dropFrom.Kind) : dropFrom;
            }
        }

        return dropFrom;
    }

    /// <summary>
    /// What a coverage probe was able to CONCLUDE (#1877). An already-armed policy may be stopped on evidence that
    /// coverage fell short, and must NEVER be stopped because the evidence could not be gathered, or one bad probe would
    /// stop purging across every tier.
    /// </summary>
    internal enum RetentionCoverage
    {
        /// <summary>Every named consumer positively reaches at least as far back as the source, or as far back
        /// as its own armed retention keeps (#7114) — or the source is empty, so there is no history to lose.
        /// The only verdict that permits arming or dropping.</summary>
        Covered,

        /// <summary>MEASURED short: the probe ran, the source holds rows, and a named consumer either holds none
        /// or starts later than the source's oldest row. A fact about the store, not a failure to read it — and
        /// the only verdict that may stop a policy this store already armed.</summary>
        Short,

        /// <summary>Nothing could be concluded: the probe threw, timed out, or came back empty. Refuses arming
        /// exactly as before, and refuses to re-hold, because a probe error is not a coverage regression.</summary>
        Unknown,
    }

    /// <summary>
    /// How far <paramref name="relation"/>'s consumers reach relative to what it holds (#1680): <c>Covered</c> when the source is empty
    /// or EVERY relation in <paramref name="coverageRelations"/> reaches at least as far back as the source, <c>Short</c> when one is
    /// measurably behind, <c>Unknown</c> when the probe could not answer. Also returns EVERY short consumer (#6081), so the warning
    /// names each tier to backfill and <see cref="FillSmallFloorGapsAsync"/> can judge each. The verdict is an AND across consumers (#1849).
    ///
    /// <para>A consumer is judged only within its own horizon (#7114). When its <c>policy_retention</c> job is scheduled with
    /// <c>drop_after</c> R, it covers the slot when its oldest bucket is no later than max(the slot's oldest source row, now - R + one
    /// bucket width of that consumer). TimescaleDB drops a chunk only when all of it is older than the run time minus R, so the
    /// consumer's oldest bucket is at most one bucket later than now - R, and older rows are ones it drops anyway. Without this a held
    /// source that outlived its consumer's retention stayed Short forever.</para>
    ///
    /// <para>A source gap at the horizon (#7961): when the source has no rows across the consumer's horizon (a store outage), the
    /// consumer's run trims it to the first bucket after the gap. It still covers the slot when the source holds no row from the bucket
    /// that holds now - R + one bucket width up to the consumer's oldest bucket. One source row in that span is Short.</para>
    ///
    /// <para>The horizon rule needs the consumer's OWN gate to be Covered on this same measure (its entry in
    /// <see cref="RetentionPolicies"/>, same "now"), since a consumer about to be held may still be needed for a backfill. The sweep
    /// judges a source before its consumer, so the scheduled flag alone could be stale.</para>
    ///
    /// <para>A consumer with no retention policy, an unscheduled one, one that holds nothing, or one not in <see cref="RollupViews"/>
    /// keeps the strict rule: its oldest bucket must reach the source's oldest row. "now" is the service's UTC clock, bound as a
    /// parameter, never <c>now()</c> in the SQL (#4981).</para>
    /// </summary>
    private static async Task<(RetentionCoverage Verdict, IReadOnlyList<string> ShortConsumers)> MeasureRetentionCoverageAsync(
        NpgsqlConnection connection, string relation, string sourceTimeColumn, IReadOnlyList<string> coverageRelations, CancellationToken cancellationToken)
    {
        var measure = await MeasureRetentionCoverageAsync(connection, relation, sourceTimeColumn, coverageRelations, DateTime.UtcNow, cancellationToken);
        return (measure.Verdict, measure.ShortConsumers);
    }

    /// <summary>
    /// #7114: one consumer that covered its slot only because of its own armed retention (the horizon rule on
    /// <see cref="MeasureRetentionCoverageAsync(NpgsqlConnection, string, string, IReadOnlyList{string}, CancellationToken)"/>), with
    /// that retention as the job's <c>drop_after</c> text and as seconds, for the ARMED line.
    /// </summary>
    internal readonly record struct HorizonCoveredConsumer(string Consumer, string DropAfter, double DropAfterSeconds);

    /// <summary>#7114: what one coverage measure found: the verdict, every short consumer, and every consumer
    /// that covered only within its own retention.</summary>
    internal readonly record struct RetentionCoverageMeasure(
        RetentionCoverage Verdict, IReadOnlyList<string> ShortConsumers, IReadOnlyList<HorizonCoveredConsumer> HorizonCovered)
    {
        /// <summary>#9695: the oldest row the relation holds (column 0 of the coverage statement, the same value the
        /// empty-store check reads), or null when the measure did not reach it: an empty relation, or a probe that
        /// could not answer.</summary>
        public DateTime? SourceOldest { get; init; }
    }

    /// <summary>
    /// #9695: is the relation's oldest row newer than its retention cutoff, so no chunk can have expired? True only when the oldest
    /// row is known and <paramref name="dropAfter"/> is a whole number of days. Anything unreadable is false, which leaves the hold
    /// lines at Warning.
    /// </summary>
    internal static bool NothingToDropYet(DateTime? sourceOldest, string dropAfter, DateTime utcNow)
    {
        if (sourceOldest is not { } oldest || !TryReadWholeDays(dropAfter, out var span))
        {
            return false;
        }

        return oldest >= utcNow - span;
    }

    /// <summary>
    /// #9695: did the relation's oldest row pass its retention cutoff within <see cref="HorizonCrossingWindow"/>? A held policy logs at
    /// Debug on the hourly pass and a young store's hold logs below Warning, so without this a store that ages past the horizon while
    /// the service runs never writes the Warning that names the remedy until a restart. False when the oldest row is unknown or
    /// <paramref name="dropAfter"/> is not a whole number of days.
    /// </summary>
    internal static bool CrossedHorizonRecently(DateTime? sourceOldest, string dropAfter, DateTime utcNow)
    {
        if (sourceOldest is not { } oldest || !TryReadWholeDays(dropAfter, out var span))
        {
            return false;
        }

        var cutoff = utcNow - span;
        return oldest < cutoff && oldest >= cutoff - HorizonCrossingWindow;
    }

    private static bool TryReadWholeDays(string interval, out TimeSpan span)
    {
        span = default;
        var parts = interval.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length != 2
            || !string.Equals(parts[1], "days", StringComparison.Ordinal)
            || !int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var days))
        {
            return false;
        }

        span = TimeSpan.FromDays(days);
        return true;
    }

    /// <summary>
    /// #7114: the retention of each named consumer whose own <c>policy_retention</c> job is scheduled, with <c>drop_after</c> as text
    /// and as seconds. <c>$1</c> is the consumer names as <c>text[]</c>. A consumer with no retention job, or an unscheduled one,
    /// returns no row and stays on the strict rule. The same job lookup as <see cref="RetentionPolicyScheduledSql"/>.
    /// </summary>
    internal const string ConsumerRetentionHorizonSql = @"SELECT j.hypertable_name::text, j.config->>'drop_after', extract(epoch FROM (j.config->>'drop_after')::interval)::float8
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name::text = ANY($1::text[])
AND   j.scheduled";

    /// <summary>
    /// #7114: the measure with the service clock passed in, so a test can place "now" against the rows it seeds.
    /// <paramref name="utcNow"/> feeds both the #4981 stitch horizon and each armed consumer's own horizon.
    /// </summary>
    internal static async Task<RetentionCoverageMeasure> MeasureRetentionCoverageAsync(
        NpgsqlConnection connection, string relation, string sourceTimeColumn, IReadOnlyList<string> coverageRelations, DateTime utcNow, CancellationToken cancellationToken)
    {
        try
        {
            /* #10227: a store at the legacy Query Store hourly's freeze point stops waiting on it. Its refresh is detached, so its
               floor stops advancing while its own retention keeps trimming the oldest chunks, and a slot left in the list would
               read Short for good once the frozen view empties. Measured here, on the same clock as the verdict below, so the
               arming sweep, the drop check and the purge trigger all drop it at the same point. */
            if (string.Equals(relation, "query_store_stats", StringComparison.Ordinal)
                && coverageRelations.Any(IsLegacyQueryStoreHourly))
            {
                coverageRelations = CoverageFor(await ReadLegacyQueryStoreHourlyFreezeAsync(connection, utcNow, cancellationToken), coverageRelations);
            }

            /* #7114: the earliest bucket each armed consumer still keeps: now - R + one bucket width. Read first,
               off the live job catalog, only for consumers this code knows a bucket width for and that are not
               the relation itself (a leaf names itself, and its slot compares a relation with itself). */
            var horizonFloors = new Dictionary<string, (DateTime Floor, HorizonCoveredConsumer Consumer)>(StringComparer.Ordinal);
            var widths = new Dictionary<string, TimeSpan>(StringComparer.Ordinal);
            foreach (var consumer in coverageRelations)
            {
                if (!string.Equals(consumer, relation, StringComparison.Ordinal)
                    && RollupViews.FirstOrDefault(r => string.Equals(r.View, consumer, StringComparison.Ordinal)) is { View: not null } view)
                {
                    widths[consumer] = view.BucketWidth;
                }
            }

            if (widths.Count > 0)
            {
                using var horizonRead = new NpgsqlCommand(ConsumerRetentionHorizonSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                horizonRead.Parameters.AddWithValue(widths.Keys.ToArray());
                using var horizonReader = await horizonRead.ExecuteReaderAsync(cancellationToken);
                while (await horizonReader.ReadAsync(cancellationToken))
                {
                    var consumer = horizonReader.GetString(0);
                    if (await horizonReader.IsDBNullAsync(2, cancellationToken) || !widths.TryGetValue(consumer, out var width))
                    {
                        continue;
                    }

                    var seconds = horizonReader.GetDouble(2);
                    var floor = DateTime.SpecifyKind(utcNow - TimeSpan.FromSeconds(seconds) + width, DateTimeKind.Unspecified);

                    /* Two retention jobs on one consumer: keep the longer one, whose floor is earlier, so the check
                       is the stricter of the two. */
                    if (!horizonFloors.TryGetValue(consumer, out var existing) || floor < existing.Floor)
                    {
                        horizonFloors[consumer] = (floor, new HorizonCoveredConsumer(consumer, horizonReader.GetString(1), seconds));
                    }
                }
            }

            /* An io daily slot reads its frozen interval daily below the io daily's floor only when the store holds that interval daily. */
            var intervalDailies = IoSupersededDailyRollups
                .Where(p => coverageRelations.Contains(p.IoDaily, StringComparer.Ordinal))
                .Select(p => p.IntervalDaily)
                .ToArray();
            HashSet<string>? absentRelations = null;
            if (intervalDailies.Length > 0)
            {
                using var present = new NpgsqlCommand(
                    "SELECT r FROM unnest($1::text[]) AS r WHERE to_regclass('collect.' || r) IS NULL", connection) { CommandTimeout = SetupTimeoutSeconds };
                present.Parameters.AddWithValue(intervalDailies);
                using var presentReader = await present.ExecuteReaderAsync(cancellationToken);
                while (await presentReader.ReadAsync(cancellationToken))
                {
                    (absentRelations ??= new HashSet<string>(StringComparer.Ordinal)).Add(presentReader.GetString(0));
                }
            }

            /* #10567: the oldest-row reads come from compressed batch metadata only when the catalog has the columns
               OldestRowSql names, so the statement always parses. */
            using var catalog = new NpgsqlCommand(BatchMetadataCatalogSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            var batchMetadata = await catalog.ExecuteScalarAsync(cancellationToken) is true;

            var coverageSql = RetentionArmSafetySql(relation, sourceTimeColumn, coverageRelations, absentRelations, batchMetadata);
            using var command = new NpgsqlCommand(coverageSql, connection) { CommandTimeout = SetupTimeoutSeconds };

            /* #4981: the stitch's fallback horizon, bound off the service's UTC clock and not computed from
               now() in the SQL (RetentionArmSafetyHorizonPlaceholder says why). Bound only when the text names
               it: a relation with no stitched slot (query_store_stats) builds a statement that has no use for it. */
            if (coverageSql.Contains(RetentionArmSafetyHorizonPlaceholder, StringComparison.Ordinal))
            {
                command.Parameters.AddWithValue(RetentionArmSafetyHorizon(utcNow));
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return new RetentionCoverageMeasure(RetentionCoverage.Unknown, Array.Empty<string>(), Array.Empty<HorizonCoveredConsumer>());
            }

            /* Nothing in the source - a fresh store. No history to lose, so arm. */
            if (await reader.IsDBNullAsync(0, cancellationToken))
            {
                return new RetentionCoverageMeasure(RetentionCoverage.Covered, Array.Empty<string>(), Array.Empty<HorizonCoveredConsumer>());
            }

            var sourceOldestRow = reader.GetDateTime(0);
            var horizonCovered = new List<HorizonCoveredConsumer>();

            /* #6081: EVERY short consumer, in the order the coverage list names them (dependency order), not
               the first one found. The verdict is still an AND, so the safe direction is unchanged; what changed
               is that the operator line and the bounded fill can see the second short consumer in the same
               pass instead of one round later. Marked per slot and listed at the end, so a consumer the horizon
               check below finds short keeps its place in that order. */
            var slotShort = new bool[coverageRelations.Count];

            /* #7114: the slots that cover only within their consumer's own armed horizon. Judged after this
               reader closes, because each needs that consumer's own gate measured on this connection. */
            var horizonCandidates = new List<(int Slot, HorizonCoveredConsumer Consumer)>();

            /* #7961: the slots whose consumer starts past its own horizon floor, checked for a source row in
               between after this reader closes. */
            var gapCandidates = new List<(int Slot, DateTime Floor, DateTime CoverageOldest, HorizonCoveredConsumer Consumer)>();

            /* Column 0 is the shared, unfiltered source_oldest (the empty-store check above). From column
               1 the shape is pairs — (source_oldest_i, coverage_oldest_i) — one pair per coverage relation,
               #4300/#4423's per-slot floor: each slot is judged against its OWN filtered source row, not
               the one shared column every slot used to share. */
            for (var i = 0; i < coverageRelations.Count; i++)
            {
                var sourceOldestColumn = 1 + (i * 2);
                var coverageOldestColumn = sourceOldestColumn + 1;

                /* This slot's own filter admits no source rows — nothing for its rollup to be short
                   against, so the slot is Covered regardless of what its coverage column holds. */
                if (await reader.IsDBNullAsync(sourceOldestColumn, cancellationToken))
                {
                    continue;
                }

                var slotSourceOldest = reader.GetDateTime(sourceOldestColumn);

                /* Source has data but THIS coverage tier is empty - arming would drop history it never
                   materialized, whatever the other tiers hold. An empty consumer is a MEASUREMENT and not an
                   unknown: the relation exists and answered with no rows, which is precisely the state a
                   newly-added consumer is born in on an upgrading store (#1877). */
                if (await reader.IsDBNullAsync(coverageOldestColumn, cancellationToken))
                {
                    slotShort[i] = true;
                    continue;
                }

                var coverageOldest = reader.GetDateTime(coverageOldestColumn);
                if (coverageOldest <= slotSourceOldest)
                {
                    continue;
                }

                /* #7114: short of the source, but not of what its own armed retention keeps. The rows below its
                   oldest bucket are rows it drops anyway (see the summary for the one-bucket slack), as long as
                   that retention stays armed, which the check after this loop decides. */
                if (horizonFloors.TryGetValue(coverageRelations[i], out var horizon))
                {
                    if (coverageOldest <= horizon.Floor)
                    {
                        horizonCandidates.Add((i, horizon.Consumer));
                    }
                    else
                    {
                        gapCandidates.Add((i, horizon.Floor, coverageOldest, horizon.Consumer));
                    }

                    continue;
                }

                slotShort[i] = true;
            }

            await reader.CloseAsync();

            /* #7961: the consumer starts later than its own horizon floor. That is a shortfall only when the
               source holds a row inside the consumer's horizon that the consumer has no bucket for. After a store
               outage the source has no rows across the gap, so the consumer's own retention trims it to the first
               bucket after the gap, which can be days past now - R + one bucket width while it still holds every
               row the source has inside its horizon. The check starts at the bucket that holds the horizon floor,
               the same bucket the raw purge's hole scan starts at (RawPurgeHoleScanFrom), so the gate and the
               scan judge the same rows. Any source row in [that bucket, the consumer's oldest bucket) is Short. */
            foreach (var (slot, floor, coverageOldest, consumer) in gapCandidates)
            {
                var slotFilter = CoverageSlotSourceFilter(relation, coverageRelations[slot]);
                var slotFilterAnd = slotFilter.Length == 0 ? string.Empty : $" AND ({slotFilter})";
                using var gapRead = new NpgsqlCommand(
                    $"SELECT EXISTS (SELECT 1 FROM collect.{relation} WHERE {sourceTimeColumn} >= $1 AND {sourceTimeColumn} < $2{slotFilterAnd})",
                    connection) { CommandTimeout = SetupTimeoutSeconds };
                gapRead.Parameters.AddWithValue(AlignDown(floor, widths[consumer.Consumer]));
                gapRead.Parameters.AddWithValue(DateTime.SpecifyKind(coverageOldest, DateTimeKind.Unspecified));
                if (await gapRead.ExecuteScalarAsync(cancellationToken) is false)
                {
                    horizonCandidates.Add((slot, consumer));
                }
                else
                {
                    slotShort[slot] = true;
                }
            }

            /* #7114 (review of #7115): the horizon rule holds only while the consumer's own retention keeps
               running, and the sweep goes source-first, so it can hold that consumer later in this same pass
               (its own consumer went short: the rebuilt day-grain daily of #1869/#1877). Trusting the job's
               scheduled flag alone would let this source drop the days below the consumer's horizon just before
               the hold that keeps them for a backfill. So the consumer's own gate is measured here, from the
               same policy table the sweep walks and on the same clock: only Covered keeps the horizon rule.
               Short, Unknown, or no entry in that table puts the consumer back on the strict rule, which it
               already failed above. This makes the verdict independent of the order the sweep runs in. The
               recursion ends at a consumer with no armed retention, which never becomes a candidate. */
            foreach (var (slot, consumer) in horizonCandidates)
            {
                var ownCovered = false;
                foreach (var (ownRelation, _, ownTimeColumn, ownCoverage) in RetentionPolicies)
                {
                    if (string.Equals(ownRelation, consumer.Consumer, StringComparison.Ordinal))
                    {
                        var own = await MeasureRetentionCoverageAsync(connection, ownRelation, ownTimeColumn, ownCoverage, utcNow, cancellationToken);
                        ownCovered = own.Verdict == RetentionCoverage.Covered;
                        break;
                    }
                }

                if (ownCovered)
                {
                    horizonCovered.Add(consumer);
                }
                else
                {
                    slotShort[slot] = true;
                }
            }

            var shortConsumers = coverageRelations.Where((_, i) => slotShort[i]).ToList();

            return shortConsumers.Count > 0
                ? new RetentionCoverageMeasure(RetentionCoverage.Short, shortConsumers, horizonCovered) { SourceOldest = sourceOldestRow }
                : new RetentionCoverageMeasure(RetentionCoverage.Covered, Array.Empty<string>(), horizonCovered) { SourceOldest = sourceOldestRow };
        }
        catch (Exception)
        {
            /* Fail closed: if coverage cannot be established the policy is not armed — and, since #1877, not
               re-held either. Both directions read the same way here: an unmeasurable store is left exactly as
               it was, because nothing was learned about it. */
            return new RetentionCoverageMeasure(RetentionCoverage.Unknown, Array.Empty<string>(), Array.Empty<HorizonCoveredConsumer>());
        }
    }

    /// <summary>
    /// #7114: the clause the ARMED line adds when the horizon rule decided coverage for a consumer, for example
    /// <c>, checked within query_store_stats_interval_daily's 12-day retention</c>. Empty otherwise.
    /// </summary>
    internal static string DescribeHorizonCoverage(IReadOnlyList<HorizonCoveredConsumer> horizonCovered)
    {
        if (horizonCovered.Count == 0)
        {
            return string.Empty;
        }

        static string Span(HorizonCoveredConsumer c)
        {
            var span = TimeSpan.FromSeconds(c.DropAfterSeconds);
            if (span > TimeSpan.Zero && span.Ticks % TimeSpan.TicksPerDay == 0)
            {
                return $"{(long)span.TotalDays}-day";
            }

            if (span > TimeSpan.Zero && span.Ticks % TimeSpan.TicksPerHour == 0)
            {
                return $"{(long)span.TotalHours}-hour";
            }

            return $"'{c.DropAfter}'";
        }

        return ", checked within " + string.Join(" and ", horizonCovered.Select(c => $"{c.Consumer}'s {Span(c)} retention"));
    }

    /// <summary>
    /// Attaches the tiered retention policies. The raw tables drop at <see cref="RawRetentionInterval"/> and the hourly HISTORY CAGGs at
    /// <see cref="HourlyRetentionInterval"/>. The daily history CAGGs get no policy. The interval-identity dedup layers
    /// (<see cref="IntervalRetentionInterval"/>, <see cref="IntervalDailyRetentionInterval"/>) and the baseline aggregates
    /// (<see cref="BaselineRetentionInterval"/>) are off that ladder, and the logged summary names all of them so an operator can
    /// cross-check <c>timescaledb_information.jobs</c> (#1958).
    /// Ordering safety is by HORIZON, not run order: each tier's drop stays past the next tier's refresh start_offset
    /// (<see cref="HourlyRefreshStartOffset"/>, <see cref="DailyRefreshStartOffset"/>). Idempotent (<c>if_not_exists</c>) and
    /// failure-isolated per policy. MUST run AFTER <see cref="EnsureContinuousAggregatesAsync"/>. Returns the sweep's tally as a
    /// <see cref="RetentionPolicySweepSummary"/>, where <see cref="RetentionPolicySweepSummary.InPlace"/> proves every policy's SQL
    /// was valid on this TimescaleDB.
    ///
    /// <para>Cold start on an existing store (#1759): <see cref="MeasureRetentionCoverageAsync"/> is fail-closed, so raw history older
    /// than the hourly CAGG has materialized is not lost. The raw policies are created PAUSED and the per-policy WARN names the short
    /// rollup. After a backfill (<c>--backfill-rollups</c>) carries a rollup past the raw horizon, the gate arms the policy on the next
    /// evaluation with no manual step.</para>
    ///
    /// <para>The next evaluation is hourly, not the next restart (#3812): the running service calls this on its hourly tick
    /// (<see cref="RetentionSweepPass.Periodic"/>). Every step is safe to repeat: <c>if_not_exists</c> returns -1 for an existing policy
    /// (a NOTICE when the arguments match, measured on 2.28.1), the horizon converge is a no-op once converged, an <c>Unknown</c> verdict
    /// touches nothing, and arm/hold are idempotent state sets.</para>
    ///
    /// <para>The counts are transitions where the operator needs them. "Armed" counts policies that switched from paused into scheduled THIS pass,
    /// read from the job's <c>scheduled</c> flag BEFORE the flip (<see cref="RetentionPolicyScheduledSql"/>). "Held" is a STATE count,
    /// the number an operator waiting on a backfill watches reach zero. The armed to held transition (#1877) is
    /// <see cref="RetentionPolicySweepSummary.ReHeld"/> and warns every time, because coverage regressing under an armed policy is
    /// an event on any pass.</para>
    ///
    /// <para>A coverage list that grows (#1877): <c>add_retention_policy(if_not_exists =&gt; true)</c> returns -1 for an existing policy,
    /// so nothing paused an armed policy when a build added a consumer to its gate (as #1869 did), capping how deep that consumer could
    /// be backfilled. It is re-held, but ONLY on a positive measurement, so a probe failure never stops retention fleet-wide.</para>
    ///
    /// <para>This overload is the START-PATH shape (<see cref="RetentionSweepPass.Startup"/>). The hourly tick names the pass through
    /// the four-argument overload.</para>
    /// </summary>
    public static Task<RetentionPolicySweepSummary> EnsureRetentionPoliciesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => EnsureRetentionPoliciesAsync(connection, logger, RetentionSweepPass.Startup, cancellationToken);

    /// <summary>
    /// Which cadence a retention sweep is running on (#3812). The mechanism is the same on both. The same per-policy line is evidence
    /// once per start and noise once per hour, so what the sweep logs differs.
    /// </summary>
    public enum RetentionSweepPass
    {
        /// <summary>The service start path — the sweep's only caller until #3812. Keeps everything it logged
        /// before: one WARNING per held policy naming the short consumer (the line the runbook and the
        /// Retention Held alert send an operator to), the full horizon summary at Information, and now the
        /// <c>Retention evaluation at startup:</c> tally line.</summary>
        Startup,

        /// <summary>The running service's hourly store-maintenance tick. A hold that was already a hold is a Debug line, since the
        /// startup WARNING already named it and 24 identical warnings a day per held policy would bury the Retention Held alert. The full
        /// horizon summary drops to Debug too. The transitions stay loud: a policy armed this pass (Information) and a policy re-held
        /// this pass (WARNING, #1877). Every pass writes <c>Retention re-evaluation: N policies held, M armed this pass, K unchanged</c>.</summary>
        Periodic,
    }

    /// <summary>
    /// What one retention sweep did, the tally behind the one unconditional line each pass writes (#3812). Every policy in
    /// <see cref="RetentionPolicies"/> lands in EXACTLY ONE of <see cref="Held"/>, <see cref="Armed"/>, <see cref="Unchanged"/> or
    /// <see cref="Failed"/>, so <c>Held + Armed + Unchanged + Failed == RetentionPolicies.Count</c> on every pass.
    ///
    /// <para><see cref="InPlace"/> counts policies whose create-or-already-exists step succeeded, and is not one of the four buckets: a
    /// policy that got past its create and then failed in the converge or the gate counts in both <see cref="InPlace"/> and
    /// <see cref="Failed"/>.</para>
    ///
    /// <para><see cref="Held"/> is a STATE: policies the gate holds after this pass (verdict Short). <see cref="Armed"/> is a
    /// TRANSITION: paused into scheduled on this pass. <see cref="ReHeld"/> is scheduled into paused (#1877), a SUBSET of
    /// <see cref="Held"/>. <see cref="Unchanged"/> also carries every Unknown verdict, counted in <see cref="Indeterminate"/>.
    /// <see cref="Converged"/> is horizons moved onto their constant (#1937), independent of the four buckets.</para>
    /// </summary>
    public sealed record RetentionPolicySweepSummary(
        int InPlace, int Held, int Armed, int Unchanged, int ReHeld, int Indeterminate, int Converged, int Failed)
    {
        /// <summary>The policies the gate reached a verdict on this pass — the three buckets that are not a
        /// failure. <c>Evaluated + Failed == RetentionPolicies.Count</c>.</summary>
        public int Evaluated => Held + Armed + Unchanged;
    }

    /// <summary>
    /// One retention policy's <c>scheduled</c> flag, read BEFORE the sweep flips it (#3812), which turns "armed" from a verdict count
    /// into a transition count. <c>alter_job</c> returns only the job's NEW row, and the arm/hold statements stay unconditional state
    /// sets (<see cref="SetRetentionScheduleSql"/>, pinned by <c>RetentionHorizonConvergeCannotArmTests</c>). Same three filters as the
    /// flip. <c>hypertable_name</c> resolves to the user view for a continuous aggregate's policy. Zero rows when the policy does not
    /// exist, read as "nothing to transition".
    /// </summary>
    public static string RetentionPolicyScheduledSql(string relation)
        => $@"SELECT j.scheduled
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '{relation}'";

    /// <summary>
    /// How many times a catalog write that lost the <c>tuple concurrently updated</c> race is run again before the
    /// failure is let through (#12170).
    /// </summary>
    internal const int CatalogRaceRetries = 2;

    /// <summary>
    /// True for PostgreSQL's transient catalog race: SQLSTATE <c>XX000</c> (internal_error) with the message
    /// <c>tuple concurrently updated</c>, when two sessions update the same catalog row (a TimescaleDB job touching <c>bgw_job</c> while a
    /// policy call or <c>alter_job</c> rewrites it). <c>XX000</c> alone is every internal error, so the message is part of the test.
    /// </summary>
    internal static bool IsCatalogRace(Exception ex)
        => ex is PostgresException { SqlState: PostgresErrorCodes.InternalError } pg
        && pg.MessageText.Contains("tuple concurrently updated", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Runs one retention catalog write and reruns it, up to <see cref="CatalogRaceRetries"/> times with a growing wait, when it loses
    /// the <see cref="IsCatalogRace"/> race (#12170), so a statement that would succeed a moment later does not log a false "failed"
    /// Warning. Any other error, and a race that outlasts the last retry, is thrown unchanged. <paramref name="delay"/> is the test seam.
    ///
    /// <para>Npgsql closes the connection on an XX-class error, so after ANY failure the connection is reopened when closed, through
    /// <see cref="ReopenBrokenConnectionAsync"/> (#11529, #11527). The retry needs it, and so does the next relation's write when the race
    /// outlasts the last retry. The reopen restores the session name and nothing else, because the sweep sets no other session state. A
    /// failed reopen is logged and the write runs anyway, so the caller sees its own error. Each delegate begins its own transaction.</para>
    /// </summary>
    internal static async Task<T> RetryCatalogRaceAsync<T>(
        NpgsqlConnection connection, Func<Task<T>> write, ILogger? logger, string relation, CancellationToken cancellationToken,
        Func<TimeSpan, CancellationToken, Task>? delay = null)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await write();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (connection.State != System.Data.ConnectionState.Open)
                {
                    await ReopenBrokenConnectionAsync(
                        connection, logger, cancellationToken,
                        "Retention policy sweep: the store connection broke on a failed catalog write and could not be reopened, so the writes after it fail until the next pass retries them (#12170): {Message}");
                }

                if (attempt > CatalogRaceRetries || !IsCatalogRace(ex))
                {
                    throw;
                }

                logger?.LogDebug(
                    "Retention policy for {Relation}: catalog row updated concurrently by another session, retrying ({Attempt} of {Retries})",
                    relation, attempt, CatalogRaceRetries);
                var wait = TimeSpan.FromMilliseconds(250 * attempt);
                await (delay is null ? Task.Delay(wait, cancellationToken) : delay(wait, cancellationToken));
            }
        }
    }

    /// <summary>The same retry for a write with no result.</summary>
    internal static Task RetryCatalogRaceAsync(
        NpgsqlConnection connection, Func<Task> write, ILogger? logger, string relation, CancellationToken cancellationToken,
        Func<TimeSpan, CancellationToken, Task>? delay = null)
        => RetryCatalogRaceAsync<bool>(connection, async () => { await write(); return true; }, logger, relation, cancellationToken, delay);

    /// <summary>
    /// The sweep proper, see the three-argument overload. <paramref name="pass"/> decides what is said, never what is done: both passes run
    /// the same create / converge / measure / flip sequence over <see cref="RetentionPolicies"/> and return the same tally.
    /// </summary>
    public static Task<RetentionPolicySweepSummary> EnsureRetentionPoliciesAsync(
        NpgsqlConnection connection, ILogger? logger, RetentionSweepPass pass, CancellationToken cancellationToken = default)
        => EnsureRetentionPoliciesAsync(connection, logger, pass, otherRepairRunning: null, cancellationToken);

    /// <summary>
    /// The sweep with the service's "another repair is running" signal (#6081): the hourly pass's bounded floor fill
    /// (<see cref="FillSmallFloorGapsAsync"/>) skips while it answers true, so two refreshes never touch one aggregate at once.
    /// A caller with no repair passes <c>null</c>.
    /// </summary>
    public static async Task<RetentionPolicySweepSummary> EnsureRetentionPoliciesAsync(
        NpgsqlConnection connection, ILogger? logger, RetentionSweepPass pass, Func<bool>? otherRepairRunning,
        CancellationToken cancellationToken, NpgsqlDataSource? dataSource = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var applied = 0;
        var armed = 0;
        var held = 0;
        var unchanged = 0;
        var reHeld = 0;
        var indeterminate = 0;
        var converged = 0;
        var failed = 0;

        foreach (var (relation, dropAfter, timeColumn, coverage) in RetentionPolicies)
        {
            try
            {
                /* Created PAUSED, always. TimescaleDB runs a new policy's first check immediately at creation
                   rather than on its next interval, so a policy created live drops before any external session
                   can pause it - there is no window to win. That cost a field store two days of history.

                   The pause happens in the SAME transaction as the create (#1705). add_retention_policy has no
                   scheduled argument on any 2.x, so the only way to never expose an armed job is to keep the
                   bgw_job row invisible until it already reads scheduled = false: the scheduler is a separate
                   backend and cannot see an uncommitted row. Verified on 2.28.1 against a hypertable holding
                   30-day-old rows under a 4-day policy - the rows survived, so no immediate drop occurred. */
                await RetryCatalogRaceAsync(connection, async () =>
                {
                    await using var tx = await connection.BeginTransactionAsync(cancellationToken);
                    int jobId;
                    using (var create = new NpgsqlCommand(AddRetentionPolicySql(relation, dropAfter), connection, tx) { CommandTimeout = SetupTimeoutSeconds })
                    {
                        jobId = Convert.ToInt32(await create.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
                    }

                    /* -1 means if_not_exists matched an existing policy and skipped. There is no new job to
                       pause, and the existing one keeps whatever armed/paused state it already had - which is
                       what makes a restart converge instead of re-pausing a policy this store already armed. */
                    if (jobId > 0)
                    {
                        using var pause = new NpgsqlCommand(PauseJobSql, connection, tx) { CommandTimeout = SetupTimeoutSeconds };
                        pause.Parameters.AddWithValue(jobId);
                        await pause.ExecuteNonQueryAsync(cancellationToken);
                    }

                    await tx.CommitAsync(cancellationToken);
                }, logger, relation, cancellationToken);

                applied++;

                /* #1937: converge an EXISTING policy onto the current horizon. if_not_exists returned -1 above
                   for a policy this store already had, leaving whatever drop_after it was created with — so
                   without this, a horizon change reaches fresh installs only and every upgraded store keeps the
                   old number permanently. Named config only, so the job's armed/paused state is untouched and
                   this cannot arm anything the gate below is about to judge. A no-op once converged. */
                var horizonMoved = await RetryCatalogRaceAsync(connection, async () =>
                {
                    using var converge = new NpgsqlCommand(ConvergeRetentionHorizonSql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
                    converge.Parameters.AddWithValue(dropAfter);
                    using var reader = await converge.ExecuteReaderAsync(cancellationToken);
                    return await reader.ReadAsync(cancellationToken);
                }, logger, relation, cancellationToken);
                if (horizonMoved)
                {
                    converged++;
                    logger?.LogInformation(
                        "Retention policy for {Relation} moved to a {DropAfter} horizon - this store was created under an earlier default and kept it, because add_retention_policy does not update a policy that already exists.",
                        relation, dropAfter);
                }

                /* #4299: the three raw relations never use the scheduled-flag verdict — they converge
                   onto scheduled = false unconditionally, every pass, and carry the armed verdict in
                   config->>'darling_armed' instead (ConvergeRawArmedStateSql, RawArmedReadExpression). This is
                   the hourly converge, which runs every pass: it reverts a DBA's alter_job(scheduled => true) within
                   the hour (and at every start), restoring the armed key to whatever this pass measures. */
                var isRawRelation = RawRelations.Contains(relation);

                /* #3812: the job's PRIOR armed verdict BEFORE the gate's flip, so the tally below can tell a
                   transition from a re-assertion. Read here, after the horizon converge (which names only
                   config and cannot move either flag — RetentionHorizonConvergeCannotArmTests), and BEFORE the
                   raw/non-raw flip below — this is the freshest the verdict can be before the one statement
                   that may change it. A raw relation reads its prior state off config->>'darling_armed'
                   (RawArmedReadExpression); every other relation keeps reading the scheduled flag
                   (RetentionPolicyScheduledSql). Null when no job row answers, which the flip statements below
                   would also match nothing on. */
                bool? wasScheduled;
                using (var scheduledRead = new NpgsqlCommand(isRawRelation ? RawArmedStateSql(relation) : RetentionPolicyScheduledSql(relation), connection) { CommandTimeout = JobCatalogReadTimeoutSeconds })
                {
                    var flag = await scheduledRead.ExecuteScalarAsync(cancellationToken);
                    wasScheduled = flag is bool b ? b : null;
                }

                /* #4299/#4391: for a raw relation wasScheduled above carries darling_armed, NOT the schedule
                   flag, so it is the wrong signal for detecting a DBA's alter_job(scheduled => true) - that is
                   a converge event, not a re-hold, and gets its own line here rather than reusing the
                   armed/re-held lines below, which never fire for a raw relation's schedule flag at all. */
                bool rawWasScheduled = false;
                if (isRawRelation)
                {
                    using var rawSchedulePriorRead = new NpgsqlCommand(RetentionPolicyScheduledSql(relation), connection) { CommandTimeout = JobCatalogReadTimeoutSeconds };
                    var rawSchedulePriorFlag = await rawSchedulePriorRead.ExecuteScalarAsync(cancellationToken);
                    rawWasScheduled = rawSchedulePriorFlag is true;
                    if (rawWasScheduled)
                    {
                        logger?.LogInformation(
                            "Raw retention job for {Relation} was scheduled outside the service (alter_job scheduled => true); set back to unscheduled. The service runs raw purges itself (#4299); re-arming the job does not change coverage (#3812).",
                            relation);
                    }
                }

                var sweepNow = DateTime.UtcNow;
                var measure = await MeasureRetentionCoverageAsync(connection, relation, timeColumn, coverage, sweepNow, cancellationToken);
                var (verdict, shortConsumers, horizonCovered) = measure;
                if (verdict == RetentionCoverage.Covered)
                {
                    if (isRawRelation)
                    {
                        using var armRaw = new NpgsqlCommand(ConvergeRawArmedStateSql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
                        armRaw.Parameters.AddWithValue(true);
                        await RetryCatalogRaceAsync(connection, () => armRaw.ExecuteNonQueryAsync(cancellationToken), logger, relation, cancellationToken);
                    }
                    else
                    {
                        using var arm = new NpgsqlCommand(ArmRetentionPolicySql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
                        await RetryCatalogRaceAsync(connection, () => arm.ExecuteNonQueryAsync(cancellationToken), logger, relation, cancellationToken);
                    }

                    if (wasScheduled == false)
                    {
                        /* THE transition an operator waiting on a backfill is waiting for, and before #3812 the
                           one event in this sweep that never got a distinct line: the hold released. Said on both
                           passes — on a fresh store's first start this is one line per policy, once in the
                           store's life; on the hourly pass it is the line that proves the backfill worked without
                           a restart. No phase-grid slot is named because there is none to name: a retention job
                           is created with TimescaleDB's own defaults (schedule_interval 1 day, fixed_schedule
                           false, no initial_start — measured on 2.28.1), so the grid (#3035/#3012) never phases
                           it, and the arm statement names neither next_start nor config. A never-run policy
                           starts on the scheduler's next pass (430 ms after the arm on the rig) and then runs a
                           day after each finish; a policy that ran before it was re-held keeps the next_start it
                           had. Arming moves no other job. */
                        armed++;
                        logger?.LogInformation(
                            "Retention policy for {Relation} ARMED - {Coverage} now covers everything it holds{HorizonCheck}, so the {DropAfter} purge the coverage gate was holding is released. The first drop runs on the scheduler's next pass and then daily; no other store job moves.",
                            relation, string.Join(" + ", coverage), DescribeHorizonCoverage(horizonCovered), dropAfter);
                    }
                    else
                    {
                        /* Already armed (or no job row to flip): the statement above re-asserted a state the job
                           was in, which is what "unchanged" means here. */
                        unchanged++;
                    }
                }
                else if (verdict == RetentionCoverage.Short)
                {
                    /* HELD — and since #1877 that is an ACTION, not just the absence of arming. A policy this
                       store created moments ago is already paused and this re-asserts it; a policy the store
                       armed under an EARLIER build, whose coverage list has since GROWN a consumer, is stopped
                       here. That second case is the whole issue: if_not_exists returned -1 for the existing
                       policy so nothing paused it, and it kept purging its source while the new consumer held
                       nothing — capping how deep that consumer could ever be backfilled.

                       Safe to do unconditionally because the verdict is a MEASUREMENT. An indeterminate probe
                       lands in the branch below and touches nothing, so no store can have its purge stopped by
                       a timeout, a permission blip, or a relation that is mid-rebuild. And the release is the
                       existing arming path, unchanged: the next sweep measures Covered and arms it, with no
                       manual step, exactly as a first-time hold releases. */
                    if (isRawRelation)
                    {
                        using var holdRaw = new NpgsqlCommand(ConvergeRawArmedStateSql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
                        holdRaw.Parameters.AddWithValue(false);
                        await RetryCatalogRaceAsync(connection, () => holdRaw.ExecuteNonQueryAsync(cancellationToken), logger, relation, cancellationToken);
                    }
                    else
                    {
                        using var hold = new NpgsqlCommand(HoldRetentionPolicySql(relation), connection) { CommandTimeout = SetupTimeoutSeconds };
                        await RetryCatalogRaceAsync(connection, () => hold.ExecuteNonQueryAsync(cancellationToken), logger, relation, cancellationToken);
                    }
                    held++;

                    /* #6081: every short consumer, each with its own remedy, not the first one only. */
                    var fills = await FillSmallFloorGapsAsync(
                        connection, logger, relation, timeColumn, shortConsumers, fill: pass == RetentionSweepPass.Periodic, otherRepairRunning, cancellationToken, dataSource);
                    var (shortNames, remedies) = DescribeShortConsumers(shortConsumers, fills);

                    /* #9695: on a store younger than this policy's horizon no chunk has expired, so the hold stops
                       nothing and there is no history to protect yet. The hold itself is unchanged; only what the
                       line says and the level it is written at differ, and no remedy is named because none is
                       needed. Decided from the oldest row the coverage statement already read. */
                    var nothingToDrop = NothingToDropYet(measure.SourceOldest, dropAfter, sweepNow);

                    if (wasScheduled == true && nothingToDrop)
                    {
                        reHeld++;
                        logger?.LogInformation(
                            "Retention policy for {Relation} RE-HELD - it was armed, and its short consumers ({ShortConsumers}) no longer cover everything it holds, so the {DropAfter} purge is stopped. Nothing is lost by the hold: the oldest row it holds ({OldestRow:yyyy-MM-dd HH:mm} UTC) is newer than the {Horizon} horizon, so there is nothing to drop yet. The policy arms itself on the next evaluation once every consumer covers everything it holds (hourly on the running service, and at every start).",
                            relation, shortNames, dropAfter, measure.SourceOldest, dropAfter);
                    }
                    else if (wasScheduled != true && nothingToDrop)
                    {
                        logger?.Log(
                            pass == RetentionSweepPass.Startup ? LogLevel.Information : LogLevel.Debug,
                            "Retention policy for {Relation} HELD PAUSED - {ShortConsumers} do not yet cover everything it holds. Nothing is lost by the hold: the oldest row it holds ({OldestRow:yyyy-MM-dd HH:mm} UTC) is newer than the {DropAfter} horizon, so there is nothing to drop yet. The policy arms itself on the next evaluation once every consumer covers everything it holds (hourly on the running service, and at every start).",
                            relation, shortNames, measure.SourceOldest, dropAfter);
                    }
                    else if (wasScheduled == true)
                    {
                        /* The #1877 event itself: this policy WAS purging and its coverage is now measurably
                           short — a consumer was added under it by a build, or lost materialization. A WARNING
                           on every pass, because coverage regressing under an armed policy is an event whatever
                           cadence found it; and on the hourly pass (#3812) it also undoes a hand-arm within the
                           hour, which is what the runbook's "do not arm by hand" already asks for. */
                        reHeld++;
                        logger?.LogWarning(
                            "Retention policy for {Relation} RE-HELD - it was armed, and its short consumers ({ShortConsumers}) no longer cover everything it holds, so the {DropAfter} purge is stopped before it drops history they have never materialized. The remedy for each: {Remedies}. The policy arms itself on the next evaluation once every consumer covers everything it holds (hourly on the running service, and at every start).",
                            relation, shortNames, dropAfter, remedies);
                    }
                    else
                    {
                        /* A hold that was already a hold. At startup this WARNING is the line the runbook and the
                           Retention Held alert send an operator to, once per start; on the hourly pass the same
                           line 24 times a day per held policy is noise that buries the transitions above and
                           below, so it drops to Debug there — the tally line at the end still counts it every
                           hour, and the Retention Held self-alert judges its cost on the same tick. The exception
                           is the pass that finds the oldest row has just aged past the horizon (#9695): until
                           then the hold was logged as having nothing to drop, so this is the first time it costs
                           history, and it warns there too. */
                        logger?.Log(
                            pass == RetentionSweepPass.Startup || CrossedHorizonRecently(measure.SourceOldest, dropAfter, sweepNow)
                                ? LogLevel.Warning
                                : LogLevel.Debug,
                            "Retention policy for {Relation} HELD PAUSED - {ShortConsumers} do not yet cover everything it holds, so arming the {DropAfter} purge could drop history those rollups have never materialized. The remedy for each: {Remedies}. The policy arms itself on the next evaluation once every consumer covers everything it holds - the running service re-judges every held policy hourly (#3812), and at every start.",
                            relation, shortNames, dropAfter, remedies);
                    }
                }
                else
                {
                    /* Coverage could not be MEASURED, which is not the same as measuring a shortfall. Leave the
                       ARMED VERDICT in whatever state it is already in: a new one is paused (fail-closed, as
                       always), and one this store already armed keeps running. Disarming here instead would let
                       a single bad probe stop purging across every tier at once and grow disk without bound —
                       the failure mode that kept #1877 unfixed rather than fixed badly.

                       For a raw relation, though, the SCHEDULED flag still converges to false on this pass
                       (the hourly converge runs every pass, unconditionally) — it is the
                       darling_armed key alone that an indeterminate probe must not touch, so a DBA's
                       alter_job(scheduled => true) is reverted here too, even on a pass that could not judge
                       coverage. */
                    if (isRawRelation && rawWasScheduled)
                    {
                        /* Guarded the same way ConvergeRawArmedStateSql is: an indeterminate pass must still
                           revert a DBA's alter_job(scheduled => true), but writing scheduled => false to a job
                           that is ALREADY false every hour is catalog churn with nothing to show for it.
                           rawWasScheduled (read above, before the verdict) already answered that. */
                        using var rawScheduleOnly = new NpgsqlCommand(SetRetentionScheduleSql(relation, scheduled: false), connection) { CommandTimeout = SetupTimeoutSeconds };
                        await RetryCatalogRaceAsync(connection, () => rawScheduleOnly.ExecuteNonQueryAsync(cancellationToken), logger, relation, cancellationToken);
                    }

                    /* Counted as UNCHANGED in the tally (it is), and as indeterminate beside it so the summary
                       can say how many verdicts were never reached. Stays a WARNING on both passes: a probe
                       that cannot answer is a store fault, not a steady state an operator has already been
                       told about. */
                    indeterminate++;
                    unchanged++;
                    logger?.LogWarning(
                        "Retention policy for {Relation} left as-is - its coverage ({Coverage}) could not be established this pass, and an unreadable store is not evidence of anything. Re-judged on the next pass (hourly on the running service, and at every start).",
                        relation, string.Join(" + ", coverage));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed++;
                logger?.LogWarning(
                    "Retention policy for {Relation} ({DropAfter}) failed - that tier keeps growing until the next pass retries (hourly on the running service since #3812, and at every start): {Message}",
                    relation, dropAfter, ex.Message);
            }
        }

        /* EVERY tier that has a policy is named, and every horizon is INTERPOLATED rather than restated
           (#1942 — this exact line class has drifted before). The parenthetical used to read "raw {Raw}, hourly
           CAGGs {Hourly}; daily CAGGs kept indefinitely", which is a universal claim with three counterexamples
           sitting in timescaledb_information.jobs — the very table the docs send an operator to when they want
           to check it. The interval-dedup L1 is deliberately SHORTER than the hourly tier (it is internal
           plumbing gated on outliving raw, not history); its daily twin carries a horizon at all, despite the
           line promising dailies are kept forever; and the seven baseline aggregates have a horizon of their own
           that went unmentioned. A field operator cross-checking found the first one immediately and had to
           work out whether they had hit a bug (#1958). A summary line is only worth printing if it survives
           being checked.

           Since #3812 "armed" here is ARMED THIS PASS (a transition) and the line also carries the policies
           that were already in the state the gate asked for, so the five counts still account for every
           policy. Information at startup, where it is the store's retention posture in one line; Debug on the
           hourly pass, where the posture has not changed since the last one and the tally line below is the
           pass's one Information line. */
        logger?.Log(
            pass == RetentionSweepPass.Startup ? LogLevel.Information : LogLevel.Debug,
            "TimescaleDB: {Applied}/{Total} retention policies in place, {Armed} armed this pass, {Held} held paused pending backfill, {Unchanged} already in the state coverage asks for, {Indeterminate} left as-is (coverage unreadable), {Converged} moved onto a new horizon (raw {Raw}, hourly history CAGGs {Hourly}, baseline CAGGs {Baseline}, internal interval-dedup tiers {Interval} hourly and {IntervalDaily} daily, collection-health rollup {CollectionHealth}, hourly wait totals {WaitHourly}, hourly CPU rollups {CpuHourly}, grant-only hourly rollup {GrantHourly}, pick hourly rollup {PickHourly}; the daily history CAGGs carry no policy and are kept indefinitely)",
            applied, RetentionPolicies.Count, armed, held, unchanged, indeterminate, converged,
            RawRetentionInterval, HourlyRetentionInterval, BaselineRetentionInterval, IntervalRetentionInterval, IntervalDailyRetentionInterval, CollectionHealthRetentionInterval, WaitStatsHourlyRetentionInterval, CpuHourlyRollupRetentionInterval, GrantHourlyRollupRetentionInterval, PickHourlyRollupRetentionInterval);

        /* #3812, in the #3756 discipline: ONE Information line per evaluation, UNCONDITIONAL — written on the
           all-unchanged pass exactly as on the pass that armed something, because a check whose negative outcome
           is indistinguishable from its non-execution has not reported. Before this the only evidence a held
           policy had been re-judged was a restart marker in the log; an operator (or the hourly monitoring
           loop) can now verify the re-evaluation ran, and read "armed this pass" go 0 → 1 → 0, without one. Two
           literal templates rather than one with a prefix placeholder, so each pass's line is a fixed string a
           reader can grep for and a pin can hold. No slot detail follows the count: the coupling check on the
           ARMED line above says why there is no phase-grid slot to name. */
        if (pass == RetentionSweepPass.Startup)
        {
            logger?.LogInformation(
                "Retention evaluation at startup: {Held} policies held, {Armed} armed this pass, {Unchanged} unchanged",
                held, armed, unchanged);
        }
        else
        {
            logger?.LogInformation(
                "Retention re-evaluation: {Held} policies held, {Armed} armed this pass, {Unchanged} unchanged",
                held, armed, unchanged);
        }

        return new RetentionPolicySweepSummary(
            InPlace: applied, Held: held, Armed: armed, Unchanged: unchanged, ReHeld: reHeld,
            Indeterminate: indeterminate, Converged: converged, Failed: failed);
    }
}
