using System;
using System.Collections.Generic;
using System.Linq;
using System.Numerics;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

public partial class DuckDbFactCollector
{
    /// <summary>
    /// Identifies queries that waste resources on every execution ("bad actors") by execution count tier x per-execution impact.
    /// The top 5 become BAD_ACTOR facts.
    /// </summary>
    private async Task CollectBadActorFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: reads the hot table alone when the query_stats archive holds nothing at or after the window start. #11634: otherwise it reads
               the hot table and only the archive files that can hold the window, because the read filters collection_time at or after that start.
               An archive rebuild that lands before the read lock is taken moves the generation, and the plan then leaves the view in place. The
               facts fill a local list and are added once, after the read has succeeded. */
            var plan = await PlanQueryStatsReadAsync(context, RawDataClips.BadActorFamily);
            var found = new List<Fact>();
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);
            await StampRawFirstRowAsync(connection, plan, context, RawDataClips.BadActorFamily, "v_query_stats", context.TimeRangeStart); /* #11406 */

            using var cmd = connection.CreateCommand();
            /* #8403: every row of the window counts, including a row whose execution delta is 0 while its CPU and reads
               deltas are not. The store holds such rows, and the BAD_ACTOR drill-down and the totals already sum them, so
               the fact sums the same rows and the finding's headline average and the drill-down beside it describe the
               same work. The execution bar in HAVING still gates on the execution sum, and the ordering guards its divisor. */
            cmd.CommandText = @"
SELECT
    database_name,
    query_hash,
    SUM(delta_execution_count)::BIGINT AS exec_count,
    CASE WHEN SUM(delta_execution_count) > 0
         THEN SUM(delta_worker_time)::DOUBLE PRECISION / SUM(delta_execution_count) / 1000.0
         ELSE 0 END AS avg_cpu_ms,
    CASE WHEN SUM(delta_execution_count) > 0
         THEN SUM(delta_elapsed_time)::DOUBLE PRECISION / SUM(delta_execution_count) / 1000.0
         ELSE 0 END AS avg_elapsed_ms,
    CASE WHEN SUM(delta_execution_count) > 0
         THEN SUM(delta_logical_reads)::DOUBLE PRECISION / SUM(delta_execution_count)
         ELSE 0 END AS avg_reads,
    SUM(delta_worker_time)::BIGINT AS total_cpu_us,
    SUM(delta_logical_reads)::BIGINT AS total_reads,
    SUM(delta_spills)::BIGINT AS total_spills,
    /* #5320: no statement text. The fact is keyed on the query hash and carries only numbers, so the read fetched a
       200-character cut of the text for nothing, and a cut text read here would have been judged as a prefix. The text is
       read, judged whole and then cut where an answer prints it (the BAD_ACTOR drill-down). */
    MAX(max_dop) AS max_dop
FROM v_query_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   sample_interval_seconds IS DISTINCT FROM 0
AND   " + QueryHashIdentity.KnownSql("query_hash") + @"
GROUP BY database_name, query_hash
HAVING SUM(delta_execution_count) >= 100
ORDER BY SUM(delta_worker_time)::DOUBLE PRECISION / GREATEST(SUM(delta_execution_count), 1) *
         LN(GREATEST(SUM(delta_execution_count), 1)) DESC
LIMIT 5";
            cmd.CommandText = plan.Apply(cmd.CommandText, context.TimeRangeStart);

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

            /* #8317: the read ranks (database, hash) pairs, so one hash running in several databases can take
               more than one of the five rows, and the key carries the hash alone. One fact per hash, for the
               first row the ranking returns that is worth a fact: the highest-scoring database. */
            var seenHashes = new HashSet<string>(StringComparer.Ordinal);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var dbName = reader.IsDBNull(0) ? "" : reader.GetString(0);
                var queryHash = reader.IsDBNull(1) ? "" : reader.GetString(1);
                var execCount = reader.IsDBNull(2) ? 0L : Convert.ToInt64(reader.GetValue(2));
                var avgCpuMs = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
                var avgElapsedMs = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4));
                var avgReads = reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5));
                var totalCpuUs = reader.IsDBNull(6) ? 0L : Convert.ToInt64(reader.GetValue(6));
                var totalReads = reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7));
                var totalSpills = reader.IsDBNull(8) ? 0L : Convert.ToInt64(reader.GetValue(8));
                var maxDop = reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9));

                // Skip low-impact queries — need meaningful per-execution cost
                if (avgCpuMs < 10 && avgReads < 1000) continue;
                if (!seenHashes.Add(queryHash)) continue;

                found.Add(new Fact
                {
                    Source = "bad_actor",
                    Key = $"BAD_ACTOR_{queryHash}",
                    Value = avgCpuMs, // Primary scoring dimension
                    ServerId = context.ServerId,
                    DatabaseName = dbName,
                    Metadata = new Dictionary<string, double>
                    {
                        ["execution_count"] = execCount,
                        ["avg_cpu_ms"] = avgCpuMs,
                        ["avg_elapsed_ms"] = avgElapsedMs,
                        ["avg_reads"] = avgReads,
                        ["total_cpu_us"] = totalCpuUs,
                        ["total_reads"] = totalReads,
                        ["total_spills"] = totalSpills,
                        ["max_dop"] = maxDop
                    }
                });
            }

            facts.AddRange(found);

            /* #11246: the pass's hashes are known here, seconds before the drill-down asks for them. The read is bounded by this collector's own
               LIMIT 5 and its one fact per hash, so it names at most five hashes. */
            if (found.Count > 0 && context.FamilyParallelism > 1)
                context.BadActorFactsFound?.Invoke(found.Select(f => (Hash: f.Key[BadActorFactKeyPrefix.Length..], Database: f.DatabaseName ?? "")).ToList());
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    private const string BadActorFactKeyPrefix = "BAD_ACTOR_";

    /// <summary>
    /// Collects active query snapshot facts: long-running queries, blocked sessions, high DOP.
    /// </summary>
    private async Task CollectActiveQueryFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: reads the hot table alone when the query_snapshots archive holds nothing at or after the window start. The read can run twice when
               an archive rebuild lands mid-read, so it returns the fact and it is added once, after a read has succeeded. */
            var data = new LocalDataService(_duckDb);
            var sessionScope = await data.SessionScopeAsync(context.ServerId);
            var activeQueries = await data.ReadWindowSkippingEmptyArchiveAsync(
                "query_snapshots", "collection_time", context.TimeRangeStart, ReadAsync, context.CancellationToken);
            if (activeQueries != null)
            {
                facts.Add(activeQueries);
            }

            async Task<Fact?> ReadAsync(string relation)
            {
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"
SELECT
    COUNT(*) AS total_snapshots,
    COUNT(CASE WHEN total_elapsed_time_ms > 30000 THEN 1 END) AS long_running_count,
    COUNT(CASE WHEN blocking_session_id > 0 THEN 1 END) AS blocked_count,
    MAX(total_elapsed_time_ms) AS max_elapsed_ms,
    COUNT(CASE WHEN dop > 1 THEN 1 END) AS parallel_count,
    MAX(dop) AS max_dop,
    COUNT(DISTINCT (/*SCOPE:*/, session_id)) FILTER (WHERE session_id IS NOT NULL) AS distinct_sessions,
    {FactCollectorHelpers.PageLatchUpDatabaseColumns}
FROM v_query_snapshots
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}";
            cmd.CommandText = sessionScope(cmd.CommandText.Replace("v_query_snapshots", relation, StringComparison.Ordinal));

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return null;

            var totalSnapshots = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            if (totalSnapshots == 0) return null;

            var longRunning = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var blocked = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var maxElapsed = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            var parallel = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var maxDop = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
            var distinctSessions = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));

            var activeFact = new Fact
            {
                Source = "queries",
                Key = "ACTIVE_QUERIES",
                Value = longRunning,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["total_snapshots"] = totalSnapshots,
                    ["long_running_count"] = longRunning,
                    ["blocked_count"] = blocked,
                    ["max_elapsed_ms"] = maxElapsed,
                    ["parallel_count"] = parallel,
                    ["max_dop"] = maxDop,
                    ["distinct_sessions"] = distinctSessions
                }
            };
            FactCollectorHelpers.AddPageLatchUpDatabases(activeFact.Metadata, reader, 7);
            return activeFact;
            }
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Collects running job facts: jobs currently running long vs historical averages, and (#3653) the
    /// name of the one furthest past its own history, carried on the fact's ObjectName.
    /// </summary>
    private async Task CollectRunningJobFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the running_jobs archive holds nothing at or after the window start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync(FactArchiveSpans.RunningJobs, context.TimeRangeStart, context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            /* #3653 (A9): the fifth column names the job. The four aggregates say how MANY jobs overran and
               by how much; they cannot say WHICH, so the story, the advice card and the persisted finding
               all read "1 Agent job running long" and sent the operator to the Running Jobs tab to learn the
               name. One name, chosen among the rows that were running long (the FILTER — a job merely
               present in the window is not the subject), by percent_of_average first because "running
               long" is defined against the job's OWN history and the furthest past its own average is the
               story's subject; current_duration_seconds breaks a tie the way the collector's own ORDER BY
               does; job_name last so two rows equal on both still yield the same answer on every pass — the
               composed advice is frozen into the finding's StoryText, and a pick that flipped between
               passes would rewrite the finding's text over an unchanged window. A job running long across
               several collection ticks appears in several rows; that is harmless for the name (the same
               name sorts first each time). The counts are #7883: distinct job RUNS (job id plus the run's
               start time), not rows, because one row lands per job per collection tick and the advice and
               the severity ramp both read the count as a number of jobs. ARRAY_AGG … FILTER … [1] rather than a second scan or a subquery:
               one round trip, one row, and the clause is the PostgreSQL twin's verbatim (DuckDB lists are
               1-based, FILTER and ordered aggregates are supported at the pinned 1.5.x). NULL when nothing
               ran long — the fact still emits (running_count > 0) and the advice keeps its unnamed sentence. */
            cmd.CommandText = @"
SELECT
    COUNT(DISTINCT COALESCE(job_id, job_name, '') || '|' || COALESCE(start_time::text, '')) AS running_count,
    COUNT(DISTINCT COALESCE(job_id, job_name, '') || '|' || COALESCE(start_time::text, '')) FILTER (WHERE is_running_long) AS running_long_count,
    MAX(percent_of_average) AS max_percent_of_avg,
    MAX(current_duration_seconds) AS max_duration_seconds,
    (ARRAY_AGG(job_name ORDER BY percent_of_average DESC NULLS LAST, current_duration_seconds DESC, job_name)
        FILTER (WHERE is_running_long))[1] AS worst_long_job_name
FROM v_running_jobs
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var runningCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            if (runningCount == 0) return;

            var runningLong = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var maxPctAvg = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2));
            var maxDuration = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            /* #3653: NULL (no row was running long) stays null — the composer's "present" test is
               IsNullOrEmpty, and an empty string would read as a job with no name. */
            var worstLongJobName = reader.IsDBNull(4) ? null : reader.GetString(4);

            facts.Add(new Fact
            {
                Source = "jobs",
                Key = "RUNNING_JOBS",
                Value = runningLong,
                ServerId = context.ServerId,
                /* #3653: the job's NAME rides in ObjectName — the string slot the object-scoped facts
                   use for what their source query selected — and never in Metadata, which is
                   Dictionary<string, double> by contract: every reader (scorer, advice, MCP, the finding
                   stores' JSON) treats a metadata value as a number, so an identifier there is either a
                   compile error or a NaN. The counts are of distinct job runs (#7883), the maxima are
                   over ALL rows in the window, and the name alone is scoped to the running-long rows. */
                ObjectName = worstLongJobName,
                Metadata = new Dictionary<string, double>
                {
                    ["running_count"] = runningCount,
                    ["running_long_count"] = runningLong,
                    ["max_percent_of_average"] = maxPctAvg,
                    ["max_duration_seconds"] = maxDuration
                }
            });
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Collects session stats: connection counts per application, total connections.
    /// </summary>
    private async Task CollectSessionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the session_stats archive holds nothing at or after the window start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync(FactArchiveSpans.SessionStats, context.TimeRangeStart, context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
WITH latest AS (
    SELECT program_name, connection_count, running_count, sleeping_count, dormant_count,
           ROW_NUMBER() OVER (PARTITION BY program_name ORDER BY collection_time DESC) AS rn
    FROM v_session_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
)
SELECT
    SUM(connection_count) AS total_connections,
    SUM(running_count) AS total_running,
    SUM(sleeping_count) AS total_sleeping,
    SUM(dormant_count) AS total_dormant,
    COUNT(*) AS distinct_apps,
    MAX(connection_count) AS max_app_connections
FROM latest WHERE rn = 1";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var totalConns = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            if (totalConns == 0) return;

            var totalRunning = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var totalSleeping = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var totalDormant = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            var distinctApps = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var maxAppConns = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));

            facts.Add(new Fact
            {
                Source = "sessions",
                Key = "SESSION_STATS",
                Value = totalConns,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["total_connections"] = totalConns,
                    ["total_running"] = totalRunning,
                    ["total_sleeping"] = totalSleeping,
                    ["total_dormant"] = totalDormant,
                    ["distinct_applications"] = distinctApps,
                    ["max_app_connections"] = maxAppConns
                }
            });
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

}
