/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14079: every SQL Server collector of <see cref="CollectorCatalog.All"/>, through the worker's own dispatch entry against a real SQL
/// Server as the monitoring login. A new collector runs here by default. A note or a logged failure needs a row in <see cref="Expected"/>.
/// </summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
[Collection("schema-xe-live-sql")]
[Trait("LiveSql", "leg")]
public sealed class SqlServerCollectorsLiveSqlTests(ITestOutputHelper output)
{
    private const string SkipMessage =
        "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) and DARLING_TEST_PG to run every SQL Server collector; DARLING_TEST_SQL_READONLY=1 skips it.";

    /// <summary>
    /// Notes and log entries that are right on a server the leg runs on: the collector, the start of the text and the reason. Any other one
    /// fails the test, because a collector whose second statement fails ends as a success and says so only there.
    /// </summary>
    private static readonly (string Collector, string Start, string Reason)[] Expected =
    [
        ("ssrs_execution_log", EnumeratedCollectorDriver.EmptyEnumerationMessage,
            "a container has no report server database. SsrsExecutionLogLiveSqlTests builds one and reads its log"),
    ];

    /// <summary>Keeps what a run logs about a failure: Warning and above, and a lower entry that carries an exception or says "failed".</summary>
    private sealed class FailureLog : ILogger<DarlingCollectorRunner>
    {
        private readonly List<string> _entries = [];

        public List<string> Take()
        {
            lock (_entries)
            {
                var taken = _entries.ToList();
                _entries.Clear();
                return taken;
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var text = formatter(state, exception);
            if (logLevel >= LogLevel.Warning || exception is not null || text.Contains("failed", StringComparison.OrdinalIgnoreCase))
            {
                lock (_entries)
                {
                    _entries.Add($"{text}{(exception is null ? string.Empty : $" ({exception.GetType().Name}: {exception.Message})")}");
                }
            }
        }
    }

    private static MonitoredServer? Server()
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        return new MonitoredServer
        {
            Name = "all-collectors-" + Guid.NewGuid().ToString("N")[..8],
            Host = host,
            Auth = string.IsNullOrEmpty(user) ? "integrated" : "sql",
            Username = user,
            Password = string.IsNullOrEmpty(user) ? null : "env:DARLING_TEST_SQL_PASSWORD",
            TrustServerCertificate = true,
        };
    }

    /// <summary>The scaffolding connection: the admin pair when it is set, else the main pair.</summary>
    private static async Task<SqlConnection> OpenAdminAsync(ServerRuntime runtime, CancellationToken ct)
    {
        var builder = new SqlConnectionStringBuilder(runtime.ConnectionString) { Pooling = false };
        if (Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER") is { Length: > 0 } admin)
        {
            builder.UserID = admin;
            builder.Password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD") ?? string.Empty;
        }

        var connection = new SqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task<object?> AdminAsync(SqlConnection admin, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new SqlCommand(sql, admin) { CommandTimeout = 60 };
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        return await command.ExecuteScalarAsync(ct);
    }

    [Fact]
    public void ExpectedNotes_NameASqlServerDefinition_AndGiveAReason()
    {
        foreach (var (collector, start, reason) in Expected)
        {
            Assert.True(CollectorCatalog.Find(collector) is { TargetEngine: CollectorTargetEngine.SqlServer },
                $"Expected names '{collector}', which is not a SQL Server definition in CollectorCatalog.All; remove the row or fix the name.");
            Assert.False(string.IsNullOrWhiteSpace(start) || string.IsNullOrWhiteSpace(reason), $"Expected gives no text or no reason for '{collector}'.");
        }
    }

    [Fact]
    public async Task EveryApplicableCollector_RunsTwice_AsTheMonitoringLogin()
    {
        var config = Server();
        var storeConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(config is null || string.IsNullOrEmpty(storeConnection), SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        var log = new FailureLog();
        var runtime = await DarlingServerConnector.ConnectAsync(config!, log, ct);
        await using var admin = await OpenAdminAsync(runtime, ct);
        var database = (string?)await AdminAsync(
            admin, "SELECT TOP (1) name FROM sys.databases WHERE database_id > 4 AND state = 0 AND is_read_only = 0 AND is_query_store_on = 1 ORDER BY database_id;", ct);
        Assert.SkipWhen(database is null, "The server has no user database with Query Store on, so the per-database collectors would read nothing.");
        var procedure = "pm14079_" + Guid.NewGuid().ToString("N")[..10];

        await using var scratch = await ScratchPostgres.CreateAsync(storeConnection!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        /* agent_permission_snapshots sends no statement on a server with no marked identity. */
        await using (var mark = store.CreateCommand("INSERT INTO config.agent_identities (server_id, principal_name, kind, marked_by) VALUES ($1, $2, 'login', 'test')"))
        {
            mark.Parameters.AddWithValue(runtime.ServerId);
            mark.Parameters.AddWithValue(config!.Username ?? "sa");
            await mark.ExecuteNonQueryAsync(ct);
        }

        /* procedure_stats asks for a module's date only while a deploy follow-up waits on it. */
        await using (var watch = store.CreateCommand("""
INSERT INTO config.investigation_requests (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, expires_at, state, follow_up_condition)
VALUES (gen_random_uuid(), 1, $1, 'test', 'query_performance', 'test', now(), now(), now(), now() + interval '1 day', 'reported', $2)
"""))
        {
            watch.Parameters.AddWithValue(runtime.ServerId);
            watch.Parameters.AddWithValue($"module:{database}.dbo.{procedure}");
            await watch.ExecuteNonQueryAsync(ct);
        }

        var installId = Guid.NewGuid().ToString("N")[..8];
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), log,
            installId: () => installId, collectorEnabled: (_, _) => true);

        const string SessionNames = "SELECT ISNULL(STUFF((SELECT N'|' + name FROM sys.server_event_sessions FOR XML PATH(N'')), 1, 1, N''), N'');";
        var sessionsBefore = ((string)(await AdminAsync(admin, SessionNames, ct))!).Split('|');
        var quoted = DarlingXeSessionCleanup.BracketQuote(database!);
        try
        {
            await AdminAsync(admin, $"USE {quoted}; EXEC(N'CREATE PROCEDURE dbo.{procedure} AS SELECT COUNT_BIG(*) AS c FROM sys.all_columns AS a JOIN sys.all_objects AS o ON o.object_id = a.object_id;'); USE master;", ct);
            var workload = $"USE {quoted}; EXEC dbo.{procedure}; EXEC dbo.{procedure}; EXEC sys.sp_query_store_flush_db; USE master;";
            await AdminAsync(admin, workload, ct);

            /* The sessions the capture collectors read, made the way a connect makes them. */
            await DarlingXeSessions.EnsureAllAsync(runtime, runner, log, ct);
            await DarlingXeSessions.ReconcileLongQueryCompletionsAsync(
                runtime, runner, enabled: true, LongQueryTracePass.CreateOnly, [], [], createFailureWarned: false, log, ct);

            var ran = new List<string>();
            var gatedOff = new List<string>();
            var failures = new List<string>();
            var counts = new Dictionary<string, long>(StringComparer.Ordinal);
            void Judge(string collector, string pass, IEnumerable<string> texts)
            {
                foreach (var text in texts)
                {
                    var expected = Expected.Any(e => e.Collector == collector && text.StartsWith(e.Start, StringComparison.Ordinal));
                    output.WriteLine($"  {(expected ? "expected" : "NOT EXPECTED")}: {collector}: {text}");
                    if (!expected)
                    {
                        failures.Add($"{pass}: {collector}: {text}");
                    }
                }
            }

            Judge("connect and sessions", "before the passes", log.Take());
            foreach (var pass in new[] { 1, 2 })
            {
                if (pass == 2)
                {
                    await AdminAsync(admin, workload, ct);
                }

                foreach (var definition in CollectorCatalog.All.Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer))
                {
                    if (!CollectorCatalog.AppliesTo(definition, runtime.Target))
                    {
                        if (pass == 1)
                        {
                            gatedOff.Add(definition.Name);
                        }

                        continue;
                    }

                    try
                    {
                        var result = await DarlingWorker.DispatchForTests(definition.Name, runner, runtime, ct);
                        output.WriteLine($"pass {pass}: {definition.Name}: {result.Rows} row(s), abandoned {result.Abandoned}, host note [{result.HostNote}], note [{result.Note}], fetches [{result.FetchPhases}]");
                        if (pass == 1)
                        {
                            ran.Add(definition.Name);
                        }

                        foreach (var measured in result.Measurements)
                        {
                            counts[$"{definition.Name} {measured.Label}"] = counts.GetValueOrDefault($"{definition.Name} {measured.Label}") + measured.Value;
                        }

                        string[] notes = [.. result.Abandoned ? ["the run was abandoned"] : Array.Empty<string>(), .. result.HostNote is { } note ? [note] : Array.Empty<string>()];
                        Judge(definition.Name, $"pass {pass}", notes);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        failures.Add($"pass {pass}: {definition.Name}: {ex.GetType().Name}: {ex.Message}");
                    }

                    Judge(definition.Name, $"pass {pass}", log.Take());
                }
            }

            output.WriteLine($"SQL Server {runtime.Target.SqlMajorVersion}: ran {ran.Count}: {string.Join(", ", ran)}");
            output.WriteLine($"  the catalog's own gate turned off {gatedOff.Count}: {string.Join(", ", gatedOff)}");

            /* The second statements of these collectors had rows to work on, so a silent failure in one of them had a chance to show. */
            foreach (var (what, sql) in new[]
            {
                ("a Query Store plan", "SELECT count(*) FROM collect.query_store_plan_map WHERE server_id = $1"),
                ("a Query Store text", "SELECT count(*) FROM collect.query_store_text WHERE server_id = $1"),
                ("a module's modify_date", "SELECT count(*) FROM collect.procedure_stats WHERE server_id = $1 AND module_modify_date IS NOT NULL"),
            })
            {
                await using var command = store.CreateCommand(sql);
                command.Parameters.AddWithValue(runtime.ServerId);
                counts[what] = (long)(await command.ExecuteScalarAsync(ct))!;
            }

            string[] second = ["query_stats texts_read", "query_stats plans_rendered", "procedure_stats plans_rendered", "a Query Store plan", "a Query Store text", "a module's modify_date"];
            output.WriteLine($"  second statements: {string.Join(", ", second.Select(what => $"{what} {counts.GetValueOrDefault(what)}"))}");

            Assert.True(failures.Count == 0,
                $"{failures.Count} collector run(s) failed against SQL Server {runtime.Target.SqlMajorVersion}:{Environment.NewLine}{string.Join(Environment.NewLine, failures)}");
            Assert.NotEmpty(ran);
            Assert.All(second, what => Assert.True(counts.GetValueOrDefault(what) > 0, $"No run stored {what}, so that statement was not tested."));
        }
        finally
        {
            var sessionsAfter = ((string)(await AdminAsync(admin, SessionNames, CancellationToken.None))!).Split('|');
            await AdminAsync(admin, $"USE {quoted}; DROP PROCEDURE IF EXISTS dbo.{procedure}; USE master;", CancellationToken.None);
            var own = DarlingXeSessionCleanup.NamesToDrop(installId);
            foreach (var name in sessionsAfter.Except(sessionsBefore).Where(own.Contains))
            {
                await AdminAsync(admin, $"DROP EVENT SESSION {DarlingXeSessionCleanup.BracketQuote(name)} ON SERVER;", CancellationToken.None);
            }
        }
    }

    /// <summary>
    /// Two open jobs in msdb's own tables, so no SQL Server Agent has to run: one with two successful runs of 90 and 150 seconds (a failed
    /// run and a step row beside them do not count), one that never finished a run. The first started 600 seconds ago.
    /// </summary>
    private const string SeedJobs = """
SET NOCOUNT, XACT_ABORT ON;
DECLARE @added integer = NULL, @session integer, @a uniqueidentifier, @b uniqueidentifier, @today integer = CONVERT(integer, CONVERT(varchar(8), GETDATE(), 112));
BEGIN TRANSACTION;
IF NOT EXISTS (SELECT 1 FROM msdb.dbo.syssessions)
BEGIN
    INSERT msdb.dbo.syssessions (agent_start_date) VALUES (DATEADD(DAY, -1, GETDATE()));
    SET @added = SCOPE_IDENTITY();
END;
SELECT TOP (1) @session = session_id FROM msdb.dbo.syssessions ORDER BY agent_start_date DESC;
EXEC msdb.dbo.sp_add_job @job_name = @with_history, @job_id = @a OUTPUT;
EXEC msdb.dbo.sp_add_job @job_name = @without_history, @enabled = 0, @job_id = @b OUTPUT;
DELETE msdb.dbo.sysjobactivity WHERE job_id IN (@a, @b);
INSERT msdb.dbo.sysjobactivity (session_id, job_id, start_execution_date)
VALUES (@session, @a, DATEADD(SECOND, -600, GETDATE())), (@session, @b, DATEADD(SECOND, -60, GETDATE()));
INSERT msdb.dbo.sysjobhistory (job_id, step_id, step_name, sql_message_id, sql_severity, message, run_status, run_date, run_time, run_duration,
    operator_id_emailed, operator_id_netsent, operator_id_paged, retries_attempted, server)
SELECT @a, v.step_id, N'(seeded)', 0, 0, N'', v.run_status, @today, 0, v.run_duration, 0, 0, 0, 0, @@SERVERNAME
FROM (VALUES (0, 1, 130), (0, 1, 230), (0, 0, 10000), (1, 1, 20000)) AS v (step_id, run_status, run_duration);
COMMIT;
SELECT @added;
""";

    private const string RemoveJobs = """
SET NOCOUNT ON;
DECLARE @id uniqueidentifier;
WHILE 1 = 1
BEGIN
    SET @id = NULL;
    SELECT TOP (1) @id = job_id FROM msdb.dbo.sysjobs WHERE name IN (@with_history, @without_history);
    IF @id IS NULL BREAK;
    DELETE msdb.dbo.sysjobactivity WHERE job_id = @id;
    DELETE msdb.dbo.sysjobhistory WHERE job_id = @id;
    EXEC msdb.dbo.sp_delete_job @job_id = @id;
END;
DELETE msdb.dbo.syssessions WHERE session_id = @added;
""";

    [Fact]
    public async Task RunningJobs_StoresTheOpenJobs_WithTheirDurationAndHistory()
    {
        var config = Server();
        var storeConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(config is null || string.IsNullOrEmpty(storeConnection), SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        var runtime = await DarlingServerConnector.ConnectAsync(config!, NullLogger.Instance, ct);
        await using var scratch = await ScratchPostgres.CreateAsync(storeConnection!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var admin = await OpenAdminAsync(runtime, ct);
        var suffix = Guid.NewGuid().ToString("N")[..10];
        (string Name, object Value) withHistory = ("@with_history", "pm14079 with history " + suffix);
        (string Name, object Value) withoutHistory = ("@without_history", "pm14079 without history " + suffix);
        object? addedSession = null;
        try
        {
            addedSession = await AdminAsync(admin, SeedJobs, ct, withHistory, withoutHistory);
            async Task<(DateTime Start, long Seconds)> OnTheServerAsync((string Name, object Value) job)
            {
                await using var command = new SqlCommand(
                    "SELECT a.start_execution_date, DATEDIFF(SECOND, a.start_execution_date, GETDATE()) FROM msdb.dbo.sysjobactivity AS a JOIN msdb.dbo.sysjobs AS j ON j.job_id = a.job_id WHERE j.name = @name;", admin);
                command.Parameters.AddWithValue("@name", job.Value);
                await using var reader = await command.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                return (reader.GetDateTime(0), reader.GetInt32(1));
            }

            /* The server's own duration before and after the run holds the collector's between them. */
            var before = (With: await OnTheServerAsync(withHistory), Without: await OnTheServerAsync(withoutHistory));
            var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), NullLogger<DarlingCollectorRunner>.Instance);
            await runner.RunAsync(RunningJobsCollector.Instance, runtime, ct);

            async Task<(bool Enabled, DateTime Start, long Duration, long Average, long P95, long Runs, bool Long, decimal? Percent)> StoredAsync((string Name, object Value) job)
            {
                await using var command = store.CreateCommand(
                    "SELECT job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average FROM collect.running_jobs WHERE server_id = $1 AND job_name = $2");
                command.Parameters.AddWithValue(runtime.ServerId);
                command.Parameters.AddWithValue(job.Value);
                await using var reader = await command.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct), $"running_jobs stored no row for '{job.Value}'");
                var row = (reader.GetBoolean(0), reader.GetDateTime(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetBoolean(6),
                    reader.IsDBNull(7) ? (decimal?)null : reader.GetDecimal(7));
                Assert.False(await reader.ReadAsync(ct), $"running_jobs stored more than one row for '{job.Value}'");
                return row;
            }

            var stored = await StoredAsync(withHistory);
            var server = await OnTheServerAsync(withHistory);
            Assert.True(stored.Enabled);
            Assert.Equal(server.Start, stored.Start);
            Assert.InRange(stored.Duration, before.With.Seconds, server.Seconds);
            Assert.Equal((120L, 147L, 2L), (stored.Average, stored.P95, stored.Runs));
            Assert.True(stored.Long);
            Assert.Equal(Math.Round(stored.Duration * 100m / 120, 1, MidpointRounding.AwayFromZero), stored.Percent);

            stored = await StoredAsync(withoutHistory);
            server = await OnTheServerAsync(withoutHistory);
            Assert.False(stored.Enabled);
            Assert.Equal(server.Start, stored.Start);
            Assert.InRange(stored.Duration, before.Without.Seconds, server.Seconds);
            Assert.Equal((0L, 0L, 0L), (stored.Average, stored.P95, stored.Runs));
            Assert.False(stored.Long);
            Assert.Null(stored.Percent);
        }
        finally
        {
            await AdminAsync(admin, RemoveJobs, CancellationToken.None, withHistory, withoutHistory, ("@added", addedSession ?? DBNull.Value));
        }
    }
}
