/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#12103: which failure a per-database sweep classifies, without a store.</summary>
public sealed class PgCronFaultChoiceTests
{
    private static PostgresException NotCreatedHere() =>
        new("extension \"pg_cron\" is not created in this database", "ERROR", "ERROR", PostgresErrorCodes.UndefinedTable);

    private static PostgresException Refused() =>
        new("permission denied for schema cron", "ERROR", "ERROR", PostgresErrorCodes.InsufficientPrivilege);

    [Fact]
    public void ARefusedReadInTheCronDatabase_OutranksTheNotCreatedAnswerOfADatabaseEnumeratedBeforeIt()
    {
        var notCreated = NotCreatedHere();
        var refused = Refused();

        Assert.Same(refused, DarlingCollectorRunner.PreferSentStatementFailure(notCreated, refused));
        Assert.Same(refused, DarlingCollectorRunner.PreferSentStatementFailure(refused, notCreated));
        Assert.Same(notCreated, DarlingCollectorRunner.PreferSentStatementFailure(notCreated, NotCreatedHere()));
    }

    [Fact]
    public void ADatabaseWithoutPgCron_IsRecordedAsAMissingExtension_AndTheAdviceNamesTheOneDatabaseThatTakesIt()
    {
        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(NotCreatedHere(), "pg_cron_job_runs", "appdb");

        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Contains("CREATE EXTENSION pg_cron", explanation, StringComparison.Ordinal);
        Assert.Contains("cron.database_name", explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("in each database", explanation, StringComparison.Ordinal);
    }

    [Fact]
    public void TheRefusedRead_IsRecordedAsPermissions_NotAsAMissingExtension()
    {
        var chosen = DarlingCollectorRunner.PreferSentStatementFailure(NotCreatedHere(), Refused());
        var (status, text) = DarlingWorker.PostgresFaultOutcome((PostgresException)chosen, "pg_cron_job_runs", "postgres");
        Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        Assert.Contains(PgCronJobRunsCollector.GrantStatements, text, StringComparison.Ordinal);
        Assert.Contains(PgCronJobRunsCollector.PolicyStatements, text, StringComparison.Ordinal);
    }

    [Fact]
    public void ThePageForAFailedJob_NamesTheJobTheCountAndTheMessage_AtWarning()
    {
        var job = new PostgresCronFailureAlertInfo(7, "postgres", "nightly_purge", 2, new DateTime(2026, 12, 1, 3, 0, 0, DateTimeKind.Utc), "ERROR:  relation \"x\" does not exist");
        var finding = PostgresAlertEvaluator.EvaluateCronFailure(job);

        Assert.Equal(PostgresAlertEvaluator.CronJobFailedMetric, finding.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, finding.Severity);
        Assert.Equal("postgres job 7 (nightly_purge)", finding.Subject);
        Assert.Contains("2 failed run(s)", finding.ShortMessage, StringComparison.Ordinal);
        Assert.Contains("does not exist", finding.ShortMessage, StringComparison.Ordinal);
    }
}

/// <summary>#12103: the collector's statement on a hand-made cron schema, the read's empty answers and the alert's paging, on a real server.</summary>
[Collection("live-postgres")]
public sealed class PgCronJobLiveTests
{
    private const int ServerId = 912103;
    private const string ServerName = "pgcron-live";

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the pg_cron live tests.");
        return connectionString!;
    }

    private static async Task Exec(NpgsqlConnection connection, CancellationToken ct, string sql, params object?[] values) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, sql, values);

    /// <summary>A cron schema shaped like pg_cron 1.6: the two tables the collector reads, with the columns it names. The command column is there and holds a secret, which the query must not return.</summary>
    private static async Task MakeCronSchemaAsync(NpgsqlConnection connection, CancellationToken ct, bool named = true, bool active = true)
    {
        await Exec(connection, ct, "CREATE SCHEMA cron");
        await Exec(connection, ct, "CREATE TABLE cron.job (jobid bigint PRIMARY KEY, schedule text, command text, nodename text, nodeport int, database text, username text"
            + (active ? ", active boolean" : "") + (named ? ", jobname text" : "") + ")");
        await Exec(connection, ct, "CREATE TABLE cron.job_run_details (jobid bigint, runid bigint PRIMARY KEY, job_pid int, database text, username text, command text, status text, return_message text, start_time timestamptz, end_time timestamptz)");
    }

    private static async Task<List<PgCronJobRunsCollector.Row>> CollectAsync(NpgsqlConnection connection, CancellationToken ct, DateTime since, Version? version = null)
    {
        await using var command = new NpgsqlCommand(PgCronJobRunsCollector.BuildQueryText(version), connection);
        command.Parameters.AddWithValue("since", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(since, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgCronJobRunsCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task TheCollectorStatement_KeepsALongRunThatFinishesAfterALaterShortOne_AndNeverReadsTheCommand()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await MakeCronSchemaAsync(connection, ct);

        await Exec(connection, ct, "INSERT INTO cron.job VALUES (1, '* * * * *', 'SELECT secret_literal', 'localhost', 5432, 'appdb', 'app', true, 'nightly'), (2, '0 * * * *', 'SELECT 2', 'localhost', 5432, 'appdb', 'app', true, NULL)");
        /* Run 10 started first and is still running; run 11 started after it and finished, with a multi-line message whose second line holds a value. */
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (1, 10, 1, 'appdb', 'app', 'c', 'running', NULL, now() - interval '60 minutes', NULL)");
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (2, 11, 2, 'appdb', 'app', 'c', 'failed', 'ERROR:  bad input\nDETAIL:  value 4242 is wrong', now() - interval '30 minutes', now() - interval '29 minutes')");
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (2, 9, 3, 'appdb', 'app', 'c', 'succeeded', 'old', now() - interval '30 hours', now() - interval '30 hours')");

        var first = await CollectAsync(connection, ct, DateTime.UtcNow.AddHours(-24));

        Assert.Equal(2, first.FindAll(r => r.RunId is null).Count);
        var shortRun = Assert.Single(first, r => r.RunId == 11);
        Assert.Equal("failed", shortRun.Status);
        Assert.Equal("ERROR:  bad input", shortRun.ReturnMessage);
        Assert.DoesNotContain(first, r => r.RunId == 10 || r.RunId == 9);
        Assert.DoesNotContain(first, r => (r.ReturnMessage ?? "").Contains("4242", StringComparison.Ordinal) || (r.JobName ?? "").Contains("secret", StringComparison.Ordinal));
        Assert.All(first, r => Assert.NotEqual("SELECT secret_literal", r.Schedule));

        /* The mark is the newest stored end time. The long run now finishes, after the short one: it is still past the mark. */
        var mark = shortRun.EndTime!.Value;
        await Exec(connection, ct, "UPDATE cron.job_run_details SET status = 'failed', return_message = 'ERROR:  canceling statement due to statement timeout', end_time = now() - interval '1 minute' WHERE runid = 10");
        var second = await CollectAsync(connection, ct, mark);

        var longRun = Assert.Single(second, r => r.RunId == 10);
        Assert.Equal("failed", longRun.Status);
        Assert.DoesNotContain(second, r => r.RunId == 11);
    }

    /// <summary>#12780: the first run of a server has no stored mark. Its query goes through the provider that binds the parameters, as the collector sends it.</summary>
    [Fact]
    public async Task TheFirstRun_WithNoStoredMark_ReadsTheLastDaysRuns()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await MakeCronSchemaAsync(connection, ct);
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (1, 1, 1, 'appdb', 'app', 'c', 'succeeded', 'old', now() - interval '30 hours', now() - interval '30 hours')");
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (1, 2, 1, 'appdb', 'app', 'c', 'succeeded', 'new', now() - interval '2 hours', now() - interval '2 hours')");

        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName, CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        Assert.Null(context.Watermark);
        await using var command = PostgresTargetProvider.Instance.CreateCommand(PgCronJobRunsCollector.Instance.BuildQuery(context), connection, 30);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await PgCronJobRunsCollector.Instance.ReadAsync(reader, context, ct);

        Assert.Equal(2, Assert.Single(rows).RunId);
    }

    [Fact]
    public async Task TheCollectorStatement_CutsAMessageToItsFirstLine_AndTwoHundredCharacters_AndRunsOnAnOlderPgCron()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await MakeCronSchemaAsync(connection, ct);
        await Exec(connection, ct, "INSERT INTO cron.job VALUES (1, '* * * * *', 'c', 'localhost', 5432, 'appdb', 'app', true, 'long_message')");
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (1, 1, 1, 'appdb', 'app', 'c', 'failed', repeat('x', 500), now() - interval '2 minutes', now() - interval '1 minute')");

        var rows = await CollectAsync(connection, ct, DateTime.UtcNow.AddHours(-1));
        Assert.Equal(PgCronJobRunsCollector.ReturnMessageMaxChars, Assert.Single(rows, r => r.RunId == 1).ReturnMessage!.Length);

        /* pg_cron 1.2 has active (1.1) but no jobname and no job_run_details (both 1.3): the statement for it runs on a table without them. */
        await Exec(connection, ct, "DROP SCHEMA cron CASCADE");
        await MakeCronSchemaAsync(connection, ct, named: false);
        await Exec(connection, ct, "INSERT INTO cron.job VALUES (1, '* * * * *', 'c', 'localhost', 5432, 'appdb', 'app', true)");
        await Exec(connection, ct, "DROP TABLE cron.job_run_details");
        var old = await CollectAsync(connection, ct, DateTime.UtcNow.AddHours(-1), new Version(1, 2));
        var job = Assert.Single(old);
        Assert.Null(job.JobName);
        Assert.True(job.Active);
        Assert.Null(job.RunId);

        /* pg_cron 1.3 (pg_cron--1.2--1.3.sql) has job_run_details and jobname: a 1.3 target gets run rows. 1.0 has neither jobname nor active. */
        await Exec(connection, ct, "DROP SCHEMA cron CASCADE");
        await MakeCronSchemaAsync(connection, ct);
        await Exec(connection, ct, "INSERT INTO cron.job VALUES (1, '* * * * *', 'c', 'localhost', 5432, 'appdb', 'app', true, 'nightly')");
        await Exec(connection, ct, "INSERT INTO cron.job_run_details VALUES (1, 1, 1, 'appdb', 'app', 'c', 'failed', 'boom', now() - interval '2 minutes', now() - interval '1 minute')");
        var v13 = await CollectAsync(connection, ct, DateTime.UtcNow.AddHours(-1), new Version(1, 3));
        Assert.Equal("failed", Assert.Single(v13, r => r.RunId == 1).Status);
        Assert.Equal("nightly", v13[0].JobName ?? v13[1].JobName);

        await Exec(connection, ct, "DROP SCHEMA cron CASCADE");
        await MakeCronSchemaAsync(connection, ct, named: false, active: false);
        await Exec(connection, ct, "INSERT INTO cron.job VALUES (1, '* * * * *', 'c', 'localhost', 5432, 'appdb', 'app')");
        await Exec(connection, ct, "DROP TABLE cron.job_run_details");
        var v10 = Assert.Single(await CollectAsync(connection, ct, DateTime.UtcNow.AddHours(-1), new Version(1, 0)));
        Assert.Null(v10.Active);
    }

    [Fact]
    public async Task TheCollectorStatement_ReadsEveryRunTiedOnEndTimeAtTheCut_SoTheNextReadPastTheMarkLosesNone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await MakeCronSchemaAsync(connection, ct);
        await Exec(connection, ct, "INSERT INTO cron.job VALUES (1, '* * * * *', 'c', 'localhost', 5432, 'appdb', 'app', true, 'nightly')");
        /* Runs 1 and 2 end earlier. Runs 3, 4 and 5 end at the same instant, and the cap of 3 falls on the first of them. Run 6 ends later. */
        await Exec(connection, ct, "INSERT INTO cron.job_run_details SELECT 1, g, 1, 'appdb', 'app', 'c', 'failed', 'x', now() - interval '60 minutes', "
            + "now() - interval '50 minutes' + (least(g, 3) * interval '1 minute') + (CASE WHEN g = 6 THEN interval '10 minutes' ELSE interval '0' END) FROM generate_series(1, 6) AS g");

        var since = DateTime.UtcNow.AddHours(-24);
        var first = await CollectWithCapAsync(connection, ct, since, 3);
        var runs = first.FindAll(r => r.RunId is not null);
        Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, runs.ConvertAll(r => r.RunId!.Value).Order().ToArray());

        /* The mark is the newest end time stored. Nothing tied at the cut is left behind it. */
        var mark = runs.Max(r => r.EndTime!.Value);
        var second = await CollectWithCapAsync(connection, ct, mark, 3);
        Assert.Equal(new long[] { 6 }, second.FindAll(r => r.RunId is not null).ConvertAll(r => r.RunId!.Value).ToArray());
    }

    private static async Task<List<PgCronJobRunsCollector.Row>> CollectWithCapAsync(NpgsqlConnection connection, CancellationToken ct, DateTime since, int cap)
    {
        await using var command = new NpgsqlCommand(PgCronJobRunsCollector.BuildQueryText(null, cap), connection);
        command.Parameters.AddWithValue("since", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(since, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgCronJobRunsCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task ASweepOfAServerWithPgCronInOneDatabase_ReadsTheDatabaseTheSettingNames_AndNoOtherOne()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var name = (string)(await new NpgsqlCommand("SELECT current_database()", connection).ExecuteScalarAsync(ct))!;
        Assert.Null(await DarlingCollectorRunner.ReadPostgresSettingAsync(connection, PgCronJobRunsCollector.Instance.SingleDatabaseSetting!, 30, ct));

        /* pg_cron preloaded names its database in cron.database_name, readable from any database. The same database-level setting stands in for it here. */
        await Exec(connection, ct, $"ALTER DATABASE \"{name}\" SET cron.database_name = 'appdb'");
        await using var reconnected = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString);
        await reconnected.OpenAsync(ct);
        var named = await DarlingCollectorRunner.ReadPostgresSettingAsync(reconnected, PgCronJobRunsCollector.Instance.SingleDatabaseSetting!, 30, ct);
        Assert.Equal("appdb", named);

        var listed = new List<string> { "other1", "appdb", "other2" };
        Assert.Equal(new[] { "appdb" }, DarlingCollectorRunner.NarrowToSettingDatabase(listed, named));
        Assert.Empty(DarlingCollectorRunner.NarrowToSettingDatabase(listed, "APPDB"));
        /* No value (pg_cron not preloaded): one database answers, as the missing extension, instead of every database being connected to. */
        Assert.Equal(new[] { "other1" }, DarlingCollectorRunner.NarrowToSettingDatabase(listed, null));
    }

    [Fact]
    public async Task ALoginWithoutTheCronGrant_IsRefused_AndTheRefusalIsRecordedAsPermissions()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await MakeCronSchemaAsync(connection, ct);
        var role = "pgcron_nogrant_" + Guid.NewGuid().ToString("N")[..8];
        await Exec(connection, ct, $"CREATE ROLE {role} NOLOGIN");
        try
        {
            await Exec(connection, ct, $"GRANT pg_monitor TO {role}");
            await Exec(connection, ct, $"SET ROLE {role}");
            var refused = await Assert.ThrowsAsync<PostgresException>(() => CollectAsync(connection, ct, DateTime.UtcNow.AddHours(-1)));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, refused.SqlState);

            var (status, _) = DarlingWorker.PostgresFaultOutcome(refused, "pg_cron_job_runs", "postgres");
            Assert.Equal(CollectorRuntimePrecondition.DegradedStatus, status);
        }
        finally
        {
            await Exec(connection, ct, "RESET ROLE");
            await Exec(connection, ct, $"DROP ROLE {role}");
        }
    }

    private static async Task<(List<PgCronJobRunsCollector.Row> Rows, string? Note)> CollectAsRoleAsync(NpgsqlConnection connection, string? role, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = ServerId, ServerName = ServerName, CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator(), Target = new CollectorTargetInfo(),
        };
        await Exec(connection, ct, role is null ? "RESET ROLE" : $"SET ROLE {role}");
        try
        {
            await using var command = new NpgsqlCommand(PgCronJobRunsCollector.BuildQueryText(null), connection);
            command.Parameters.AddWithValue("since", NpgsqlTypes.NpgsqlDbType.Timestamp, Naive(DateTime.UtcNow.AddHours(-1)));
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = await PgCronJobRunsCollector.Instance.ReadAsync(reader, context, ct);
            return (rows, DarlingCollectorRunner.WithCronJobsHiddenNote(new CollectorRunResult(rows.Count, 0, 0, context.Measurements)).Note);
        }
        finally
        {
            await Exec(connection, ct, "RESET ROLE");
        }
    }

    /// <summary>#13217: pg_cron's own policy shows a login its own jobs alone, and the two policies the note names show it every one.</summary>
    [Fact]
    public async Task ALoginThatRowSecurityLimits_StoresWhatItSees_AndTheReadSaysJobsMayBeHidden_UntilThePoliciesExist()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var ownedScratch = scratch;
        await using var ownedConnection = connection;
        await MakeCronSchemaAsync(connection, ct);
        foreach (var table in new[] { "job", "job_run_details" })
        {
            await Exec(connection, ct, $"ALTER TABLE cron.{table} ENABLE ROW LEVEL SECURITY");
            await Exec(connection, ct, $"CREATE POLICY cron_{table}_policy ON cron.{table} USING (username = CURRENT_USER)");
        }

        await Exec(connection, ct, "INSERT INTO cron.job (jobid, schedule, command, database, username, active) VALUES (1, '* * * * *', 'SELECT 1', 'appdb', 'someone_else', true)");
        await Exec(connection, ct, "INSERT INTO cron.job_run_details (jobid, runid, username, status, start_time, end_time) VALUES (1, 10, 'someone_else', 'failed', now() - interval '2 minutes', now() - interval '1 minute')");

        var role = "pgcron_rls_" + Guid.NewGuid().ToString("N")[..8];
        await Exec(connection, ct, $"CREATE ROLE {role} NOLOGIN");
        try
        {
            await Exec(connection, ct, PgCronJobRunsCollector.GrantStatements.Replace("<the monitoring login>", role, StringComparison.Ordinal));
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await CensusAsync(connection, ct, "installed");

            var limited = await CollectAsRoleAsync(connection, role, ct);
            Assert.Empty(limited.Rows);
            Assert.NotNull(limited.Note);
            await LogAsync(connection, ct, CollectorRuntimePrecondition.CollectorSuccessStatus, limited.Note);
            var nothingStored = await DarlingMcpPgCronTools.GetPgCronJobs(source, ServerName, cancellationToken: ct);
            Assert.Equal("precondition", DarlingMcpTestData.StatusOf(nothingStored));
            Assert.Contains("CREATE POLICY", nothingStored, StringComparison.Ordinal);

            /* A job of its own is stored, and the reply still says others may be hidden. */
            await Exec(connection, ct, $"INSERT INTO cron.job (jobid, schedule, command, database, username, active) VALUES (2, '* * * * *', 'SELECT 1', 'appdb', '{role}', true)");
            var own = await CollectAsRoleAsync(connection, role, ct);
            Assert.Equal(2, Assert.Single(own.Rows).JobId);
            Assert.NotNull(own.Note);
            await StoreAsync(scratch.ConnectionString, own.Rows, DateTime.UtcNow.AddMinutes(-1), ct);
            Assert.True(await JobsHiddenNoteAsync(source, ct));

            /* A newer run that failed stored nothing, so the list and its note stay (#13391). */
            await LogAsync(connection, ct, "ERROR", "boom-42");
            Assert.True(await JobsHiddenNoteAsync(source, ct));

            /* A policy on one table alone still leaves the runs hidden. */
            var policies = PgCronJobRunsCollector.PolicyStatements.Replace("<the monitoring login>", role, StringComparison.Ordinal).Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            Assert.Equal(2, policies.Length);
            await Exec(connection, ct, policies[0]);
            Assert.NotNull((await CollectAsRoleAsync(connection, role, ct)).Note);

            await Exec(connection, ct, policies[1]);
            var whole = await CollectAsRoleAsync(connection, role, ct);
            Assert.Equal(new long?[] { null, null, 10 }, whole.Rows.Select(r => r.RunId).Order());
            Assert.Null(whole.Note);
            await Exec(connection, ct, "DELETE FROM collection_log");
            await LogAsync(connection, ct, CollectorRuntimePrecondition.CollectorSuccessStatus, whole.Note);
            Assert.False(await JobsHiddenNoteAsync(source, ct));

            /* The scratch login is a superuser, which row security does not limit. */
            var superuser = await CollectAsRoleAsync(connection, null, ct);
            Assert.Equal(3, superuser.Rows.Count);
            Assert.Null(superuser.Note);
        }
        finally
        {
            await Exec(connection, ct, "RESET ROLE");
            await Exec(connection, ct, $"DROP OWNED BY {role}");
            await Exec(connection, ct, $"DROP ROLE {role}");
        }
    }

    private static async Task<bool> JobsHiddenNoteAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        using var reply = System.Text.Json.JsonDocument.Parse(await DarlingMcpPgCronTools.GetPgCronJobs(source, ServerName, cancellationToken: ct));
        Assert.NotEqual(0, reply.RootElement.GetProperty("jobs").GetArrayLength());
        return reply.RootElement.TryGetProperty("jobs_hidden_note", out var note) && note.ValueKind == System.Text.Json.JsonValueKind.String;
    }

    private static async Task<string> ReadAsync(NpgsqlConnection connection, string scratchConnectionString, CancellationToken ct, Func<Task>? seed = null, string? asOf = null)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        if (seed is not null)
        {
            await seed();
        }

        await using var source = NpgsqlDataSource.Create(scratchConnectionString);
        return await DarlingMcpPgCronTools.GetPgCronJobs(source, ServerName, as_of: asOf, cancellationToken: ct);
    }

    private static async Task CensusAsync(NpgsqlConnection connection, CancellationToken ct, string state, int daysAgo = 0) =>
        await Exec(connection, ct,
            "INSERT INTO pg_extension_availability (collection_id, collection_time, server_id, server_name, database_name, extension_name, state, is_monitoring_relevant) VALUES ($1, $2, $3, $4, 'postgres', 'pg_cron', $5, TRUE)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-daysAgo).AddMinutes(-5)), ServerId, ServerName, state);

    private static async Task LogAsync(NpgsqlConnection connection, CancellationToken ct, string status, string? message = null, int daysAgo = 0) =>
        await Exec(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, error_message) VALUES ($1, $2, $3, 'pg_cron_job_runs', $4, $5, $6)",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-daysAgo).AddMinutes(-1)), status, message);

    [Fact]
    public async Task OnGoogle_TheMissingExtensionAnswer_NamesTheDatabaseFlag_NotThePreloadSettingGoogleOwns()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var json = await ReadAsync(connection, scratch.ConnectionString, ct, async () =>
        {
            await CensusAsync(connection, ct, "available");
            await Exec(connection, ct, "UPDATE servers SET engine_kind = $1 WHERE server_id = $2", MonitoredEngineKind.AlloyDbPostgres, ServerId);
        });
        Assert.Equal("precondition", DarlingMcpTestData.StatusOf(json));
        Assert.Contains("alloydb.enable_pg_cron", json, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_preload_libraries", json, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheRead_AnswersPreconditionWithoutPgCron_PreconditionOnARefusedRead_AndEmptyWithPgCronAndNoRuns()
    {
        var ct = TestContext.Current.CancellationToken;

        await using (var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct))
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            var json = await ReadAsync(connection, scratch.ConnectionString, ct, () => CensusAsync(connection, ct, "available"));
            Assert.Equal("precondition", DarlingMcpTestData.StatusOf(json));
            Assert.Contains("pg_cron is not installed", json, StringComparison.Ordinal);
            Assert.Contains("CREATE EXTENSION pg_cron", json, StringComparison.Ordinal);
            Assert.Contains("cron.database_name", json, StringComparison.Ordinal);
        }

        /* The extension list is read once a day, so after CREATE EXTENSION it can still say "available" while the read is refused. */
        foreach (var listed in new[] { "installed", "available" })
        {
            await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            var json = await ReadAsync(connection, scratch.ConnectionString, ct, async () =>
            {
                await CensusAsync(connection, ct, listed);
                await LogAsync(connection, ct, CollectorRuntimePrecondition.DegradedStatus);
            });
            Assert.Equal("precondition", DarlingMcpTestData.StatusOf(json));
            Assert.Contains("GRANT USAGE ON SCHEMA cron", json, StringComparison.Ordinal);
            Assert.Contains("GRANT SELECT ON cron.job, cron.job_run_details", json, StringComparison.Ordinal);
        }

        await using (var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct))
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            var json = await ReadAsync(connection, scratch.ConnectionString, ct, async () =>
            {
                await CensusAsync(connection, ct, "installed");
                await LogAsync(connection, ct, CollectorRuntimePrecondition.CollectorSuccessStatus);
            });
            Assert.Equal("empty", DarlingMcpTestData.StatusOf(json));
        }

        /* #13447: over a past range the same causes are told in the past, with no statement to run. */
        foreach (var (listed, status, note, says) in new (string, string?, string?, string)[]
        {
            ("installed", CollectorRuntimePrecondition.DegradedStatus, null, "In this range the pg_cron_job_runs collector could not read its source"),
            ("available", null, null, "At the end of this range pg_cron was not installed"),
            ("installed", CollectorRuntimePrecondition.CollectorSuccessStatus, PgCronJobRunsCollector.JobsHiddenMeasurement + "=1", "Jobs of other logins may have been hidden in this range"),
        })
        {
            await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            var json = await ReadAsync(connection, scratch.ConnectionString, ct, async () =>
            {
                await Exec(connection, ct, "UPDATE servers SET created_date = $1 WHERE server_id = $2", DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)), ServerId);
                await CensusAsync(connection, ct, listed, daysAgo: 3);
                if (status is not null)
                {
                    await LogAsync(connection, ct, status, note, daysAgo: 3);
                }
            }, DateTime.UtcNow.AddDays(-3).AddMinutes(5).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture));
            Assert.Equal("precondition", DarlingMcpTestData.StatusOf(json));
            Assert.Contains(says, json, StringComparison.Ordinal);
            Assert.True(System.Text.Json.JsonDocument.Parse(json).RootElement.GetProperty("hints").GetProperty("past_range").GetBoolean(), json);
            Assert.DoesNotContain("GRANT ", json, StringComparison.Ordinal);
            Assert.DoesNotContain("CREATE ", json, StringComparison.Ordinal);
        }

        /* #12780: a collector whose runs fail is named as the reason, not "registered a moment ago". */
        await using (var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct))
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            var json = await ReadAsync(connection, scratch.ConnectionString, ct, async () =>
            {
                await CensusAsync(connection, ct, "installed");
                await LogAsync(connection, ct, "ERROR");
            });
            Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(json));
            Assert.Contains("get_collection_log", json, StringComparison.Ordinal);
            Assert.DoesNotContain("a moment ago", json, StringComparison.Ordinal);
        }
    }

    private sealed class Sweeper
    {
        public required DarlingWorker Worker { get; init; }
        public required Func<Task> Sweep { get; init; }
    }

    private static Sweeper Start(NpgsqlDataSource source, CapturingWebhookEndpoint endpoint, bool failedJobEnabled, CancellationToken ct)
    {
        var config = new DarlingConfig();
        config.Webhooks.GenericUrl = endpoint.Url;
        config.Alerts.FailedJobEnabled = failedJobEnabled;
        var settings = new DarlingAlertSettings(config);
        var history = new PgAlertHistoryStore(source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);
        var webhooks = new WebhookAlertService(settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
        var deliverer = new DarlingAlertDeliverer(settings, history, webhooks, NullLogger.Instance);
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = source,
        };
        var flags = BindingFlags.NonPublic | BindingFlags.Instance;
        typeof(DarlingWorker).GetField("_alertDeliverer", flags)!.SetValue(worker, deliverer);
        var runtime = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Host=unused",
            Target = new CollectorTargetInfo(),
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var snapshot = new AlertServerSnapshot(ServerId.ToString(CultureInfo.InvariantCulture), ServerName, true, null, null, false, false, null) { ServerId = ServerId };
        var evaluate = typeof(DarlingWorker).GetMethod("EvaluatePostgresAlertsAsync", flags)!;
        return new Sweeper { Worker = worker, Sweep = () => (Task)evaluate.Invoke(worker, new object[] { runtime, snapshot, config, ct })! };
    }

    private static async Task InsertFailureAsync(NpgsqlConnection connection, CancellationToken ct, long jobId, long runId, DateTime endUtc, string status = "failed") =>
        await Exec(connection, ct,
            "INSERT INTO pg_cron_job_runs (collection_id, collection_time, server_id, server_name, database_name, job_id, job_name, run_id, status, return_message, start_time, end_time) "
            + "VALUES ($1, $2, $3, $4, 'postgres', $5, $6, $7, $8, 'ERROR:  boom', $9, $10)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow), ServerId, ServerName, jobId, "job" + jobId, runId, status,
            DarlingMcpTestData.Naive(endUtc.AddMinutes(-1)), DarlingMcpTestData.Naive(endUtc));

    private static async Task<int> PagesAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var command = source.CreateCommand("SELECT count(*) FROM config_alert_log WHERE server_id = $1 AND metric_name = $2");
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(PostgresAlertEvaluator.CronJobFailedMetric);
        return (int)(long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static void CooldownsHavePassed(DarlingWorker worker)
    {
        var stamps = (ConcurrentDictionary<string, DateTime>)typeof(DarlingWorker)
            .GetField("_lastPostgresAlert", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(worker)!;
        foreach (var key in stamps.Keys)
        {
            stamps[key] = DateTime.UtcNow.AddHours(-2);
        }
    }

    [Fact]
    public async Task TheJobsRead_ReturnsTheNewestJobListWithItsRuns_WhenTheRunRowsAreBoundedByCollectionTime()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        await Exec(connection, ct,
            "INSERT INTO pg_cron_job_runs (collection_id, collection_time, server_id, server_name, database_name, job_id, job_name, schedule, job_database, job_username, active) "
            + "VALUES ($1, $2, $3, $4, 'postgres', 1, 'job1', '* * * * *', 'postgres', 'postgres', true)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now), ServerId, ServerName);
        await InsertFailureAsync(connection, ct, 1, 100, now.AddMinutes(-20));
        await InsertFailureAsync(connection, ct, 1, 101, now.AddMinutes(-10), status: "succeeded");

        var jobs = await DarlingPgCronJobReader.ReadJobsAsync(source, ServerId, now.AddHours(-1), now.AddMinutes(1), ct);

        var job = Assert.Single(jobs);
        Assert.True(job.InJobList);
        Assert.Equal(2, job.Runs);
        Assert.Equal(1, job.Failures);
    }

    private static readonly MethodInfo WriteBatchMethod = typeof(DarlingCollectorRunner)
        .GetMethod("WriteBatchAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

    /// <summary>One collection's rows through the runner's store write, the path that decides which job rows are stored (#12116).</summary>
    private static async Task<int> StoreAsync(string connectionString, List<PgCronJobRunsCollector.Row> rows, DateTime at, CancellationToken ct)
    {
        var deltas = new CollectorDeltaCalculator();
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        var runner = new DarlingCollectorRunner(dataSource, deltas);
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName },
            ConnectionString = "Server=" + ServerName,
            Target = new CollectorTargetInfo(),
            StorageName = ServerName,
            ServerId = ServerId,
        };
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName, CollectionTime = at, Deltas = deltas, Target = server.Target };
        var task = (Task)WriteBatchMethod.MakeGenericMethod(typeof(PgCronJobRunsCollector.Row)).Invoke(
            runner, new object?[] { connection, PgCronJobRunsCollector.Instance, rows, server, at, context, ct })!;
        await task;
        return (int)task.GetType().GetProperty("Result")!.GetValue(task)!;
    }

    private static PgCronJobRunsCollector.Row JobRow(long jobId, string? name, string schedule, bool? active = true) =>
        new("postgres", jobId, name, schedule, "appdb", "app", active, null, null, null, null, null);

    private static async Task<long> JobRowsAsync(NpgsqlConnection connection, long jobId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM pg_cron_job_runs WHERE server_id = $1 AND run_id IS NULL AND job_id = $2", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(jobId);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<(NpgsqlConnection Connection, ScratchPostgres Scratch)> OpenStoreAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return (connection, scratch);
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private static async Task<List<DarlingPgCronJobReader.PgCronJobRow>> ReadAtAsync(NpgsqlDataSource source, DateTime end, CancellationToken ct) =>
        await DarlingPgCronJobReader.ReadJobsAsync(source, ServerId, end.AddHours(-1), end, ct);

    [Fact]
    public async Task UnchangedJobs_StoreOneSnapshotUntilTheHourlyHeartbeat_AndAChangedDefinitionStoresTheWholeListAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        var t0 = Naive(DateTime.UtcNow.AddHours(-6));

        /* Job 3 has no name and no active flag (an old pg_cron): a NULL compares equal to a NULL, so it is not stored again at every run. */
        List<PgCronJobRunsCollector.Row> Jobs(string schedule1 = "*/5 * * * *") => new()
        {
            JobRow(1, "nightly", schedule1), JobRow(2, "hourly", "0 * * * *"), JobRow(3, null, "30 4 * * *", active: null),
        };

        for (var minute = 0; minute < 60; minute += 5)
        {
            var batch = Jobs();
            if (minute == 15)
            {
                batch.Add(new("postgres", 1, "nightly", "*/5 * * * *", "appdb", "app", true, 500, "failed", "ERROR:  boom", Naive(t0.AddMinutes(14)), Naive(t0.AddMinutes(15))));
            }

            await StoreAsync(scratch.ConnectionString, batch, t0.AddMinutes(minute), ct);
        }

        foreach (var jobId in new long[] { 1, 2, 3 })
        {
            Assert.Equal(1, await JobRowsAsync(connection, jobId, ct));
        }

        /* A run row is never held back by the comparison. */
        await using (var runs = new NpgsqlCommand("SELECT count(*) FROM pg_cron_job_runs WHERE server_id = $1 AND run_id = 500", connection))
        {
            runs.Parameters.AddWithValue(ServerId);
            Assert.Equal(1L, (long)(await runs.ExecuteScalarAsync(ct))!);
        }

        /* The heartbeat: the newest snapshot is an hour old, so the whole list is stored again. */
        await StoreAsync(scratch.ConnectionString, Jobs(), t0.AddMinutes(60), ct);
        foreach (var jobId in new long[] { 1, 2, 3 })
        {
            Assert.Equal(2, await JobRowsAsync(connection, jobId, ct));
        }

        /* A changed schedule stores the whole list, the jobs that did not change included. */
        await StoreAsync(scratch.ConnectionString, Jobs("0 3 * * *"), t0.AddMinutes(65), ct);
        foreach (var jobId in new long[] { 1, 2, 3 })
        {
            Assert.Equal(3, await JobRowsAsync(connection, jobId, ct));
        }
    }

    [Fact]
    public async Task ADroppedJob_IsListedBeforeTheNextStore_AndGoneAfterIt_AndAJobAddedLaterIsNotListedBeforeIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var t0 = Naive(DateTime.UtcNow.AddHours(-10));

        /* Jobs 1 and 2 at t0. Job 2 is dropped at minute 5, and job 3 is added at minute 180. */
        await StoreAsync(scratch.ConnectionString, new() { JobRow(1, "nightly", "0 3 * * *"), JobRow(2, "weekly", "0 5 * * 0") }, t0, ct);
        for (var minute = 5; minute <= 360; minute += 5)
        {
            var batch = new List<PgCronJobRunsCollector.Row> { JobRow(1, "nightly", "0 3 * * *") };
            if (minute >= 180)
            {
                batch.Add(JobRow(3, "late", "* * * * *"));
            }

            await StoreAsync(scratch.ConnectionString, batch, t0.AddMinutes(minute), ct);
        }

        /* Before the next store the dropped job is listed, and the job added later is not. */
        var before = await ReadAtAsync(source, t0.AddMinutes(4), ct);
        Assert.Equal(new long[] { 1, 2 }, before.Select(r => r.JobId).Order().ToArray());
        Assert.All(before, r => Assert.True(r.InJobList));

        /* From that store on the dropped job is gone, however long after. */
        Assert.Equal(new long[] { 1 }, (await ReadAtAsync(source, t0.AddMinutes(5), ct)).Select(r => r.JobId).ToArray());
        Assert.Equal(new long[] { 1 }, (await ReadAtAsync(source, t0.AddMinutes(170), ct)).Select(r => r.JobId).ToArray());

        /* The added job is listed from its store on. */
        Assert.Equal(new long[] { 1, 3 }, (await ReadAtAsync(source, t0.AddMinutes(181), ct)).Select(r => r.JobId).Order().ToArray());

        /* Stored: the t0 list, the list without job 2, the list with job 3, and the hourly heartbeats of the last. */
        Assert.Equal(1, await JobRowsAsync(connection, 2, ct));
    }

    [Fact]
    public async Task AReadLongAfterTheLastStore_AfterACollectionOutage_StillListsEveryJobAsInTheJobList()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var t0 = Naive(DateTime.UtcNow.AddHours(-9));

        /* Two hours of collections, one job with a finished run, then nothing: the target went down, a grant was revoked or the service stopped. */
        for (var minute = 0; minute <= 120; minute += 5)
        {
            var batch = new List<PgCronJobRunsCollector.Row> { JobRow(1, "nightly", "0 3 * * *"), JobRow(2, "weekly", "0 5 * * 0") };
            if (minute == 100)
            {
                batch.Add(new("postgres", 1, "nightly", "0 3 * * *", "appdb", "app", true, 700, "failed", "ERROR:  boom", Naive(t0.AddMinutes(99)), Naive(t0.AddMinutes(100))));
            }

            await StoreAsync(scratch.ConnectionString, batch, t0.AddMinutes(minute), ct);
        }

        /* A window ending five hours after the last store, and a window that holds the run. */
        var outage = await ReadAtAsync(source, t0.AddMinutes(120 + 300), ct);
        Assert.Equal(new long[] { 1, 2 }, outage.Select(r => r.JobId).Order().ToArray());
        Assert.All(outage, r => Assert.True(r.InJobList, $"job {r.JobId} in the list five hours after the last store"));

        var withRun = await DarlingPgCronJobReader.ReadJobsAsync(source, ServerId, t0.AddMinutes(90), t0.AddMinutes(120 + 300), ct);
        var job1 = Assert.Single(withRun, r => r.JobId == 1);
        Assert.True(job1.InJobList);
        Assert.Equal(1, job1.Failures);
    }

    [Fact]
    public async Task ACollectorFrequencyOverride_OfFortyFiveMinutes_NeverEmptiesTheJobList()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var t0 = Naive(DateTime.UtcNow.AddHours(-9));

        /* Collected every 45 minutes: the first run past the one-hour heartbeat stores the list, which makes the gap between stores 90 minutes. */
        var minutes = new List<int>();
        for (var minute = 0; minute <= 360; minute += 45)
        {
            minutes.Add(minute);
            await StoreAsync(scratch.ConnectionString, new() { JobRow(1, "nightly", "0 3 * * *"), JobRow(2, "weekly", "0 5 * * 0") }, t0.AddMinutes(minute), ct);
        }

        Assert.Equal(1 + 360 / 90, await JobRowsAsync(connection, 1, ct));
        foreach (var minute in minutes)
        {
            foreach (var at in new[] { minute, minute + 44 })
            {
                var jobs = await ReadAtAsync(source, t0.AddMinutes(at), ct);
                Assert.True(new long[] { 1, 2 }.SequenceEqual(jobs.Select(r => r.JobId).Order()), $"both jobs listed at minute {at}");
                Assert.All(jobs, r => Assert.True(r.InJobList, $"in the list at minute {at}"));
            }
        }
    }

    [Fact]
    public async Task AllJobsUnscheduled_StoresAnEmptySnapshot_SoTheReadListsNoJobAfterIt_AndStillListsThemBefore()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var t0 = Naive(DateTime.UtcNow.AddHours(-10));

        /* Two jobs for 25 minutes, then every job is unscheduled: the collector reads no job row and no run row, an empty batch. */
        for (var minute = 0; minute <= 20; minute += 5)
        {
            await StoreAsync(scratch.ConnectionString, new() { JobRow(1, "nightly", "0 3 * * *"), JobRow(2, "weekly", "0 5 * * 0") }, t0.AddMinutes(minute), ct);
        }

        for (var minute = 25; minute <= 100; minute += 5)
        {
            await StoreAsync(scratch.ConnectionString, new(), t0.AddMinutes(minute), ct);
        }

        Assert.Equal(new long[] { 1, 2 }, (await ReadAtAsync(source, t0.AddMinutes(24), ct)).Select(r => r.JobId).Order().ToArray());
        Assert.Empty(await ReadAtAsync(source, t0.AddMinutes(25), ct));
        Assert.Empty(await ReadAtAsync(source, t0.AddMinutes(90), ct));
        Assert.Empty(await ReadAtAsync(source, t0.AddMinutes(100 + 300), ct));

        /* One empty snapshot, then one at the hourly heartbeat, not one per run. */
        await using var markers = new NpgsqlCommand("SELECT count(*) FROM pg_cron_job_runs WHERE server_id = $1 AND job_id IS NULL AND run_id IS NULL AND collection_time >= $2", connection);
        markers.Parameters.AddWithValue(ServerId);
        markers.Parameters.AddWithValue(t0.AddMinutes(25));
        Assert.Equal(2L, (long)(await markers.ExecuteScalarAsync(ct))!);

        /* A job scheduled later is listed from its store on. */
        await StoreAsync(scratch.ConnectionString, new() { JobRow(3, "late", "* * * * *") }, t0.AddMinutes(105), ct);
        Assert.Equal(new long[] { 3 }, (await ReadAtAsync(source, t0.AddMinutes(106), ct)).Select(r => r.JobId).ToArray());
    }

    [Fact]
    public async Task AStoreWrittenBeforeTheMarker_KeepsItsJobList_UntilTheFirstMarkerIsWritten()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var t0 = Naive(DateTime.UtcNow.AddHours(-5));

        /* The previous design's rows: job rows at one collection_time and no marker. */
        foreach (var (jobId, name) in new[] { (1L, "nightly"), (2L, "weekly") })
        {
            await Exec(connection, ct,
                "INSERT INTO pg_cron_job_runs (collection_id, collection_time, server_id, server_name, database_name, job_id, job_name, schedule, job_database, job_username, active) "
                + "VALUES ($1, $2, $3, $4, 'postgres', $5, $6, '0 3 * * *', 'appdb', 'app', true)",
                CollectionIdGenerator.Next(), t0, ServerId, ServerName, jobId, name);
        }

        Assert.Equal(new long[] { 1, 2 }, (await ReadAtAsync(source, t0.AddMinutes(200), ct)).Select(r => r.JobId).Order().ToArray());

        /* The first collection after the upgrade finds no marker, stores the list with one, and the list is read from the marker on. */
        await StoreAsync(scratch.ConnectionString, new() { JobRow(1, "nightly", "0 3 * * *") }, t0.AddMinutes(210), ct);
        Assert.Equal(new long[] { 1 }, (await ReadAtAsync(source, t0.AddMinutes(211), ct)).Select(r => r.JobId).ToArray());
        Assert.Equal(new long[] { 1, 2 }, (await ReadAtAsync(source, t0.AddMinutes(209), ct)).Select(r => r.JobId).Order().ToArray());
    }

    [Fact]
    public async Task TheMarkerRow_IsNeverAJobOrARun_InTheJobList_TheRunList_TheFailureRead_OrTheToolCounts()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenStoreAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = Naive(DateTime.UtcNow);

        /* One job and one failed run, stored with the marker the gate adds. */
        await StoreAsync(scratch.ConnectionString, new()
        {
            JobRow(1, "nightly", "0 3 * * *"),
            new("postgres", 1, "nightly", "0 3 * * *", "appdb", "app", true, 500, "failed", "ERROR:  boom", now.AddMinutes(-31), now.AddMinutes(-30)),
        }, now.AddMinutes(-20), ct);
        await using (var markers = new NpgsqlCommand("SELECT count(*) FROM pg_cron_job_runs WHERE server_id = $1 AND job_id IS NULL AND run_id IS NULL", connection))
        {
            markers.Parameters.AddWithValue(ServerId);
            Assert.Equal(1L, (long)(await markers.ExecuteScalarAsync(ct))!);
        }

        var jobs = await DarlingPgCronJobReader.ReadJobsAsync(source, ServerId, now.AddHours(-1), now, ct);
        var job = Assert.Single(jobs);
        Assert.Equal(1, job.JobId);
        Assert.Equal(1, job.Runs);
        Assert.Equal(1, job.Failures);

        var failures = await DarlingPgCronJobReader.ReadFailuresAsync(source, ServerId, now.AddHours(-1), now, 30, ct);
        Assert.Equal(1, Assert.Single(failures).JobId);

        var json = await DarlingMcpPgCronTools.GetPgCronJobs(source, ServerName, cancellationToken: ct);
        using var doc = System.Text.Json.JsonDocument.Parse(json);
        var summary = doc.RootElement.GetProperty("summary");
        Assert.Equal(1, summary.GetProperty("jobs").GetInt32());
        Assert.Equal(1, summary.GetProperty("runs").GetInt32());
        Assert.Equal(1, summary.GetProperty("failed_runs").GetInt32());
        Assert.Equal(0, summary.GetProperty("unscheduled_jobs_with_runs").GetInt32());
        Assert.Equal(1, doc.RootElement.GetProperty("jobs_returned").GetInt32());
    }

    [Fact]
    public async Task AFailedRun_PagesOnce_NotAtEveryCooldownExpiry_AndAgainForALaterFailureOrAnotherJob_ButNotForASuccess()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var endpoint = new CapturingWebhookEndpoint();

        var now = DateTime.UtcNow;
        await InsertFailureAsync(connection, ct, 1, 100, now.AddMinutes(-20));
        await InsertFailureAsync(connection, ct, 3, 300, now.AddMinutes(-15), status: "succeeded");
        var sweeper = Start(source, endpoint, failedJobEnabled: true, ct);

        await sweeper.Sweep();
        Assert.Equal(1, await PagesAsync(source, ct));

        /* Two more sweeps past the cooldown, the collector having stored nothing new: the same failed run comes back and is not paged again. */
        CooldownsHavePassed(sweeper.Worker);
        await sweeper.Sweep();
        CooldownsHavePassed(sweeper.Worker);
        await sweeper.Sweep();
        Assert.Equal(1, await PagesAsync(source, ct));

        /* A later failed run of the same job pages again, and a failed run of another job pages on its own. */
        await InsertFailureAsync(connection, ct, 1, 101, now.AddMinutes(-5));
        await InsertFailureAsync(connection, ct, 2, 200, now.AddMinutes(-4));
        CooldownsHavePassed(sweeper.Worker);
        await sweeper.Sweep();
        Assert.Equal(3, await PagesAsync(source, ct));
    }

    [Fact]
    public async Task WithTheFailedJobAlertOff_AFailedRunPagesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var endpoint = new CapturingWebhookEndpoint();

        await InsertFailureAsync(connection, ct, 1, 100, DateTime.UtcNow.AddMinutes(-20));
        await Start(source, endpoint, failedJobEnabled: false, ct).Sweep();
        Assert.Equal(0, await PagesAsync(source, ct));
    }
}
