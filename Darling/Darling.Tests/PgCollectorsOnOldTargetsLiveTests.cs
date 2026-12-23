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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6985: every PostgreSQL collector, run end to end against a REAL old server. #6206 (six collectors failing on every run
/// on PostgreSQL 10 and 12) and #6836 (<c>Column 'wal_records' is null</c> on the same servers) both reached a release
/// because no test ever used an old server as the monitored target: the other live classes monitor the bundled
/// PostgreSQL 18, <c>PgOldVersionReadPathLiveTests</c> claims an old major against it, and #6210 only ran the query text by
/// hand.
/// <para>For each target variable (<c>DARLING_TEST_PG_TARGET_&lt;major&gt;</c>, started by
/// <c>start-test-pg.ps1 -Mode StartTargets</c>) the test connects the way the service does
/// (<see cref="DarlingServerConnector.ConnectPostgresAsync(MonitoredServer, string, Microsoft.Extensions.Logging.ILogger?, CancellationToken)"/>,
/// so the target carries the real <c>server_version_num</c> and extension version), then walks
/// <see cref="CollectorCatalog.All"/> AT RUN TIME: every PostgreSQL definition that applies to that target goes through
/// <see cref="DarlingCollectorRunner.RunAsync{TRow}"/> twice (the query, <c>ReadAsync</c>, the delta calculator, then
/// <c>WritePayload</c> through the store's COPY into the migrated throwaway store, which is <c>DARLING_TEST_PG</c>). A new
/// collector therefore runs by default and stays out only with a row in <see cref="Excluded"/>. The second pass follows a
/// write to the target, so the delta path sees rows.</para>
/// <para>The class FAILS rather than skips when <c>DARLING_TEST_PG_TARGETS_REQUIRED</c> is set and an expected target variable is
/// missing: a skipped live class reads as a pass. Only the dedicated CI job (pr.yml and nightly.yml, <c>pg-old-targets</c>) sets it.
/// <c>CI</c> alone is not the trigger: the ordinary test legs also run every class, start no old targets, and must skip here.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PgCollectorsOnOldTargetsLiveTests(ITestOutputHelper output)
{
    /// <summary>The majors CI starts as targets. A major added to <c>start-test-pg.ps1 -Majors</c> is added here too.</summary>
    public static IEnumerable<TheoryDataRow<int>> ExpectedMajors() => new[] { 10, 13, 14, 16, 17, 18, 19 }.Select(major => new TheoryDataRow<int>(major));

    /// <summary>
    /// Collectors that do not run against a target started by <c>start-test-pg.ps1</c>, each with the reason. A collector
    /// missing from here AND from the catalog's engine gate runs; one listed here must still name a catalog definition
    /// (<see cref="ExclusionsNameCatalogDefinitions"/>).
    /// </summary>
    private static readonly Dictionary<string, string> Excluded = new(StringComparer.Ordinal)
    {
        ["pg_schema_changes"] = "it runs through DarlingPgSchemaCapture and not the collector runner, so its ReadAsync throws (#12809). TheSchemaChangePass_ListsEachChangeOnce_OnARealOldTarget runs it.",
        ["pg_log_events"] = "measured on run 41160666108, every major: throws 'this service has no log-hash key (#4004)', a service setting the test does not load, and the target has no logging_collector. The log readers are covered live on the 5542-5550 clusters.",
        ["pg_deadlocks"] = "measured on run 41160666108, every major: PgLoggingCollectorOffException, logging_collector is off on the target (the precondition the product reports). Covered live on the 5542-5550 clusters.",
        ["pg_plan_capture"] = "measured on run 41160666108, every major: PgLoggingCollectorOffException, logging_collector is off on the target. Covered live on 5542/5544.",
        ["pg_kernel_stats"] = "reads pg_stat_kcache, which the EDB zip does not carry: the runner raises the #6888 precondition (42P01, extension not created) on every major. Measured on run 41158907025.",
        ["pg_cron_job_runs"] = "reads pg_cron, which the EDB zip does not carry and which needs shared_preload_libraries: the runner raises the #6888 precondition (42P01, extension not created) on every major, which the host records as EXTENSION_MISSING. The read and the recorded outcome are covered in PgCronJobTests.",
        ["pg_host_stats"] = "reads the system_stats extension, which the EDB zip does not carry: the runner raises the #6888 precondition (42883, extension not created) on every major. The statement itself is run against stand-in functions in PgHostStatsCollectorLiveTests.",
        ["pg_predicate_stats"] = "reads pg_qualstats, which the EDB zip does not carry: the runner raises the #6888 precondition (42P01, extension not created) on every major. Measured on run 41158907025.",
    };

    /// <summary>
    /// True when <paramref name="major"/> must have a target. <c>DARLING_TEST_PG_TARGETS_REQUIRED</c> makes every expected major
    /// required, except the ones <c>DARLING_TEST_PG_TARGETS_OPTIONAL</c> names (a comma list such as <c>18,19</c>). The PR leg
    /// names the newest majors there so its wall time does not grow; the nightly leg names none and runs all of them (#9132).
    /// </summary>
    internal static bool IsTargetRequired(string? requiredSetting, string? optionalSetting, int major)
    {
        if (string.IsNullOrEmpty(requiredSetting))
        {
            return false;
        }

        var optional = (optionalSetting ?? string.Empty)
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(entry => int.TryParse(entry, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var value) ? value : -1);
        return !optional.Contains(major);
    }

    [Theory]
    [InlineData("1", null, 17, true)]
    [InlineData("1", "", 19, true)]
    [InlineData("1", "18,19", 19, false)]
    [InlineData("1", "18, 19", 18, false)]
    [InlineData("1", "18,19", 17, true)]
    [InlineData(null, null, 17, false)]
    [InlineData("", "18", 17, false)]
    public void IsTargetRequired_RequiresEveryMajorExceptTheOptionalOnes(string? required, string? optional, int major, bool expected)
    {
        Assert.Equal(expected, IsTargetRequired(required, optional, major));
    }

    [Fact]
    public void ExclusionsNameCatalogDefinitions()
    {
        foreach (var name in Excluded.Keys)
        {
            var definition = CollectorCatalog.Find(name);
            Assert.True(definition is { TargetEngine: CollectorTargetEngine.PostgreSql },
                $"Excluded names '{name}', which is not a PostgreSQL definition in CollectorCatalog.All; remove the row or fix the name.");
        }
    }

    [Theory]
    [MemberData(nameof(ExpectedMajors))]
    public async Task EveryApplicableCollector_ReadsAndStoresRowsFromARealOldTarget(int major)
    {
        var variable = $"DARLING_TEST_PG_TARGET_{major}";
        var targetConnectionString = Environment.GetEnvironmentVariable(variable);
        var storeConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(targetConnectionString) && IsTargetRequired(Environment.GetEnvironmentVariable("DARLING_TEST_PG_TARGETS_REQUIRED"), Environment.GetEnvironmentVariable("DARLING_TEST_PG_TARGETS_OPTIONAL"), major))
        {
            Assert.Fail($"{variable} is not set but DARLING_TEST_PG_TARGETS_REQUIRED is: the old-target clusters were not started, so no collector ran against PostgreSQL {major}. Run start-test-pg.ps1 -Mode StartTargets -Majors {major}.");
        }

        Assert.SkipWhen(string.IsNullOrEmpty(targetConnectionString), $"Set {variable} (start-test-pg.ps1 -Mode StartTargets) to run the collectors against a real PostgreSQL {major}.");
        Assert.SkipWhen(string.IsNullOrEmpty(storeConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the old-target collector test.");

        var ct = TestContext.Current.CancellationToken;
        var storeBuilder = new NpgsqlConnectionStringBuilder(storeConnectionString!) { SearchPath = PgSchemaGenerator.SearchPath };
        await using (var migrate = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(storeBuilder.ConnectionString) { Pooling = false }.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var target = new NpgsqlConnectionStringBuilder(targetConnectionString!);
        var serverId = -Random.Shared.Next(1_000_000, int.MaxValue);
        var config = new MonitoredServer
        {
            Name = $"pm6985-pg{major}-" + Guid.NewGuid().ToString("N")[..8],
            Host = target.Host ?? "127.0.0.1",
            Port = target.Port,
            Database = target.Database ?? "postgres",
            Engine = "postgres",
            Auth = "sql",
            Username = target.Username ?? "darling",
            EncryptMode = "Optional",
            StoredServerId = serverId,
        };

        var bodySucceeded = false;
        await using var store = NpgsqlDataSource.Create(storeBuilder.ConnectionString);
        try
        {
            var runtime = await DarlingServerConnector.ConnectPostgresAsync(
                config, MonitoredServerConnection.BuildConnectionString(config, target.Password ?? "unused"), NullLogger.Instance, ct);
            Assert.Equal(major, runtime.Target.PostgresMajorVersion);
            Assert.Equal(major, runtime.Target.PostgresVersionNum / 10000);

            var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), NullLogger<DarlingCollectorRunner>.Instance);
            var definitions = CollectorCatalog.All.Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql).ToList();
            var ran = new List<string>();
            var gatedOff = new List<string>();
            var failures = new List<string>();

            foreach (var pass in new[] { 1, 2 })
            {
                if (pass == 2)
                {
                    // A change on the target between the passes, so the delta calculator has two real snapshots to difference.
                    await using var work = NpgsqlDataSource.Create(target.ConnectionString);
                    await using var command = work.CreateCommand("UPDATE target_workload SET payload = payload || 'y' WHERE id <= 50; SELECT count(*) FROM target_workload");
                    await command.ExecuteNonQueryAsync(ct);
                }

                foreach (var definition in definitions)
                {
                    if (Excluded.ContainsKey(definition.Name))
                    {
                        continue;
                    }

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
                        await RunOneAsync(runner, definition, runtime, ct);
                        if (pass == 1)
                        {
                            ran.Add(definition.Name);
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        failures.Add($"pass {pass}: {definition.Name}: {ex.GetType().Name}: {ex.Message}");
                    }
                }
            }

            output.WriteLine($"PostgreSQL {major} (server_version_num {runtime.Target.PostgresVersionNum}): ran {ran.Count} collectors: {string.Join(", ", ran)}");
            output.WriteLine($"  the catalog's own gate turned off {gatedOff.Count}: {string.Join(", ", gatedOff)}");
            output.WriteLine($"  excluded {Excluded.Count}: {string.Join(", ", Excluded.Keys)}");

            Assert.True(failures.Count == 0, $"{failures.Count} collector run(s) threw against PostgreSQL {major}:{Environment.NewLine}{string.Join(Environment.NewLine, failures)}");
            Assert.True(ran.Count > 0, $"no PostgreSQL collector applied to the PostgreSQL {major} target, so nothing was tested");

            /* #12816: all nine security checks are stored, on the oldest supported major too. */
            await using (var checks = store.CreateCommand($"SELECT count(DISTINCT check_name) FROM collect.pg_security_checks WHERE server_id = {serverId}"))
            {
                Assert.Equal(9L, (long)(await checks.ExecuteScalarAsync(ct))!);
            }
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(storeBuilder.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                foreach (var table in CollectorCatalog.All
                    .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql).Select(d => d.TargetTable).Distinct())
                {
                    await using var delete = new NpgsqlCommand($"DELETE FROM collect.{table} WHERE server_id = {serverId}", cleanup);
                    await delete.ExecuteNonQueryAsync(cleanupCt);
                }
            });
        }
    }

    /// <summary>
    /// #12284: the subscription collector stores PostgreSQL 19's sequence synchronization error count in <c>sync_seq_error_count</c>: a count (0 for a subscription that never
    /// errored) on 19 and later, NULL below it, where the column does not exist, so a blank is never a zero. A disabled subscription with no publisher is made on the
    /// target and removed after, and the row travels through the real runner into a migrated store. The class's own catalog run above has no subscription to store.
    /// </summary>
    [Theory]
    [MemberData(nameof(ExpectedMajors))]
    public async Task TheSubscriptionCollector_StoresTheSequenceSyncErrorCount_OnNineteen_AndNullBelow(int major)
    {
        var variable = $"DARLING_TEST_PG_TARGET_{major}";
        var targetConnectionString = Environment.GetEnvironmentVariable(variable);
        var storeConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(targetConnectionString), $"Set {variable} (start-test-pg.ps1 -Mode StartTargets) to run the subscription collector against a real PostgreSQL {major}.");
        Assert.SkipWhen(string.IsNullOrEmpty(storeConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the old-target collector test.");

        var ct = TestContext.Current.CancellationToken;
        var storeBuilder = new NpgsqlConnectionStringBuilder(storeConnectionString!) { SearchPath = PgSchemaGenerator.SearchPath };
        await using (var migrate = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(storeBuilder.ConnectionString) { Pooling = false }.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var target = new NpgsqlConnectionStringBuilder(targetConnectionString!);
        var serverId = -Random.Shared.Next(1_000_000, int.MaxValue);
        var subscription = "sub_12284_" + Guid.NewGuid().ToString("N")[..8];
        var config = new MonitoredServer
        {
            Name = $"pm12284-pg{major}-" + Guid.NewGuid().ToString("N")[..8],
            Host = target.Host ?? "127.0.0.1",
            Port = target.Port,
            Database = target.Database ?? "postgres",
            Engine = "postgres",
            Auth = "sql",
            Username = target.Username ?? "darling",
            EncryptMode = "Optional",
            StoredServerId = serverId,
        };

        var bodySucceeded = false;
        await using var store = NpgsqlDataSource.Create(storeBuilder.ConnectionString);
        await using var targetSource = NpgsqlDataSource.Create(target.ConnectionString);
        try
        {
            await using (var create = targetSource.CreateCommand(
                $"CREATE SUBSCRIPTION {subscription} CONNECTION 'host=127.0.0.1 port=1 dbname=none' PUBLICATION pub_12284 WITH (connect = false, enabled = false, create_slot = false, slot_name = NONE)"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            var runtime = await DarlingServerConnector.ConnectPostgresAsync(
                config, MonitoredServerConnection.BuildConnectionString(config, target.Password ?? "unused"), NullLogger.Instance, ct);
            Assert.Equal(major, runtime.Target.PostgresMajorVersion);

            var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), NullLogger<DarlingCollectorRunner>.Instance);
            await RunOneAsync(runner, PgSubscriptionStatsCollector.Instance, runtime, ct);

            await using var read = store.CreateCommand(
                "SELECT sync_seq_error_count, sync_error_count FROM collect.pg_subscription_stats WHERE server_id = $1 AND subscription_name = $2");
            read.Parameters.AddWithValue(serverId);
            read.Parameters.AddWithValue(subscription);
            await using var reader = await read.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), $"no pg_subscription_stats row was stored for the subscription on PostgreSQL {major}");

            if (major >= 19)
            {
                Assert.False(reader.IsDBNull(0), "PostgreSQL 19 and later has sync_seq_error_count, so the stored value is a count, not NULL");
                Assert.Equal(0L, reader.GetInt64(0));
            }
            else
            {
                Assert.True(reader.IsDBNull(0), $"PostgreSQL {major} has no sequence synchronization worker, so the stored value is NULL, never zero");
            }

            bodySucceeded = true;
        }
        finally
        {
            await using (var drop = targetSource.CreateCommand($"DROP SUBSCRIPTION IF EXISTS {subscription}"))
            {
                await drop.ExecuteNonQueryAsync(CancellationToken.None);
            }

            await LiveStoreCleanup.RunAsync(storeBuilder.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var delete = new NpgsqlCommand($"DELETE FROM collect.pg_subscription_stats WHERE server_id = {serverId}", cleanup);
                await delete.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>#12809: the schema catalog reads are not collector definitions, so they run here by hand, hashes and every kind's definitions.</summary>
    [Theory]
    [MemberData(nameof(ExpectedMajors))]
    public async Task TheSchemaCatalogReads_RunOnARealOldTarget(int major)
    {
        var variable = $"DARLING_TEST_PG_TARGET_{major}";
        var targetConnectionString = Environment.GetEnvironmentVariable(variable);
        Assert.SkipWhen(string.IsNullOrEmpty(targetConnectionString), $"Set {variable} (start-test-pg.ps1 -Mode StartTargets) to run the schema reads against a real PostgreSQL {major}.");

        var ct = TestContext.Current.CancellationToken;
        await using var connection = await PgSchemaReads.OpenAsync(targetConnectionString!, ct);
        var objects = await PgSchemaReads.ReadAsync(connection, PgSchemaCatalogSql.DatabaseHashes(major), null, ct);
        var server = await PgSchemaReads.ReadAsync(connection, PgSchemaCatalogSql.ServerHashes(major), null, ct);
        Assert.NotEmpty(objects);
        Assert.NotEmpty(server);

        foreach (var kind in PgSchemaReads.DatabaseKinds)
        {
            await PgSchemaReads.ReadAsync(connection, PgSchemaCatalogSql.DatabaseDefinitions(major, kind), [0L], ct);
        }

        Assert.Equal(objects.Count, (await PgSchemaReads.DefinitionsAsync(connection, major, objects, server: false, ct)).Count);
        Assert.Equal(server.Count, (await PgSchemaReads.DefinitionsAsync(connection, major, server, server: true, ct)).Count);
    }

    /// <summary>
    /// #12809: the schema change pass against the old server: a quiet baseline, one change of each easy kind, then the same view and
    /// SQL-body function sent again behind another statement, which moves the parse positions stored up to PostgreSQL 16.
    /// </summary>
    [Theory]
    [MemberData(nameof(ExpectedMajors))]
    public async Task TheSchemaChangePass_ListsEachChangeOnce_OnARealOldTarget(int major)
    {
        var variable = $"DARLING_TEST_PG_TARGET_{major}";
        var targetConnectionString = Environment.GetEnvironmentVariable(variable);
        var storeConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(targetConnectionString) && IsTargetRequired(Environment.GetEnvironmentVariable("DARLING_TEST_PG_TARGETS_REQUIRED"), Environment.GetEnvironmentVariable("DARLING_TEST_PG_TARGETS_OPTIONAL"), major))
        {
            Assert.Fail($"{variable} is not set but DARLING_TEST_PG_TARGETS_REQUIRED is: the schema change pass did not run against PostgreSQL {major}.");
        }

        Assert.SkipWhen(string.IsNullOrEmpty(targetConnectionString), $"Set {variable} (start-test-pg.ps1 -Mode StartTargets) to run the schema change pass against a real PostgreSQL {major}.");
        Assert.SkipWhen(string.IsNullOrEmpty(storeConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the old-target schema pass test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(storeConnectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var target = new NpgsqlConnectionStringBuilder(targetConnectionString!) { Pooling = false };
        var database = "schema_old_" + Guid.NewGuid().ToString("N")[..10];
        var inDatabase = new NpgsqlConnectionStringBuilder(target.ConnectionString) { Database = database }.ConnectionString;
        var config = new MonitoredServer
        {
            Name = $"pm12809-pg{major}-" + Guid.NewGuid().ToString("N")[..8],
            Host = target.Host ?? "127.0.0.1",
            Port = target.Port,
            Database = target.Database ?? "postgres",
            Engine = "postgres",
            Auth = "sql",
            Username = target.Username ?? "darling",
            EncryptMode = "Optional",
            StoredServerId = -Random.Shared.Next(1_000_000, int.MaxValue),
        };

        await using var admin = await PgSchemaReads.OpenAsync(target.ConnectionString, ct);
        await PgSchemaReads.ExecuteAsync(admin, "CREATE DATABASE " + database, ct);
        try
        {
            /* The SQL body uses the RETURN form: Npgsql splits a command at every semicolon, one inside BEGIN ATOMIC too. */
            var replaced = new List<string> { "CREATE OR REPLACE VIEW public.v AS SELECT id FROM public.t WHERE id > 0" };
            if (major >= 14)
            {
                replaced.Add("CREATE OR REPLACE FUNCTION public.f() RETURNS bigint LANGUAGE sql RETURN (SELECT count(*) FROM public.t WHERE id > 0)");
            }

            await using (var seed = await PgSchemaReads.OpenAsync(inDatabase, ct))
            {
                await PgSchemaReads.ExecuteAsync(seed, "CREATE TABLE public.t (id integer); CREATE FUNCTION public.on_t() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'", ct);
            }

            var runtime = await DarlingServerConnector.ConnectPostgresAsync(
                config, MonitoredServerConnection.BuildConnectionString(config, target.Password ?? "unused"), NullLogger.Instance, ct);
            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), databaseScope: (_, _) => [database]);

            async Task<List<string>> PassAsync()
            {
                var result = await DarlingPgSchemaCapture.RunAsync(runner, runtime, ct);
                Assert.Null(result.Note);
                await using var command = store.CreateCommand(
                    "SELECT change_kind || ' ' || object_name FROM collect.pg_schema_changes WHERE database_name = $1 ORDER BY change_kind, object_name");
                command.Parameters.AddWithValue(database);
                var rows = new List<string>();
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    rows.Add(reader.GetString(0));
                }

                return rows;
            }

            Assert.Empty(await PassAsync());

            await using (var change = await PgSchemaReads.OpenAsync(inDatabase, ct))
            {
                await PgSchemaReads.ExecuteAsync(change, "ALTER TABLE public.t ADD COLUMN extra text; CREATE INDEX t_ix ON public.t (id)", ct);
                foreach (var statement in replaced)
                {
                    await PgSchemaReads.ExecuteAsync(change, statement, ct);
                }

                if (major < 14)
                {
                    await PgSchemaReads.ExecuteAsync(change, "CREATE FUNCTION public.f() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM public.t'", ct);
                }

                await PgSchemaReads.ExecuteAsync(change, "CREATE TRIGGER trg BEFORE INSERT ON public.t FOR EACH ROW EXECUTE PROCEDURE public.on_t()", ct);
            }

            var changes = await PassAsync();
            Assert.Equal(new[] { "altered t", "created f()", "created t_ix", "created trg", "created v" }, changes);

            await using (var again = await PgSchemaReads.OpenAsync(inDatabase, ct))
            {
                /* One EXECUTE string holds several statements, so each one starts further in, which moves its parse positions. */
                await PgSchemaReads.ExecuteAsync(again, $"DO $do$ BEGIN EXECUTE $sql$SELECT 1; {string.Join("; ", replaced)}$sql$; END $do$", ct);
            }

            Assert.Equal(changes, await PassAsync());
        }
        finally
        {
            await ScratchPostgres.QuiesceTimescaleJobsAsync(target.ConnectionString, database);
            await PgSchemaReads.ExecuteAsync(admin, $"SELECT pg_catalog.pg_terminate_backend(pid) FROM pg_catalog.pg_stat_activity WHERE datname = '{database}'", CancellationToken.None);
            await PgSchemaReads.ExecuteAsync(admin, "DROP DATABASE IF EXISTS " + database, CancellationToken.None);
        }
    }

    /// <summary>The runner's generic entry point, reached from a non-generic catalog entry through the definition's row type.</summary>
    private static async Task RunOneAsync(DarlingCollectorRunner runner, ICollectorSchemaInfo definition, ServerRuntime runtime, CancellationToken ct)
    {
        var rowType = definition.GetType().GetInterfaces()
            .Single(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(ICollectorDefinition<>))
            .GetGenericArguments()[0];
        var run = typeof(DarlingCollectorRunner).GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(m => m.Name == nameof(DarlingCollectorRunner.RunAsync) && m.IsGenericMethodDefinition)
            .MakeGenericMethod(rowType);
        try
        {
            await (Task)run.Invoke(runner, new object[] { definition, runtime, ct })!;
        }
        catch (TargetInvocationException ex) when (ex.InnerException is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(ex.InnerException).Throw();
        }
    }
}
