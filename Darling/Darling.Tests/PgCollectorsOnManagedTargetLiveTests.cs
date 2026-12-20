/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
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
/// #12271: every PostgreSQL collector, run end to end against a MANAGED target (Aurora PostgreSQL writer and reader, or
/// RDS PostgreSQL) that <c>Darling/tools/managed-pg/managed-pg-kit.ps1</c> creates and deletes. The sibling of
/// <see cref="PgCollectorsOnOldTargetsLiveTests"/>, which needs a local cluster it owns (a superuser, a
/// <c>target_workload</c> table, no TLS). A managed target has none of that: the login is the RDS master user (not a
/// superuser), TLS is required, and the RDS CA is not in the stock trust store, so the target connects the way an operator
/// registers one (<c>EncryptMode</c> Mandatory with <c>TrustServerCertificate</c>, which is SSL Mode Require).
/// <para>Each collector that applies to the target runs twice through <see cref="DarlingCollectorRunner.RunAsync{TRow}"/>
/// into the migrated store (<c>DARLING_TEST_PG</c>). Its outcome is one of: rows landed, a not-available status the product
/// classifies (<see cref="DarlingWorker.PostgresFaultOutcome"/> other than ERROR, or a precondition exception the worker
/// reports), or WRONG (an unclassified exception). The class fails on any WRONG outcome and prints the outcome table either
/// way, which is the record the kit's README asks for.</para>
/// <para>Skips when <c>DARLING_TEST_PG_MANAGED_TARGET</c> (or <c>_READER</c>) is not set, so no CI leg runs it.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PgCollectorsOnManagedTargetLiveTests(ITestOutputHelper output)
{
    /// <summary>
    /// The log readers the worker's dispatch table (<c>DarlingWorker.s_dispatch</c>) sends to the AWS log API on Aurora and
    /// RDS instead of <see cref="DarlingCollectorRunner.RunAsync{TRow}"/>. Run through RunAsync they would take the
    /// self-hosted pg_read_file route, which no managed target has, and report a PERMISSIONS fault the product never shows.
    /// </summary>
    private static readonly HashSet<string> AwsLogRouteCollectors = new(StringComparer.Ordinal) { "pg_deadlocks", "pg_log_events", "pg_plan_capture" };

    [Theory]
    [InlineData("DARLING_TEST_PG_MANAGED_TARGET")]
    [InlineData("DARLING_TEST_PG_MANAGED_READER")]
    public async Task EveryApplicableCollector_LandsRowsOrReportsNotAvailable_OnAManagedTarget(string variable)
    {
        var targetConnectionString = Environment.GetEnvironmentVariable(variable);
        var storeConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(targetConnectionString), $"Set {variable} (managed-pg-kit.ps1 -Mode Env) to run the collectors against a managed PostgreSQL target.");
        Assert.SkipWhen(string.IsNullOrEmpty(storeConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the managed-target collector test.");

        var ct = TestContext.Current.CancellationToken;
        var storeBuilder = new NpgsqlConnectionStringBuilder(storeConnectionString!) { SearchPath = PgSchemaGenerator.SearchPath };
        await using (var migrate = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(storeBuilder.ConnectionString) { Pooling = false }.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var target = new NpgsqlConnectionStringBuilder(targetConnectionString!);
        var password = ResolvePassword(target);
        var serverId = -Random.Shared.Next(1_000_000, int.MaxValue);
        var config = new MonitoredServer
        {
            Name = "pm12271-managed-" + Guid.NewGuid().ToString("N")[..8],
            Host = target.Host!,
            Port = target.Port,
            Database = target.Database ?? "postgres",
            Engine = "postgres",
            Auth = "sql",
            Username = target.Username!,
            EncryptMode = "Mandatory",
            TrustServerCertificate = true,
            StoredServerId = serverId,
        };

        var bodySucceeded = false;
        await using var store = NpgsqlDataSource.Create(storeBuilder.ConnectionString);
        try
        {
            var runtime = await DarlingServerConnector.ConnectPostgresAsync(
                config, MonitoredServerConnection.BuildConnectionString(config, password), NullLogger.Instance, ct);
            var kind = Environment.GetEnvironmentVariable("DARLING_TEST_PG_MANAGED_KIND");
            output.WriteLine($"{variable}: kind {kind}, profile {Environment.GetEnvironmentVariable("DARLING_TEST_PG_MANAGED_PROFILE")}, "
                + $"server_version_num {runtime.Target.PostgresVersionNum}, IsAurora {runtime.Target.IsAurora}, IsAwsRds {runtime.Target.IsAwsRds}");
            if (kind == "aurora")
            {
                Assert.True(runtime.Target.IsAurora, "the kit made an Aurora cluster, but the connect probe did not detect Aurora");
            }
            else if (kind == "rds")
            {
                Assert.True(runtime.Target.IsAwsRds && !runtime.Target.IsAurora, "the kit made an RDS PostgreSQL instance, but the connect probe did not detect plain RDS");
            }
            else if (kind == "azure")
            {
                // #12286: azure-pg-kit.ps1 made an Azure flexible server, which must not take the AWS routes.
                Assert.False(runtime.Target.IsAurora || runtime.Target.IsAwsRds, "the kit made an Azure flexible server, but the connect probe detected Aurora or RDS");
            }

            await LogTargetFactsAsync(MonitoredServerConnection.BuildConnectionString(config, password), ct);

            var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), NullLogger<DarlingCollectorRunner>.Instance);
            var definitions = CollectorCatalog.All.Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql).ToList();
            var outcomes = new SortedDictionary<string, string>(StringComparer.Ordinal);
            var wrong = new List<string>();

            foreach (var pass in new[] { 1, 2 })
            {
                foreach (var definition in definitions)
                {
                    if (!CollectorCatalog.AppliesTo(definition, runtime.Target))
                    {
                        outcomes[definition.Name] = "gated off by the catalog for this target";
                        continue;
                    }

                    if ((runtime.Target.IsAurora || runtime.Target.IsAwsRds) && AwsLogRouteCollectors.Contains(definition.Name))
                    {
                        outcomes[definition.Name] = "not run here: AWS log API route on this target";
                        continue;
                    }

                    try
                    {
                        await RunOneAsync(runner, definition, runtime, ct);
                        if (pass == 2 && !outcomes.ContainsKey(definition.Name))
                        {
                            outcomes[definition.Name] = "ran";
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        var verdict = Classify(ex, definition.Name, runtime);
                        if (verdict is null)
                        {
                            wrong.Add($"pass {pass}: {definition.Name}: {ex.GetType().Name}: {ex.Message}");
                            outcomes[definition.Name] = $"WRONG: {ex.GetType().Name}: {ex.Message}";
                        }
                        else
                        {
                            outcomes[definition.Name] = verdict;
                        }
                    }
                }
            }

            await using (var count = store.CreateConnection())
            {
                await count.OpenAsync(ct);
                foreach (var definition in definitions.Where(d => outcomes.GetValueOrDefault(d.Name) == "ran"))
                {
                    await using var command = new NpgsqlCommand($"SELECT count(*) FROM collect.{definition.TargetTable} WHERE server_id = {serverId}", count);
                    var rows = Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
                    outcomes[definition.Name] = rows > 0 ? $"rows landed ({rows} in {definition.TargetTable})" : $"ran, 0 rows in {definition.TargetTable}";
                }
            }

            foreach (var (name, outcome) in outcomes)
            {
                output.WriteLine($"OUTCOME {(variable.EndsWith("READER", StringComparison.Ordinal) ? "reader" : "writer")} {name}: {outcome}");
            }

            Assert.True(wrong.Count == 0, $"{wrong.Count} collector run(s) threw an unclassified error against the managed target:{Environment.NewLine}{string.Join(Environment.NewLine, wrong)}");
            Assert.Contains(outcomes.Values, o => o.StartsWith("rows landed", StringComparison.Ordinal));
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
    /// The not-available verdict the product itself gives for <paramref name="ex"/>, or null when the product has none (an
    /// unclassified error, which the test reports as WRONG). A PostgreSQL fault goes through the worker's own classifier; the
    /// precondition exceptions are the ones the worker reports as a setup step on the monitored server.
    /// </summary>
    private static string? Classify(Exception ex, string collectorName, ServerRuntime runtime)
    {
        switch (ex)
        {
            case PostgresException pg:
                var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
                    pg, collectorName, CollectorFaultDatabase.For(pg, runtime.ConnectedDatabase), runtime.PgStatStatementsExtension, runtime.Target.IsAurora);
                return status == "ERROR" ? null : $"not available, {status}: {explanation}";
            case PgPlanCapturePreconditionException:
                return $"not available, precondition: {ex.Message}";
            case NotSupportedException when ex.Message.Contains("has no SQL route", StringComparison.Ordinal):
                // pg_cpu_utilization, pg_wait_insights and the pg_instance_* readers: the worker sends them to the AWS APIs
                // (Performance Insights, CloudWatch, the RDS control plane), which need an AWS identity this test does not have.
                return "not run here: AWS API route";
            case InvalidOperationException when ex.Message == PgLogHashKey.UnavailableMessage:
                // A service setting (the log-hash key) this test does not load, not a fault of the target.
                return "not run here: needs the service's log-hash key";
            default:
                return null;
        }
    }

    /// <summary>
    /// The password from the connection string, else from the pgpass file it names (<c>Passfile=</c>), which is how the kit's
    /// Env mode hands it over without printing it. The kit writes one wildcard line, <c>*:*:*:user:password</c>.
    /// </summary>
    private static string ResolvePassword(NpgsqlConnectionStringBuilder target)
    {
        if (!string.IsNullOrEmpty(target.Password))
        {
            return target.Password;
        }

        Assert.False(string.IsNullOrEmpty(target.Passfile), "the managed target's connection string carries neither Password nor Passfile");
        foreach (var line in File.ReadAllLines(target.Passfile!))
        {
            var fields = line.Split(':', 5);
            if (fields.Length == 5 && (fields[3] == "*" || fields[3] == target.Username))
            {
                return fields[4];
            }
        }

        throw new InvalidOperationException($"the pgpass file has no line for user '{target.Username}'");
    }

    /// <summary>What the target offers, printed for the record: the RDS extension allow list, what is preloaded, and the
    /// extensions the optional collectors probe for.</summary>
    private async Task LogTargetFactsAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        foreach (var sql in new[]
        {
            // Which extensions the collectors probe for are on the RDS allow list, and which are created in this database.
            "SELECT string_agg(e || ' allowed=' || (e = ANY (string_to_array(replace(coalesce(current_setting('rds.extensions', true), ''), ' ', ''), ',')))::text "
                + "|| ' created=' || EXISTS (SELECT FROM pg_extension WHERE extname = e)::text, '; ') "
                + "FROM unnest(ARRAY['pg_stat_statements', 'pg_buffercache', 'pg_wait_sampling', 'pg_stat_kcache', 'pg_qualstats', 'pg_cron', 'system_stats', 'log_fdw', 'aurora_stat_utils']) AS e",
            "SELECT current_setting('shared_preload_libraries', true) || ' | track_io_timing=' || current_setting('track_io_timing', true) || ' | in_recovery=' || pg_is_in_recovery()::text",
            "SELECT count(*)::text || ' aurora* functions' FROM pg_proc WHERE proname LIKE 'aurora%'",
            // #12286: Azure flexible server's allow list is azure.extensions, not rds.extensions (null elsewhere).
            "SELECT 'azure.extensions=' || coalesce(current_setting('azure.extensions', true), '(not set)')",
        })
        {
            await using var command = new NpgsqlCommand(sql, connection);
            output.WriteLine($"FACT {await command.ExecuteScalarAsync(ct)}");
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
