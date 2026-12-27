/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#13230: an extension that is created while its library is not loaded at server start. Each test has its own
/// database with a stand-in pg_extension row, and the loaded case adds the library's setting to that database's pg_settings.</summary>
[Collection("live-postgres")]
public sealed class PgExtensionNotLoadedLiveTests
{
    private const int ServerId = 1323001;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WaitProbe_PicksTheProfileOnlyWhenTheLibraryIsLoaded(bool loaded)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, emptyStore: true);
        await CreateStandInAsync(scratch.ConnectionString, "pg_wait_sampling", loaded ? "pg_wait_sampling.profile_period" : null, ct);

        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.Equal(loaded, await DarlingServerConnector.ProbeWaitSamplingExtensionAsync(connection, ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PredicateRun_StoresRowsOnlyWhenTheLibraryIsLoaded(bool loaded)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await CreateStandInAsync(scratch.ConnectionString, "pg_qualstats", loaded ? "pg_qualstats.enabled" : null, ct);
        await ExecAsync(scratch.ConnectionString, $"""
            CREATE TABLE public.pm13230_filtered (id integer);
            CREATE TABLE public.pm13287_extension_owned (id integer);
            ALTER EXTENSION plpgsql ADD TABLE public.pm13287_extension_owned;
            CREATE FUNCTION public.pg_qualstats() RETURNS TABLE (dbid oid, lrelid oid, lattnum smallint, opno oid, queryid bigint,
                occurences bigint, execution_count bigint, nbfiltered bigint, mean_err_estimate_ratio double precision, max_err_estimate_ratio double precision)
            LANGUAGE sql AS $$
                SELECT d.oid, t.rel::oid, 1::smallint, 96::oid, 42::bigint, 5::bigint, 10::bigint, 9::bigint, 1::double precision, 50::double precision
                FROM pg_catalog.pg_database AS d
                CROSS JOIN (VALUES ('public.pm13230_filtered'::regclass), ('public.pm13287_extension_owned'::regclass)) AS t (rel)
                WHERE d.datname = current_database() AND {(loaded ? "true" : "false")} $$;
            """, ct);

        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(
            store, new CollectorDeltaCalculator(), NullLogger<DarlingCollectorRunner>.Instance,
            databaseScope: (_, _) => new[] { scratch.DatabaseName });
        var runtime = await RuntimeAsync(scratch, ct);

        if (loaded)
        {
            /* pg_qualstats answers for two tables. The one that an extension owns gets no row (#13287). */
            Assert.Equal(1, (await runner.RunAsync(PgPredicateStatsCollector.Instance, runtime, ct)).Rows);
            /* #13416: the worst miss, not the mean of 1. */
            await using var stored = store.CreateCommand("SELECT worst_estimate_error_ratio FROM pg_predicate_stats");
            Assert.Equal(50.0, await stored.ExecuteScalarAsync(ct));
            return;
        }

        var fault = await Assert.ThrowsAsync<PostgresException>(() => runner.RunAsync(PgPredicateStatsCollector.Instance, runtime, ct));
        var name = PgPredicateStatsCollector.Instance.Name;

        var (status, stock) = DarlingWorker.PostgresFaultOutcome(fault, name, scratch.DatabaseName);
        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, status);
        Assert.Contains("shared_preload_libraries", stock, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE EXTENSION pg_qualstats", stock, StringComparison.Ordinal);

        /* The tool's answer and the web page's hint are built from the stored text, and must not say that the extension is missing. */
        var answer = CollectorRuntimePrecondition.CollectionOutcomeMessage("srv", name, status, stock, DateTime.UtcNow);
        Assert.DoesNotContain("not installed", answer, StringComparison.Ordinal);
        var hints = JsonSerializer.SerializeToElement(CollectorRuntimePrecondition.StructuredReason(name, status, answer));
        Assert.Equal("extension_not_loaded", hints.GetProperty("reason").GetString());

        var (googleStatus, google) = DarlingWorker.PostgresFaultOutcome(fault, name, scratch.DatabaseName, isCloudSqlPostgres: true);
        Assert.Equal(CollectorRuntimePrecondition.ExtensionMissingStatus, googleStatus);
        Assert.Contains("cloudsql.enable_pg_qualstats", google, StringComparison.Ordinal);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(connectionString), "Set DARLING_TEST_PG to run the live tests.");
        return connectionString!;
    }

    /// <summary>Writes the extension's catalog row. With a setting name, this database's pg_settings shows geqo_seed under that
    /// name, because a placeholder made with SET is not listed there.</summary>
    private static async Task CreateStandInAsync(string connectionString, string extension, string? setting, CancellationToken ct)
    {
        await ExecAsync(connectionString, $"""
            INSERT INTO pg_catalog.pg_extension (oid, extname, extowner, extnamespace, extrelocatable, extversion)
            SELECT 1323000, '{extension}', r.oid, n.oid, false, '1.0'
            FROM pg_catalog.pg_roles AS r CROSS JOIN pg_catalog.pg_namespace AS n
            WHERE r.rolname = current_user AND n.nspname = 'public';
            """, ct);
        if (setting is not null)
        {
            await ExecAsync(connectionString, $"""
                SET allow_system_table_mods = on;
                CREATE OR REPLACE VIEW pg_catalog.pg_settings AS
                SELECT CASE WHEN a.name = 'geqo_seed' THEN '{setting}' ELSE a.name END AS name, a.setting, a.unit, a.category, a.short_desc,
                       a.extra_desc, a.context, a.vartype, a.source, a.min_val, a.max_val, a.enumvals, a.boot_val, a.reset_val,
                       a.sourcefile, a.sourceline, a.pending_restart
                FROM pg_catalog.pg_show_all_settings() AS a;
                """, ct);
        }
    }

    private static async Task<ServerRuntime> RuntimeAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var login = new NpgsqlConnectionStringBuilder(scratch.ConnectionString);
        var config = new MonitoredServer
        {
            Name = "pm13230-target",
            Host = login.Host ?? "127.0.0.1",
            Port = login.Port,
            Database = scratch.DatabaseName,
            Engine = "postgres",
            Auth = "sql",
            Username = login.Username!,
            EncryptMode = "Optional",
        };
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var major = connection.PostgreSqlVersion.Major;
        return new ServerRuntime
        {
            Config = config,
            ConnectionString = MonitoredServerConnection.BuildConnectionString(config, login.Password ?? "unused"),
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = major,
                PostgresVersionNum = major * 10000,
            },
            StorageName = "pm13230-target",
            ServerId = ServerId,
        };
    }

    private static async Task ExecAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
