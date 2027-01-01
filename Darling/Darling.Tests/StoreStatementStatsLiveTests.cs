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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The store's own statement statistics (#3899) against real servers, in the states a store can be in.
///
/// <para><b>Loaded, on the product's own conf.</b> Boots a managed cluster from the bundled runtime, so the
/// preload comes from the conf's v13 block exactly as it does in the field, then proves the claims the feature
/// rests on: statements are attributed to the role that ran them and their constants are normalized; a role
/// password in role DDL never reaches the view; a role outside the grant is told so; a password-bearing statement
/// recorded with utility tracking forced on is refused by the reader, even by a caller that switches
/// <c>standard_conforming_strings</c> off (#3904's review reproduced that bypass against the first version), and
/// removed by the next pass, which warns once about the tracking; and a store owner that is NOT a superuser can
/// run the setup (the first version's probe failed at plan time for one) and has its hidden text reported. The
/// verbatim recording that makes the scrub necessary was measured on the bundled 18.4 / pg_stat_statements 1.12
/// before this was written.</para>
///
/// <para><b>On the shared test cluster.</b> Which preloads TimescaleDB only, so the setup lands in the
/// restart-pending state, and the tool must say so with its remedy rather than return an error. The tests read
/// the cluster's preload list and assert the state that list implies, so they prove the loaded branch too when
/// pointed at a cluster that preloads the module. The version test installs the extension at 1.7 and walks it up
/// (<c>pg_upgrade</c> leaves an old version in place, and 1.8 has no <c>pg_stat_statements_info</c>).</para>
///
/// <para><b>#1776 own-store</b> — the shared-cluster tests mint scratch databases through <c>ScratchPostgres</c>
/// (the extension and the reader functions must never land in the shared fixture's database, where other live
/// tests use the cluster as a monitored PostgreSQL target and depend on the extension being absent), and the
/// first boots its own cluster, so none is in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class StoreStatementStatsLiveTests
{
    private const string ReaderPassword = "ReaderLiteral3899";
    private const string OutsiderPassword = "OutsiderLiteral3899";
    private const string PlainOwnerPassword = "PlainOwnerLiteral3899";
    private const string ScrubPassword = "ScrubLiteral3899";

    /* #5602: roles and databases are cluster-wide, so each run names its own and no other test can see them. */
    private static readonly string RunSuffix = Guid.NewGuid().ToString("N")[..8];
    private static readonly string Reader = "pgss_reader_" + RunSuffix;
    private static readonly string Outsider = "pgss_outsider_" + RunSuffix;
    private static readonly string PlainOwner = "pgss_plainowner_" + RunSuffix;
    private static readonly string PlainDb = "pgss_plain_" + RunSuffix;

    [Fact]
    public async Task OnTheProductsOwnConf_StatementsRankByRole_AndARolePasswordNeverReachesTheView_Gated()
    {
        var runtimeRoot = Environment.GetEnvironmentVariable("DARLING_TEST_PGRUNTIME");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(runtimeRoot),
            "Set DARLING_TEST_PGRUNTIME to an assembled pg-runtime directory (the folder containing pgsql\\bin\\pg_ctl.exe) to run the #3899 proof on the product's own conf.");
        Assert.SkipUnless(OperatingSystem.IsWindows(), "The bundled runtime is Windows-only.");
        Assert.SkipUnless(File.Exists(Path.Combine(runtimeRoot!, "pgsql", "bin", "pg_ctl.exe")),
            $"DARLING_TEST_PGRUNTIME={runtimeRoot} does not contain pgsql\\bin\\pg_ctl.exe.");

        var root = Directory.CreateTempSubdirectory("darling-pgss-");
        var config = new PostgresConfig
        {
            Managed = true,
            Port = DarlingManagedPostgresTests.FindFreeTcpPort(),
            DataDirectory = Path.Combine(root.FullName, "pg"),
        };
        var owner = new DarlingManagedPostgres(config, NullLogger.Instance, runtimeRoot);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(5));
            var ct = timeout.Token;
            var ownerCs = new NpgsqlConnectionStringBuilder(await owner.EnsureRunningAsync(ct)) { Pooling = false };

            await using (var c = await OpenAsync(ownerCs.ConnectionString, ct))
            {
                /* The v13 block loaded the library on the start that wrote it, beside TimescaleDB, with utility
                   tracking off. */
                var preload = await ScalarAsync<string>(c, "SHOW shared_preload_libraries", ct);
                Assert.Contains("timescaledb", preload, StringComparison.Ordinal);
                Assert.Contains("pg_stat_statements", preload, StringComparison.Ordinal);
                Assert.Equal("off", await ScalarAsync<string>(c, "SHOW pg_stat_statements.track_utility", ct));

                await ExecAsync(c, "CREATE SCHEMA IF NOT EXISTS config", ct);
                await ExecAsync(c, $"CREATE ROLE {Reader} LOGIN PASSWORD '{ReaderPassword}'", ct);
                await ExecAsync(c, $"CREATE ROLE {Outsider} LOGIN PASSWORD '{OutsiderPassword}'", ct);

                /* Schema USAGE for both, as provisioning gives the product's roles: the outsider's refusal below
                   must come from the missing EXECUTE grant, not from the schema. */
                await ExecAsync(c, $"GRANT USAGE ON SCHEMA config TO {Reader}, {Outsider}", ct);

                Assert.Equal(
                    StoreStatementStats.SetupOutcome.Ready,
                    await StoreStatementStats.EnsureAsync(c, "config", [Reader, "pgss_absent"], NullLogger.Instance, ct));

                /* Both CREATE ROLEs above carried a password literal, and neither was recorded. */
                Assert.Equal(0L, await CountRecordedAsync(c, "Literal3899", ct));
            }

            var readerCs = new NpgsqlConnectionStringBuilder(ownerCs.ConnectionString) { Username = Reader, Password = ReaderPassword };
            await using var reader = NpgsqlDataSource.Create(readerCs.ConnectionString);
            await using (var r = await reader.OpenConnectionAsync(ct))
            {
                for (var i = 0; i < 3; i++)
                {
                    await ScalarAsync<int>(r, "SELECT 3899 AS pgss_probe_marker", ct);
                }
            }

            /* The tool, as the reader (a non-superuser, so the catalog precondition read works without
               pg_read_all_settings): the probe is attributed to its role, counted, and normalized; its query id
               is a STRING (#2548's rule); the store says what it tracks and who it read as. */
            using (var doc = JsonDocument.Parse(await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(reader, top: 1000, full_text: true)))
            {
                var root0 = doc.RootElement;
                var statements = root0.GetProperty("statements").EnumerateArray().ToList();
                var probe = Assert.Single(statements, s => QueryOf(s).Contains("pgss_probe_marker", StringComparison.Ordinal));
                Assert.Equal(Reader, probe.GetProperty("role").GetString());
                Assert.Equal(3L, probe.GetProperty("calls").GetInt64());
                Assert.Contains("$1 AS pgss_probe_marker", QueryOf(probe), StringComparison.Ordinal);
                Assert.Equal(JsonValueKind.String, probe.GetProperty("query_id").ValueKind);
                Assert.True(long.TryParse(probe.GetProperty("query_id").GetString(), out _));
                Assert.DoesNotContain(statements, s => QueryOf(s).Contains("Literal3899", StringComparison.Ordinal));
                Assert.Contains(root0.GetProperty("by_role").EnumerateArray(), row => row.GetProperty("role").GetString() == "owner");
                Assert.Contains(root0.GetProperty("by_role").EnumerateArray(), row => row.GetProperty("role").GetString() == Reader);
                Assert.False(string.IsNullOrEmpty(root0.GetProperty("stats_since").GetString()));
                Assert.False(root0.GetProperty("utility_statements_tracked").GetBoolean());
                Assert.False(root0.GetProperty("connected_as_owner").GetBoolean());
                Assert.Equal(0L, root0.GetProperty("hidden_text_statements").GetInt64());
                Assert.Equal(JsonValueKind.Number, root0.GetProperty("eviction_passes").ValueKind);
                Assert.Contains("COPY", root0.GetProperty("note").GetString(), StringComparison.Ordinal);
            }

            /* The role filter keeps only that role. */
            using (var doc = JsonDocument.Parse(await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(reader, role: "owner", top: 1000)))
            {
                var owned = doc.RootElement.GetProperty("statements").EnumerateArray().ToList();
                Assert.NotEmpty(owned);
                Assert.All(owned, s => Assert.Equal("owner", s.GetProperty("role").GetString()));
            }

            /* A role outside the grant is told what it lacks, from the catalog, not handed an error. */
            var outsiderCs = new NpgsqlConnectionStringBuilder(ownerCs.ConnectionString) { Username = Outsider, Password = OutsiderPassword };
            await using (var outsider = NpgsqlDataSource.Create(outsiderCs.ConnectionString))
            {
                var denied = await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(outsider);
                Assert.StartsWith("{\"status\":\"precondition\"", denied, StringComparison.Ordinal);
                Assert.Contains("may not read", denied, StringComparison.Ordinal);
            }

            /* #3920's fourth review (M5). pg_stat_statements stores a statement's RAW text, literals and all, when its
               entry is gone at executor end: evicted mid-execution, or reset between a protocol Parse and its Execute
               (pgss_store with no jumble state, PostgreSQL 18's pg_stat_statements.c). Forced here the second way. The
               view holds the literal, the text is a SELECT the allowlist shows, and the tool shows it masked. */
            await using (var c = await OpenAsync(ownerCs.ConnectionString, ct))
            {
                await using var raw = new NpgsqlCommand("SELECT 'RawLiteral3920'::text AS pgss_raw_marker, $1::integer", c);
                raw.Parameters.AddWithValue(1);
                await raw.PrepareAsync(ct);
                await ExecAsync(c, "SELECT public.pg_stat_statements_reset()", ct);
                await raw.ExecuteScalarAsync(ct);
                Assert.Equal(1L, await CountRecordedAsync(c, "RawLiteral3920", ct));
            }

            var rawShown = await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(reader, top: 1000, full_text: true);
            Assert.DoesNotContain("RawLiteral3920", rawShown, StringComparison.Ordinal);
            using (var doc = JsonDocument.Parse(rawShown))
            {
                Assert.Contains(
                    doc.RootElement.GetProperty("statements").EnumerateArray(),
                    s => QueryOf(s).Contains("'?'::text AS pgss_raw_marker", StringComparison.Ordinal));
            }

            Assert.DoesNotContain(
                "RawLiteral3920",
                await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(reader, top: 1000),
                StringComparison.Ordinal);

            /* The scrub. With utility tracking forced on, a store's state before this build or a bring-your-own
               store's default, the password is recorded VERBATIM. */
            await using (var c = await OpenAsync(ownerCs.ConnectionString, ct))
            {
                await ExecAsync(c, "SET pg_stat_statements.track_utility = on", ct);
                await ExecAsync(c, $"ALTER ROLE {Outsider} PASSWORD '{ScrubPassword}'", ct);
                await ExecAsync(c, "RESET pg_stat_statements.track_utility", ct);
                Assert.Equal(1L, await CountRecordedAsync(c, ScrubPassword, ct));
            }

            /* The reader keeps the row, so its timings still rank, and withholds its text: role DDL is not
               normalized DML (#3915's allowlist). */
            await using (var r = await reader.OpenConnectionAsync(ct))
            {
                await using var withheld = new NpgsqlCommand(
                    $"SELECT pg_catalog.count(*) FROM config.{StoreStatementStats.FunctionName}() AS f WHERE f.query = $1", r);
                withheld.Parameters.AddWithValue(StoreStatementStats.WithheldText);
                Assert.True((long)(await withheld.ExecuteScalarAsync(ct))! >= 1, "the force-recorded role DDL was dropped instead of withheld");
            }

            /* The reader refuses its text, through the tool and to a caller that turns standard_conforming_strings
               off first: the first version's backslash pattern degraded to letters under that one SET and returned
               the password (#3904's review). */
            Assert.DoesNotContain(
                ScrubPassword,
                await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(reader, top: 1000, full_text: true),
                StringComparison.Ordinal);
            await using (var r = await reader.OpenConnectionAsync(ct))
            {
                await ExecAsync(r, "SET standard_conforming_strings = off", ct);
                Assert.Equal(0L, await ScalarAsync<long>(r,
                    $"SELECT pg_catalog.count(*) FROM config.{StoreStatementStats.FunctionName}() AS f WHERE f.query LIKE '%{ScrubPassword}%'", ct));
            }

            /* The next pass, on a session that still tracks utility statements, warns ONCE per process about the
               tracking and removes the password; a second pass in the same process says it at Debug only. */
            StoreStatementStats.ResetUtilityTrackingWarning();
            var firstPass = new CapturingTestLogger();
            var secondPass = new CapturingTestLogger();
            await using (var c = await OpenAsync(ownerCs.ConnectionString, ct))
            {
                await ExecAsync(c, "SET pg_stat_statements.track_utility = on", ct);
                Assert.Equal(
                    StoreStatementStats.SetupOutcome.Ready,
                    await StoreStatementStats.EnsureAsync(c, "config", [Reader], firstPass, ct));
                Assert.Equal(0L, await CountRecordedAsync(c, ScrubPassword, ct));
                Assert.Equal(
                    StoreStatementStats.SetupOutcome.Ready,
                    await StoreStatementStats.EnsureAsync(c, "config", [Reader], secondPass, ct));
            }

            Assert.Contains("Warning: Statement statistics: pg_stat_statements.track_utility is on", firstPass.Joined, StringComparison.Ordinal);
            Assert.Contains("Warning: Statement statistics: removed 1 statement(s)", firstPass.Joined, StringComparison.Ordinal);
            Assert.DoesNotContain("Warning: ", secondPass.Joined, StringComparison.Ordinal);

            /* A store owner that is NOT a superuser (a bring-your-own store's usual shape): its own database, the
               extension created for it by a superuser as the README says. The first version's probe failed for
               this login at plan time, on every pass; now setup completes, and because the readers run with
               that owner's rights, other roles' text reads <insufficient privilege> and the tool says how many
               and what fixes it, until pg_read_all_stats is granted. */
            await using (var c = await OpenAsync(ownerCs.ConnectionString, ct))
            {
                await ExecAsync(c, $"CREATE ROLE {PlainOwner} LOGIN NOSUPERUSER PASSWORD '{PlainOwnerPassword}'", ct);
                await ExecAsync(c, $"CREATE DATABASE {PlainDb} OWNER {PlainOwner}", ct);
            }

            var plainSuperCs = new NpgsqlConnectionStringBuilder(ownerCs.ConnectionString) { Database = PlainDb };
            await using (var c = await OpenAsync(plainSuperCs.ConnectionString, ct))
            {
                await ExecAsync(c, "CREATE EXTENSION pg_stat_statements", ct);
                await ExecAsync(c, $"CREATE SCHEMA config AUTHORIZATION {PlainOwner}", ct);
                await ExecAsync(c, $"GRANT USAGE ON SCHEMA config TO {Reader}", ct);
                await ScalarAsync<int>(c, "SELECT 3899 AS pgss_hidden_marker", ct);
            }

            var plainOwnerCs = new NpgsqlConnectionStringBuilder(plainSuperCs.ConnectionString) { Username = PlainOwner, Password = PlainOwnerPassword };
            await using (var c = await OpenAsync(plainOwnerCs.ConnectionString, ct))
            {
                Assert.False(await ScalarAsync<bool>(c, "SELECT pg_catalog.pg_has_role(current_user, 'pg_read_all_settings', 'USAGE')", ct));
                Assert.Equal(
                    StoreStatementStats.SetupOutcome.Ready,
                    await StoreStatementStats.EnsureAsync(c, "config", [Reader], NullLogger.Instance, ct));
            }

            var plainReaderCs = new NpgsqlConnectionStringBuilder(readerCs.ConnectionString) { Database = PlainDb };
            await using (var plainReader = NpgsqlDataSource.Create(plainReaderCs.ConnectionString))
            {
                using (var doc = JsonDocument.Parse(await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(plainReader, top: 1000, full_text: true)))
                {
                    Assert.True(doc.RootElement.GetProperty("hidden_text_statements").GetInt64() >= 1, doc.RootElement.ToString());
                    Assert.Contains("pg_read_all_stats", doc.RootElement.GetProperty("note").GetString(), StringComparison.Ordinal);
                }

                await using (var c = await OpenAsync(ownerCs.ConnectionString, ct))
                {
                    await ExecAsync(c, $"GRANT pg_read_all_stats TO {PlainOwner}", ct);
                }

                using (var doc = JsonDocument.Parse(await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(plainReader, top: 1000, full_text: true)))
                {
                    Assert.Equal(0L, doc.RootElement.GetProperty("hidden_text_statements").GetInt64());
                    Assert.Contains(doc.RootElement.GetProperty("statements").EnumerateArray(), s => QueryOf(s).Contains("pgss_hidden_marker", StringComparison.Ordinal));
                }
            }
        }
        finally
        {
            await owner.StopIfStartedByThisProcessAsync();
            DarlingManagedPostgresTests.TryDeleteRecursive(root.FullName);
        }
    }

    [Fact]
    public async Task OnTheSharedCluster_SetupMatchesThePreloadState_AndTheToolNamesTheState_AgainstScratchPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString),
            "Set DARLING_TEST_PG to a superuser connection string to run the #3899 setup proof in a scratch database.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var c = await OpenAsync(scratch.ConnectionString, ct);

        var preloaded = await IsPreloadedAsync(c, ct);
        await ExecAsync(c, "CREATE SCHEMA IF NOT EXISTS config", ct);

        var outcome = await StoreStatementStats.EnsureAsync(c, "config", ["pgss_role_that_does_not_exist"], NullLogger.Instance, ct);
        Assert.Equal(preloaded ? StoreStatementStats.SetupOutcome.Ready : StoreStatementStats.SetupOutcome.NotPreloaded, outcome);

        /* Whatever the preload state: both readers exist as definers with a pinned path and string mode, and
           PUBLIC cannot run them. */
        var definers = await DefinersAsync(c, ct);
        Assert.Equal(
            new[] { StoreStatementStats.FunctionName, StoreStatementStats.InfoFunctionName, StoreStatementStats.WriteCounterFunctionName, StoreStatementStats.TextFunctionName },
            definers.Select(d => d.Name).ToArray());
        Assert.All(definers, d => Assert.True(d.Definer, $"{d.Name} is not SECURITY DEFINER"));
        Assert.All(definers, d => Assert.Contains("search_path=pg_catalog, pg_temp", d.Config, StringComparison.Ordinal));
        Assert.All(definers, d => Assert.Contains("standard_conforming_strings=on", d.Config, StringComparison.Ordinal));
        Assert.False(await ScalarAsync<bool>(c, $"SELECT pg_catalog.has_function_privilege('public', 'config.{StoreStatementStats.FunctionName}()', 'EXECUTE')", ct));
        Assert.False(await ScalarAsync<bool>(c, $"SELECT pg_catalog.has_function_privilege('public', 'config.{StoreStatementStats.WriteCounterFunctionName}()', 'EXECUTE')", ct));
        Assert.False(await ScalarAsync<bool>(c, $"SELECT pg_catalog.has_function_privilege('public', 'config.{StoreStatementStats.TextFunctionName}(bigint[])', 'EXECUTE')", ct));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var result = await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(dataSource);
        if (preloaded)
        {
            using var doc = JsonDocument.Parse(result);
            Assert.True(doc.RootElement.TryGetProperty("statements", out _), result);
        }
        else
        {
            Assert.StartsWith("{\"status\":\"precondition\"", result, StringComparison.Ordinal);
            Assert.Contains("installed but not loaded", result, StringComparison.Ordinal);
        }

        /* A second pass, the hourly tick's shape, reports the same state. */
        Assert.Equal(outcome, await StoreStatementStats.EnsureAsync(c, "config", ["pgss_role_that_does_not_exist"], NullLogger.Instance, ct));
    }

    /// <summary>
    /// #9410: the store's statement history reads <c>config.store_statement_stats_v2()</c>, and the setup leaves
    /// <c>config.store_statement_stats()</c> exactly as an older build made it. So a store that an older build set up
    /// is set up again by this build, and the older build's own setup (its <c>CREATE OR REPLACE</c> of the old
    /// reader) and its read (the old name and columns) still work afterwards. Rolling back needs no manual drop.
    /// </summary>
    [Fact]
    public async Task AnOlderBuildsSetupAndReaderCall_StillWorkAfterThisBuildsSetupRan_AgainstScratchPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString),
            "Set DARLING_TEST_PG to a superuser connection string to run the #9410 rollback proof in a scratch database.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var c = await OpenAsync(scratch.ConnectionString, ct);
        var preloaded = await IsPreloadedAsync(c, ct);
        await ExecAsync(c, "CREATE SCHEMA IF NOT EXISTS config", ct);
        await ExecAsync(c, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", ct);
        var extensionSchema = await ScalarAsync<string>(c,
            "SELECT n.nspname::text FROM pg_catalog.pg_extension AS e JOIN pg_catalog.pg_namespace AS n ON n.oid = e.extnamespace WHERE e.extname = 'pg_stat_statements'", ct);

        /* The older build's setup, as that build ran it: the old reader and the info reader, no write-counter reader. */
        await ExecAsync(c, StoreStatementStats.BuildFunctionSql("config", extensionSchema), ct);
        Assert.Equal(0L, await ScalarAsync<long>(c, $"SELECT pg_catalog.count(*) FROM pg_catalog.pg_proc WHERE proname = '{StoreStatementStats.WriteCounterFunctionName}'", ct));

        /* This build's setup, then the older build's setup again (a rollback, then its next start). Neither fails. */
        await StoreStatementStats.EnsureAsync(c, "config", [], NullLogger.Instance, ct);
        await ExecAsync(c, StoreStatementStats.BuildFunctionSql("config", extensionSchema), ct);

        /* Both readers exist, and the old one still returns the columns the older build reads. */
        Assert.Equal(1L, await ScalarAsync<long>(c, $"SELECT pg_catalog.count(*) FROM pg_catalog.pg_proc WHERE proname = '{StoreStatementStats.WriteCounterFunctionName}'", ct));
        var oldColumns = await ScalarAsync<string>(c,
            $"SELECT pg_catalog.array_to_string(p.proargnames, ',') FROM pg_catalog.pg_proc AS p WHERE p.oid = 'config.{StoreStatementStats.FunctionName}()'::regprocedure", ct);
        Assert.Equal(
            "role_name,queryid,calls,total_exec_ms,mean_exec_ms,max_exec_ms,total_plan_ms,rows_returned,shared_blks_hit,shared_blks_read,temp_blks_written,query",
            oldColumns);

        if (preloaded)
        {
            /* The older build's read, by its old name and columns, and this build's, by the new name. */
            await ScalarAsync<long>(c,
                $"SELECT pg_catalog.count(*) FROM (SELECT role_name, queryid, calls, total_exec_ms, mean_exec_ms, max_exec_ms, total_plan_ms, rows_returned, shared_blks_hit, shared_blks_read, temp_blks_written, query FROM config.{StoreStatementStats.FunctionName}()) AS f", ct);
            await ScalarAsync<long>(c,
                $"SELECT pg_catalog.count(*) FROM (SELECT role_name, queryid, calls, total_exec_ms, max_exec_ms, rows_returned, shared_blks_hit, shared_blks_read, temp_blks_written, shared_blks_dirtied, shared_blks_written, wal_fpi, wal_bytes FROM config.{StoreStatementStats.WriteCounterFunctionName}()) AS f", ct);
        }
    }

    /// <summary>
    /// The version gates (#3904's review), on a real extension walked up from 1.7: pg_upgrade leaves an old
    /// version in place, the first version's function batch failed on every pass against 1.8 (no
    /// <c>pg_stat_statements_info</c>) and the tool then advised a CREATE EXTENSION that already existed. At 1.7
    /// the readers are not built and the tool names ALTER EXTENSION UPDATE; at 1.8 they are, with an info reader
    /// that answers nulls; at the current version the info reader reads the real view.
    /// </summary>
    [Fact]
    public async Task AnOldExtensionVersion_IsNamed_AndTheReadersFollowItUp_AgainstScratchPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString),
            "Set DARLING_TEST_PG to a superuser connection string to run the #3899 version proof in a scratch database.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var c = await OpenAsync(scratch.ConnectionString, ct);
        var preloaded = await IsPreloadedAsync(c, ct);
        await ExecAsync(c, "CREATE SCHEMA IF NOT EXISTS config", ct);
        await ExecAsync(c, "CREATE EXTENSION pg_stat_statements VERSION '1.7'", ct);

        Assert.Equal(StoreStatementStats.SetupOutcome.Outdated, await StoreStatementStats.EnsureAsync(c, "config", [], NullLogger.Instance, ct));
        Assert.Empty(await DefinersAsync(c, ct));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var outdated = await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(dataSource);
        Assert.StartsWith("{\"status\":\"precondition\"", outdated, StringComparison.Ordinal);
        Assert.Contains("ALTER EXTENSION pg_stat_statements UPDATE", outdated, StringComparison.Ordinal);

        await ExecAsync(c, "ALTER EXTENSION pg_stat_statements UPDATE TO '1.8'", ct);
        var loadedOutcome = preloaded ? StoreStatementStats.SetupOutcome.Ready : StoreStatementStats.SetupOutcome.NotPreloaded;
        Assert.Equal(loadedOutcome, await StoreStatementStats.EnsureAsync(c, "config", [], NullLogger.Instance, ct));
        Assert.DoesNotContain("pg_stat_statements_info", await InfoDefinitionAsync(c, ct), StringComparison.Ordinal);
        if (preloaded)
        {
            using var doc = JsonDocument.Parse(await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(dataSource));
            Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("stats_since").ValueKind);
            Assert.Contains("predates pg_stat_statements_info", doc.RootElement.GetProperty("note").GetString(), StringComparison.Ordinal);
        }

        await ExecAsync(c, "ALTER EXTENSION pg_stat_statements UPDATE", ct);
        Assert.Equal(loadedOutcome, await StoreStatementStats.EnsureAsync(c, "config", [], NullLogger.Instance, ct));
        Assert.Contains("pg_stat_statements_info", await InfoDefinitionAsync(c, ct), StringComparison.Ordinal);
    }

    /// <summary>
    /// The two patterns as PostgreSQL's own regex engine judges them (#3915): C# cannot evaluate an ARE, so the
    /// claims about what each matches are asserted where they run. Readable: normalized DML after leading
    /// whitespace and parentheses, never after a comment (#3920's review: a DML keyword inside the comment opened
    /// the gate). Sensitive: credential-bearing statements, comment-split and nested-comment ones and libpq and
    /// URI forms included, and never a normalized parameter or a column merely ending in <c>password</c>. And
    /// the SELECT ... INTO pattern the reader withholds before PostgreSQL 16.
    /// </summary>
    [Fact]
    public async Task ThePatternsMatchWhatTheyClaim_InPostgresOwnRegexEngine_AgainstScratchPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString),
            "Set DARLING_TEST_PG to a connection string to judge the #3915 patterns in PostgreSQL's regex engine.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var c = await OpenAsync(scratch.ConnectionString, ct);

        var cases = new (string Text, bool Readable, bool Sensitive)[]
        {
            ("SELECT $1", true, false),
            ("  select $1 AS x", true, false),
            ("/* leading */ SELECT $1", false, false),
            ("-- line comment\nSELECT $1", false, false),
            ("-- nightly: update settings\nALTER SYSTEM SET ssl_passphrase_command = 'echo s3cr3t'", false, true),
            ("--with\nSET app.api_key = 'sk_live_123'", false, true),
            ("-- note\tupdate x\nALTER SYSTEM SET a = 'x'", false, false),
            ("-- table maintenance\nCOPY t FROM PROGRAM 'curl -H x-api-key:abc123'", false, false),
            ("/* a /* b */ select */ SET app.api_key = 'x'", false, true),
            ("ALTER /* a /* b */ c */ ROLE app PASSWORD 'x'", false, true),
            ("CREATE TABLE t (owner_role text, user_id int)", false, false),
            ("(SELECT $1) UNION (SELECT $2)", true, false),
            ("WITH a AS (SELECT $1) SELECT * FROM a", true, false),
            ("INSERT INTO t VALUES ($1)", true, false),
            ("UPDATE config.config_notification SET smtp_password = $1", true, false),
            ("DELETE FROM t WHERE password = $1", true, false),
            ("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE", true, false),
            ("VALUES ($1)", true, false),
            ("TABLE t", true, false),
            ("SELECT $1 /* password 'hunter2' */", true, true),
            ("SELECTED $1", false, false),
            ("EXPLAIN SELECT $1", false, false),
            ("COPY t FROM STDIN", false, false),
            ("ALTER ROLE app PASSWORD 'x'", false, true),
            ("ALTER/**/ROLE app PASSWORD/**/'x'", false, true),
            ("CREATE -- x\nUSER u ENCRYPTED PASSWORD /* c */ 'x'", false, true),
            ("ALTER/**/USER/**/MAPPING FOR u SERVER s OPTIONS (SET password 'x')", false, true),
            ("DO $$ BEGIN PERFORM dblink_connect('host=x password=hunter2'); END $$", false, true),
            ("COPY t FROM PROGRAM 'PGPASSWORD=hunter2 psql -c x'", false, true),
            ("ALTER SYSTEM SET primary_conninfo = 'host=x password=hunter2'", false, true),
            ("SELECT dblink('postgresql://app:hunter2@db/x', $1)", true, true),
            ("ALTER ROLE app PASSWORD $$x$$", false, true),
            ("ALTER ROLE app PASSWORD E'x'", false, true),
        };

        foreach (var (text, readable, sensitive) in cases)
        {
            await using var command = new NpgsqlCommand("SELECT $1 ~* $2, $1 ~* $3", c);
            command.Parameters.AddWithValue(text);
            command.Parameters.AddWithValue(StoreStatementStats.ReadableStatementPattern);
            command.Parameters.AddWithValue(StoreStatementStats.SensitiveStatementPattern);
            await using var result = await command.ExecuteReaderAsync(ct);
            await result.ReadAsync(ct);
            Assert.True(readable == result.GetBoolean(0), $"readable({text}) should be {readable}");
            Assert.True(sensitive == result.GetBoolean(1), $"sensitive({text}) should be {sensitive}");
        }

        foreach (var (text, selectInto) in new (string Text, bool SelectInto)[]
        {
            ("SELECT $1 AS pw INTO TEMP t", true),
            ("select	$1 into t", true),
            ("WITH a AS (SELECT $1) SELECT * INTO t FROM a", true),
            ("SELECT $1", false),
            ("SELECT intox FROM t", false),
            ("INSERT INTO t VALUES ($1)", false),
        })
        {
            await using var command = new NpgsqlCommand("SELECT $1 ~* $2", c);
            command.Parameters.AddWithValue(text);
            command.Parameters.AddWithValue(StoreStatementStats.SelectIntoPattern);
            Assert.True(selectInto == (bool)(await command.ExecuteScalarAsync(ct))!, $"selectInto({text}) should be {selectInto}");
        }
    }

    private static string QueryOf(JsonElement statement) => statement.GetProperty("query").GetString() ?? "";

    private static async Task<bool> IsPreloadedAsync(NpgsqlConnection connection, CancellationToken ct) =>
        (await ScalarAsync<string>(connection, "SHOW shared_preload_libraries", ct))
            .Contains("pg_stat_statements", StringComparison.OrdinalIgnoreCase);

    private static async Task<List<(string Name, bool Definer, string Config)>> DefinersAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var definers = new List<(string Name, bool Definer, string Config)>();
        await using var cmd = new NpgsqlCommand(@"
SELECT p.proname::text, p.prosecdef, COALESCE(pg_catalog.array_to_string(p.proconfig, ','), '')
FROM pg_catalog.pg_proc AS p
JOIN pg_catalog.pg_namespace AS n
  ON n.oid = p.pronamespace
WHERE n.nspname = 'config'
AND   p.proname LIKE 'store_statement_%'
ORDER BY 1", connection);
        await using var rows = await cmd.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            definers.Add((rows.GetString(0), rows.GetBoolean(1), rows.GetString(2)));
        }

        return definers;
    }

    private static Task<string> InfoDefinitionAsync(NpgsqlConnection connection, CancellationToken ct) =>
        ScalarAsync<string>(connection, $"SELECT pg_catalog.pg_get_functiondef('config.{StoreStatementStats.InfoFunctionName}()'::regprocedure)", ct);

    /// <summary>
    /// #9484: the grant gives EXECUTE only to a role that already has USAGE on the config schema, so a role that does not (yet) is skipped
    /// without an error and picks the grant up on the next pass once it has USAGE. The hourly pass is that next pass.
    /// </summary>
    [Fact]
    public async Task TheGrant_SkipsARoleWithoutUsage_WithoutAnError_AndGivesItExecuteOnTheNextPassOnceItHasUsage_AgainstScratchPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString),
            "Set DARLING_TEST_PG to a superuser connection string to run the #9484 grant proof in a scratch database.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var c = await OpenAsync(scratch.ConnectionString, ct);
        await ExecAsync(c, "CREATE SCHEMA IF NOT EXISTS config", ct);

        var withUsage = "pgss_usage_" + RunSuffix;
        var withoutUsage = "pgss_nousage_" + RunSuffix;
        await ExecAsync(c, $"CREATE ROLE {withUsage} NOLOGIN", ct);
        await ExecAsync(c, $"CREATE ROLE {withoutUsage} NOLOGIN", ct);
        try
        {
            await ExecAsync(c, $"GRANT USAGE ON SCHEMA config TO {withUsage}", ct);
            string[] roles = [withUsage, withoutUsage];

            var outcome = await StoreStatementStats.EnsureAsync(c, "config", roles, NullLogger.Instance, ct);
            Assert.SkipWhen(outcome is StoreStatementStats.SetupOutcome.NotAvailable or StoreStatementStats.SetupOutcome.NotPermitted or StoreStatementStats.SetupOutcome.Outdated,
                $"The readers are not built here ({outcome}), so there is no grant to read.");

            string[] functions = [$"{StoreStatementStats.FunctionName}()", $"{StoreStatementStats.InfoFunctionName}()", $"{StoreStatementStats.WriteCounterFunctionName}()", $"{StoreStatementStats.TextFunctionName}(bigint[])"];
            foreach (var function in functions)
            {
                Assert.True(await CanExecuteAsync(c, withUsage, function, ct), $"{function}: the role with USAGE got no EXECUTE");
                Assert.False(await CanExecuteAsync(c, withoutUsage, function, ct), $"{function}: the role without USAGE got EXECUTE");
            }

            /* Once the role has USAGE, the next pass (the hourly tick) gives it EXECUTE, and the first role keeps it. */
            await ExecAsync(c, $"GRANT USAGE ON SCHEMA config TO {withoutUsage}", ct);
            Assert.Equal(outcome, await StoreStatementStats.EnsureAsync(c, "config", roles, NullLogger.Instance, ct));
            foreach (var function in functions)
            {
                Assert.True(await CanExecuteAsync(c, withoutUsage, function, ct), $"{function}: the role that gained USAGE got no EXECUTE on the next pass");
                Assert.True(await CanExecuteAsync(c, withUsage, function, ct), $"{function}: the first role lost EXECUTE");
            }
        }
        finally
        {
            foreach (var role in new[] { withUsage, withoutUsage })
            {
                await ExecAsync(c, $"DROP OWNED BY {role}", ct);
                await ExecAsync(c, $"DROP ROLE {role}", ct);
            }
        }
    }

    /// <summary>
    /// #12866: the ranking without text plus the text reader answer the rows, order and texts the whole-statement reader answers, a
    /// top-level and a nested run of one statement stay two rows, and a store without the text reader still answers.
    /// </summary>
    [Fact]
    public async Task TheTextReader_AnswersAsTheWholeStatementReader_AndAStoreWithoutItStillAnswers_AgainstScratchPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(baseConnectionString),
            "Set DARLING_TEST_PG to a superuser connection string to run the #12866 proof in a scratch database.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var c = await OpenAsync(scratch.ConnectionString, ct);
        Assert.SkipUnless(await IsPreloadedAsync(c, ct), "pg_stat_statements is not preloaded here.");
        await ExecAsync(c, "CREATE SCHEMA IF NOT EXISTS config", ct);
        Assert.Equal(StoreStatementStats.SetupOutcome.Ready, await StoreStatementStats.EnsureAsync(c, "config", [], NullLogger.Instance, ct));

        await ExecAsync(c, "SET pg_stat_statements.track = 'all'", ct);
        await ExecAsync(c, "SET pg_stat_statements.track_utility = off", ct);
        await ExecAsync(c, "CREATE FUNCTION public.pgss_nested() RETURNS void LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'SELECT 12866 AS pgss_twice_marker, 2, 3'; END $$", ct);
        /* Other tests share the cluster's pg_stat_statements, and once it is full it drops the ones with the fewest calls. */
        for (var run = 0; run < 50; run++)
        {
            await ExecAsync(c, "SELECT public.pgss_nested()", ct);
            await ExecAsync(c, "SELECT 12866 AS pgss_twice_marker, 2, 3", ct);
            await ExecAsync(c, "SELECT /* password = 'x' */ 12866 AS pgss_withheld_marker, 2, 3, 4", ct);
            await ExecAsync(c, $"SELECT 12866 AS pgss_long_marker, 1 AS {new string('l', 63)}, 2 AS {new string('m', 63)}, 3 AS {new string('n', 63)}, 4 AS {new string('o', 63)}", ct);
        }

        var ids = new List<string>();
        await using (var find = new NpgsqlCommand(
            "SELECT DISTINCT s.queryid::text FROM public.pg_stat_statements AS s WHERE s.query ~ 'pgss_(twice|withheld|long)_marker' AND s.dbid = (SELECT d.oid FROM pg_catalog.pg_database AS d WHERE d.datname = pg_catalog.current_database())", c))
        await using (var reader = await find.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                ids.Add(reader.GetString(0));
            }
        }

        Assert.Equal(3, ids.Count);

        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        async Task<List<string>> ReadAsync(string orderBy, bool fullText)
        {
            using var doc = JsonDocument.Parse(await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(source, order_by: orderBy, top: 1000, full_text: fullText));
            var rows = doc.RootElement.GetProperty("statements").EnumerateArray()
                .Where(s => ids.Contains(s.GetProperty("query_id").GetString() ?? ""))
                .Select(s => $"{s.GetProperty("query_id").GetString()}|{s.GetProperty("calls").GetInt64()}|{s.GetProperty("total_exec_ms").GetDouble()}|{s.GetProperty("mean_exec_ms").GetDouble()}|{QueryOf(s)}")
                .ToList();
            rows.Add("hidden " + doc.RootElement.GetProperty("hidden_text_statements").GetInt64().ToString(System.Globalization.CultureInfo.InvariantCulture));
            return rows;
        }

        var byReader = new[] { await ReadAsync("total_time", true), await ReadAsync("mean_time", false) };
        Assert.Equal(2, byReader[0].Count(r => r.Contains("pgss_twice_marker", StringComparison.Ordinal)));
        Assert.Contains(byReader[0], r => r.EndsWith(StoreStatementStats.WithheldText, StringComparison.Ordinal));

        /* A role with the schema and no grant gets the precondition answer. */
        var outsider = "pgss_notext_" + RunSuffix;
        await ExecAsync(c, $"CREATE ROLE {outsider} NOLOGIN", ct);
        try
        {
            await ExecAsync(c, $"GRANT USAGE ON SCHEMA config TO {outsider}", ct);
            var asOutsider = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c role=" + outsider, Pooling = false };
            await using var denied = NpgsqlDataSource.Create(asOutsider.ConnectionString);
            Assert.StartsWith("{\"status\":\"precondition\"", await DarlingMcpStoreQueryStatsTools.GetStoreQueryStats(denied), StringComparison.Ordinal);
        }
        finally
        {
            await ExecAsync(c, $"DROP OWNED BY {outsider}", ct);
            await ExecAsync(c, $"DROP ROLE {outsider}", ct);
        }

        /* The store an older service left: no text reader. */
        await ExecAsync(c, "DROP FUNCTION config.store_statement_texts(bigint[])", ct);
        Assert.Equal(byReader[0], await ReadAsync("total_time", true));
        Assert.Equal(byReader[1], await ReadAsync("mean_time", false));

        /* #14452: equal calls and totals rank by query id, also where the module's running means differ in the last bit. */
        await ExecAsync(c, @"
CREATE OR REPLACE FUNCTION config.store_statement_stats()
RETURNS TABLE (role_name text, queryid bigint, calls bigint, total_exec_ms double precision, mean_exec_ms double precision, max_exec_ms double precision, total_plan_ms double precision, rows_returned bigint, shared_blks_hit bigint, shared_blks_read bigint, temp_blks_written bigint, query text)
LANGUAGE sql
AS $stub$
    SELECT 'owner'::text, v.queryid, 30::bigint, 3::double precision, v.mean_exec_ms, 1::double precision, 0::double precision, 0::bigint, 0::bigint, 0::bigint, 0::bigint, 'SELECT 1'::text
    FROM (VALUES (1::bigint, 0.1::double precision), (2::bigint, 0.10000000000000002::double precision)) AS v (queryid, mean_exec_ms)
$stub$", ct);
        ids = ["1", "2"];
        Assert.Equal(["1|30|3|0.1|SELECT ?", "2|30|3|0.1|SELECT ?", "hidden 0"], await ReadAsync("mean_time", false));
    }

    private static Task<bool> CanExecuteAsync(NpgsqlConnection connection, string role, string function, CancellationToken ct) =>
        ScalarAsync<bool>(connection, $"SELECT pg_catalog.has_function_privilege('{role}', 'config.{function}', 'EXECUTE')", ct);

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<long> CountRecordedAsync(NpgsqlConnection connection, string fragment, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT pg_catalog.count(*) FROM public.pg_stat_statements WHERE query LIKE '%' || $1 || '%'", connection);
        command.Parameters.AddWithValue(fragment);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }
}
