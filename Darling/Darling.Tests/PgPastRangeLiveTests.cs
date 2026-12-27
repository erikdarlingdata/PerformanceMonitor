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
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The settings and security checks that the PostgreSQL analysis reads: those of its own range (#13466), and only the server's own (#13465).</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgPastRangeLiveTests
{
    private const int ServerId = 913466;
    private const string ServerName = "past-range-srv";

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, NpgsqlDataSource Store)> OpenAsync(CancellationToken ct)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);
        return (scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    private static Task SettingAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string name, string setting, string? unit, string source, string? vartype = "bool") =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, context, vartype, source, pending_restart) VALUES ($1, $2, $3, $4, $5, $6, $7, 'user', $8, $9, false)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, name, setting, (object?)unit ?? DBNull.Value, (object?)vartype ?? DBNull.Value, source);

    private static Task CheckAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string check, string state) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO pg_security_checks (collection_id, collection_time, server_id, server_name, database_name, check_name, scope, state) VALUES ($1, $2, $3, $4, 'app', $5, 'server', $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, check, state);

    private static async Task<List<Fact>> FactsAsync(NpgsqlDataSource store, DateTime end) =>
        await new PgTargetFactCollector(store).CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = end.AddHours(-1),
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
        });

    [Fact]
    public async Task APastRange_ReadsTheSettingsAndTheSecurityChecksOfThatRange()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, store) = await OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var ___ = store;

        var now = DateTime.UtcNow;
        await SettingAsync(connection, ct, now.AddHours(-5), "fsync", "off", null, "configuration file");
        await SettingAsync(connection, ct, now.AddHours(-1), "fsync", "on", null, "configuration file");
        await CheckAsync(connection, ct, now.AddHours(-5), "password_encryption", "warning");
        await CheckAsync(connection, ct, now.AddHours(-5), "unencrypted_sessions", "ok");
        await CheckAsync(connection, ct, now.AddHours(-1), "password_encryption", "ok");
        await CheckAsync(connection, ct, now.AddHours(-1), "unencrypted_sessions", "warning");

        var past = await FactsAsync(store, now.AddHours(-3));
        Assert.Equal(1, past.Single(f => f.Key == PgTargetFactKeys.PostureFsync).Value);
        Assert.Contains(past, f => f.Key == PgTargetFactKeys.SecurityPasswordEncryption);
        Assert.DoesNotContain(past, f => f.Key == PgTargetFactKeys.SecurityUnencryptedSessions);

        var current = await FactsAsync(store, now);
        Assert.Equal(0, current.Single(f => f.Key == PgTargetFactKeys.PostureFsync).Value);
        Assert.DoesNotContain(current, f => f.Key == PgTargetFactKeys.SecurityPasswordEncryption);
        Assert.Contains(current, f => f.Key == PgTargetFactKeys.SecurityUnencryptedSessions);

        var before = await FactsAsync(store, now.AddHours(-6));
        Assert.DoesNotContain(before, f => f.Key is PgTargetFactKeys.PostureFsync or PgTargetFactKeys.SecurityPasswordEncryption);
    }

    [Fact]
    public async Task ASettingOfTheMonitoringLogin_IsNotTheServersValue_AndTheAuditSaysItIsNotKnown()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, store) = await OpenAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var ___ = store;

        var at = DateTime.UtcNow.AddMinutes(-10);
        await SettingAsync(connection, ct, at, "work_mem", "1048576", "kB", "user", "integer");
        await SettingAsync(connection, ct, at, "synchronous_commit", "off", null, "database");
        await SettingAsync(connection, ct, at, "random_page_cost", "1.1", null, "configuration file", "real");
        /* ALTER ROLE ALL SET in an older snapshot: a second row, which hides nothing. */
        await SettingAsync(connection, ct, at, "random_page_cost", "9", null, "database", vartype: null);

        var facts = await FactsAsync(store, DateTime.UtcNow);
        Assert.DoesNotContain(facts, f => f.Key is PgTargetFactKeys.ConfigWorkMem or PgTargetFactKeys.PostureSynchronousCommit);
        Assert.Equal(1.1, facts.Single(f => f.Key == PgTargetFactKeys.ConfigRandomPageCost).Value);

        var rows = PgConfigAuditRows.Build(facts, isAurora: false).ToDictionary(r => r.Setting, r => r.Status);
        Assert.Equal("unknown", rows["work_mem"]);
        Assert.Equal("unknown", rows["synchronous_commit"]);
        Assert.NotEqual("unknown", rows["random_page_cost"]);
    }
}
