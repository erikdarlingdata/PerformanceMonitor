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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Every read of the server registry hands back both major versions, the engine kind and the edition of its own row.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ServerRegistryReadsRowsLiveTests
{
    [Fact]
    public async Task EachRegistryRead_CarriesEachServersEngineAndVersions()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, sql_major_version, sql_engine_edition, postgres_major_version)
VALUES (1, 'a-sql', 'a-sql', TRUE, 'sqlserver', 16, 3, NULL), (2, 'b-pg', 'b-pg', TRUE, 'aurora-postgres', NULL, 0, 17)");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (1, 'a-sql', 'a-sql'), (2, 'b-pg', 'b-pg')");
        /* The settings row marks the store as seeded: without it the managed read falls back to the observed one. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING");

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var expected = new (int, string?, int?, int?, int?)[] { (1, "sqlserver", 16, 3, null), (2, "aurora-postgres", null, 0, 17) };

        Assert.Equal(expected, (await viewer.GetServersAsync(ct))
            .Select(s => (s.ServerId, s.EngineKind, s.SqlMajorVersion, (int?)s.EngineEdition, s.PostgresMajorVersion)));
        Assert.Equal(expected, (await viewer.GetConfigManagedServersAsync(ct))!
            .Select(s => (s.ServerId, s.EngineKind, s.SqlMajorVersion, (int?)s.EngineEdition, s.PostgresMajorVersion)));
        Assert.Equal(expected, (await DarlingDataReader.GetServerListAsync(postgres, ct))
            .Select(s => (s.ServerId, s.EngineKind, s.SqlMajorVersion, s.SqlEngineEdition, s.PostgresMajorVersion)));
    }
}
