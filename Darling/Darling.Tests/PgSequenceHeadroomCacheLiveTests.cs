/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12052: the alert sweep runs every 30 seconds and the sequence collector once a day, so the sweep reads the week of captures again only
/// when the server's newest capture moved. Driven through the worker's own read helper over a live store.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class PgSequenceHeadroomCacheLiveTests
{
    [Fact]
    public async Task ASecondSweepWithNoNewCapture_DoesNotReadTheTableAgain_AndANewCaptureIsRead()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the sequence headroom cache test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        const int serverId = 912054;
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, "seqcap-cache", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task InsertAsync(long last, DateTime at) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_sequence_capacity
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, sequence_name, owner_schema, owner_table, owner_column,
     owner_kind, column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable)
VALUES ($1, $2, 912054, 'seqcap-cache', 'appdb', 'public', 'orders_id_seq', 'public', 'orders', 'id', 'serial', 'integer', 'bigint', $3, 1, 9223372036854775807, 1, false, true)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), last);

        await InsertAsync(2_100_000_000, now.AddMinutes(-5));

        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
        {
            StoreForTests = source,
        };
        var runtime = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "seqcap-cache", Host = "seqcap-cache" },
            ConnectionString = "Host=unused",
            Target = new CollectorTargetInfo(),
            StorageName = "seqcap-cache",
            ServerId = serverId,
        };
        var snapshot = new AlertServerSnapshot("912054", "seqcap-cache", true, null, null, false, false, null) { ServerId = serverId };
        var adapter = new DarlingPostgresAlertReadAdapter(source);
        var read = typeof(DarlingWorker).GetMethod("ReadPgSequenceHeadroomIsolatedAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
        async Task<List<PostgresSequenceAlertInfo>> SweepAsync() =>
            (await (Task<List<PostgresSequenceAlertInfo>?>)read.Invoke(worker, new object[] { adapter, runtime, snapshot, ct })!)!;

        Assert.Single(await SweepAsync());

        /* The stored value changes under the same capture time. A sweep that read the table again would see a healthy key. */
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_sequence_capacity SET last_value = 5 WHERE server_id = 912054");
        Assert.Single(await SweepAsync());

        /* A new capture moves the newest collection_time, so the next sweep reads again and grades the new value. */
        await InsertAsync(5, now.AddMinutes(-1));
        Assert.Empty(await SweepAsync());
    }
}
