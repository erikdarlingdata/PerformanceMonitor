﻿/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// Live check of the migrated store's catalog that used to read the migration source text (#12489 split that file):
/// the <c>collection_log</c> indexes.
/// </summary>
public sealed class CollectionLogIndexesLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// The indexes <c>CollectorLastRunSql</c> orders by (the Viewer's collector last-run read) exist on a migrated store: the
    /// time index and the watermark index on <c>collect.collection_log</c>. This replaces a check that read the migration
    /// source text for their DDL.
    /// </summary>
    [Fact]
    public async Task CollectionLog_HasTheTimeAndWatermarkIndexes_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run this live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var indexes = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var command = new NpgsqlCommand(
            "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'collection_log' AND schemaname IN ('collect', 'public')", connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                indexes[reader.GetString(0)] = reader.GetString(1);
            }
        }

        Assert.Contains("(server_id, collection_time)", indexes["idx_collection_log_time"], StringComparison.Ordinal);
        Assert.Contains("(server_id, collector_name, collection_time DESC)", indexes["idx_collection_log_watermark"], StringComparison.Ordinal);
    }
}
