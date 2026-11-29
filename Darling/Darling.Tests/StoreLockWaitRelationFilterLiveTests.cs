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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres. */
/// <summary>
/// #10026: the relation filter of <c>get_store_lock_waits</c> finds a wait whether it is written <c>schema.name</c> or as the bare name.
/// A stored relation is <c>schema.name</c> when the sweep resolved it from the lock's oid and the bare name when the log's CONTEXT line
/// named it, so the rows of one store carry both forms, and a filter written the way the parameter doc says must find each.
/// </summary>
[Collection("live-postgres")]
public sealed class StoreLockWaitRelationFilterLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The window's end, fixed so no read depends on the clock.</summary>
    private const string AsOf = "2026-06-01T12:00:00Z";

    /// <summary>
    /// The stored rows, by the relation text they carry: a wait the log named without a schema, the same table resolved from its oid
    /// under two schemas, a different table whose name only ends the same way, and a wait with no relation at all.
    /// </summary>
    private static readonly string?[] StoredRelations =
    [
        "query_tag_sightings",
        "collect.query_tag_sightings",
        "other.query_tag_sightings",
        "collect.query_tag_sightings_extra",
        "collect.old_query_tag_sightings",
        null,
    ];

    private static async Task InsertAsync(NpgsqlConnection owner, int index, string? relation, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.store_lock_waits
    (wait_started_at, captured_at, waiter_pid, waiter_role, waiter_application, holder_pids, holder_roles, holder_applications,
     lock_mode, lock_object, relation_name, duration_ms, outcome)
VALUES ($1, $1, $2, 'waiter', 'app', '{1}', '{holder}', '{app}', 'ShareLock', 'transaction 1', $3, 6000, 'granted')", owner);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = new DateTime(2026, 6, 1, 11, index, 0, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = 100 + index });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)relation ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The relations of the waits one filter returns, oldest first, or <c>none</c> when the read returns no wait.</summary>
    private static async Task<string> FoundByAsync(NpgsqlDataSource dataSource, string? filter, CancellationToken ct)
    {
        var json = await DarlingMcpStoreLockWaitTools.GetStoreLockWaits(dataSource, 24, 50, null, filter, AsOf, lcMessagesOverride: "en_US.UTF-8", ct);
        using var document = JsonDocument.Parse(json);
        if (document.RootElement.GetProperty("status").GetString() != "lock_waits")
        {
            return "none";
        }

        return string.Join(", ", document.RootElement.GetProperty("waits").EnumerateArray()
            .Reverse()
            .Select(w => w.GetProperty("relation").ValueKind == JsonValueKind.Null ? "(null)" : w.GetProperty("relation").GetString()));
    }

    [Fact]
    public async Task ASchemaQualifiedAndABareFilter_BothFindTheWait_AndAQualifiedOneKeepsTheOtherSchemaApart()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #10026 relation filter test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var owner = new NpgsqlConnection(scratch.ConnectionString);
        await owner.OpenAsync(ct);
        await PgMigrations.MigrateAsync(owner, ct);
        for (var i = 0; i < StoredRelations.Length; i++)
        {
            await InsertAsync(owner, i, StoredRelations[i], ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* The filter, and the relations it finds. A qualified filter finds its own schema's rows and the rows the log named without a schema;
           a bare filter finds every schema's table of that name and the bare rows; a name that only ends the same way finds nothing. */
        var found = new Dictionary<string, string>();
        foreach (var filter in new[]
        {
            "collect.query_tag_sightings",
            "other.query_tag_sightings",
            "query_tag_sightings",
            "collect.query_tag_sightings_extra",
            "sightings",
            "missing.query_tag_sightings_extra",
        })
        {
            found[filter] = await FoundByAsync(dataSource, filter, ct);
        }

        Assert.Equal(
            new Dictionary<string, string>
            {
                ["collect.query_tag_sightings"] = "query_tag_sightings, collect.query_tag_sightings",
                ["other.query_tag_sightings"] = "query_tag_sightings, other.query_tag_sightings",
                ["query_tag_sightings"] = "query_tag_sightings, collect.query_tag_sightings, other.query_tag_sightings",
                ["collect.query_tag_sightings_extra"] = "collect.query_tag_sightings_extra",
                ["sightings"] = "none",
                ["missing.query_tag_sightings_extra"] = "none",
            },
            found);

        /* No filter reads every row, the one with no relation too. */
        Assert.Equal(
            "query_tag_sightings, collect.query_tag_sightings, other.query_tag_sightings, collect.query_tag_sightings_extra, collect.old_query_tag_sightings, (null)",
            await FoundByAsync(dataSource, null, ct));
    }
}
