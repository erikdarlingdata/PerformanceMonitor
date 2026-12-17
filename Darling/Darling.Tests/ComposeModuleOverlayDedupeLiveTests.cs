/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9960: the module overlay <c>m_last</c> dedupes per server inside each server's range read before the outer global
/// <c>DISTINCT ON</c>. This runs the compiler's CTE and the CTE as it was before #9960 (kept below as the oracle) over one store and
/// asserts the same rows: several collections per handle, a rename inside the overlay (the newest name wins), two registry rows whose
/// stored rows share one historical server_name (they must still collapse to one row per handle, which only the outer
/// <c>DISTINCT ON</c> does), handles reused by another server, rows older than the overlay, and NULL and empty handles.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and
   DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class ComposeModuleOverlayDedupeLiveTests
{
    /// <summary>The m_last CTE as the compiler emitted it before #9960: one global DISTINCT ON over every row of each server's read.</summary>
    private const string OldMLast =
        "WITH m_last AS MATERIALIZED (\n"
        + "    SELECT DISTINCT ON (rows_ps.server_name, rows_ps.sql_handle)\n"
        + "           rows_ps.server_name, rows_ps.sql_handle, rows_ps.object_name, rows_ps.schema_name, rows_ps.database_name\n"
        + "    FROM collect.servers AS srv\n"
        + "    CROSS JOIN LATERAL (\n"
        + "        SELECT p.collection_time\n"
        + "        FROM collect.procedure_stats AS p\n"
        + "        WHERE p.server_id = srv.server_id\n"
        + "          AND p.collection_time >= $1\n"
        + "          AND p.collection_time <= $2\n"
        + "        ORDER BY p.collection_time DESC\n"
        + "        LIMIT 1\n"
        + "    ) AS last_ps\n"
        + "    CROSS JOIN LATERAL (\n"
        + "        SELECT ps.server_name, ps.sql_handle, ps.object_name, ps.schema_name, ps.database_name, ps.collection_time\n"
        + "        FROM collect.procedure_stats AS ps\n"
        + "        WHERE ps.server_id = srv.server_id\n"
        + "          AND ps.collection_time >= LEAST(last_ps.collection_time, $3)\n"
        + "          AND ps.collection_time >= $1\n"
        + "          AND ps.collection_time <= $2\n"
        + "          AND ps.sql_handle IS NOT NULL\n"
        + "          AND ps.sql_handle <> ''\n"
        + "        OFFSET 0\n"
        + "    ) AS rows_ps\n"
        + "    ORDER BY rows_ps.server_name, rows_ps.sql_handle, rows_ps.collection_time DESC\n"
        + ")\n";

    private const string ReadMLast =
        "SELECT server_name, sql_handle, object_name, schema_name, database_name FROM m_last\n"
        + "ORDER BY server_name, sql_handle, object_name, schema_name, database_name";

    private const string Panel =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"bar\"}";

    private static readonly DateTime Anchor = new(2026, 1, 5, 12, 37, 21, DateTimeKind.Utc);

    [Fact]
    public async Task TheCompilersMLast_HoldsTheRowsOfTheGlobalDistinctOn_AcrossTheOverlay()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #9960 module overlay live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, -9960001, "OvlOne", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, -9960002, "OvlTwo", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, -9960003, "OvlThree", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, -9960004, "OvlFour", ct);

            await SeedAsync(connection, ct);

            var compiled = Compile(Anchor.AddMinutes(-30));
            var newCte = compiled.Sql[..(compiled.Sql.IndexOf("\n),\n", StringComparison.Ordinal) + 2)] + "\n";
            Assert.StartsWith("WITH m_last AS MATERIALIZED (", newCte, StringComparison.Ordinal);
            Assert.NotEqual(OldMLast, newCte, StringComparer.Ordinal);

            var oldRows = await RunAsync(scratch.ConnectionString, OldMLast, compiled, ct);
            var newRows = await RunAsync(scratch.ConnectionString, newCte, compiled, ct);
            Assert.Equal(oldRows, newRows);

            /* The rows are what the seed says. */
            var rows = JsonNode.Parse(newRows)!.AsArray();
            string? Name(string server, string handle) => rows
                .Where(r => (string?)r!["server_name"] == server && (string?)r["sql_handle"] == handle)
                .Select(r => (string?)r!["object_name"]).SingleOrDefault();

            /* Several collections per handle read once, a rename reads its newest name. */
            Assert.Equal("usp_a_v2", Name("OvlOne", "0xA"));
            Assert.Equal("usp_b_new", Name("OvlOne", "0xB"));
            /* A handle another server reuses stays one row per server_name. */
            Assert.Equal("usp_two_a", Name("OvlTwo", "0xA"));
            /* Two registry rows with one historical server_name collapse to the newest row of the pair. */
            Assert.Equal("usp_from_four", Name("OldShared", "0xS"));
            /* A handle seen only before the overlay, a NULL handle and an empty handle read nothing. */
            Assert.Null(Name("OvlOne", "0xOLD"));
            Assert.DoesNotContain(rows, r => (string?)r!["object_name"] == "usp_null" || (string?)r["object_name"] == "usp_empty");
            Assert.Equal(4, rows.Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static ComposeCompiled Compile(DateTime through)
    {
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(Panel)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);
        var context = new ComposeRunContext(
            null, Anchor.AddHours(-24), Anchor, ComposeRunContext.NoVariables, RollupAvailability.None, Anchor, RollupCoverage.Unknown,
            ModuleMapThrough: through);
        var (compiled, error) = ComposeCompiler.Compile(plan!, context);
        Assert.True(error is null, error);
        Assert.Contains("LEAST(last_ps.collection_time, $3)", compiled!.Sql, StringComparison.Ordinal);
        return compiled;
    }

    /// <summary>Runs a CTE prefix and reads m_last from it, binding the compiled statement's window start, window end and floor ($1 to $3).</summary>
    private static async Task<string> RunAsync(string connectionString, string cte, ComposeCompiled compiled, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(cte + ReadMLast, connection);
        foreach (var parameter in compiled.Parameters.Take(3))
        {
            command.Parameters.Add(parameter.Clone());
        }

        var rows = new JsonArray();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var row = new JsonObject();
            for (var c = 0; c < reader.FieldCount; c++)
            {
                row[reader.GetName(c)] = reader.IsDBNull(c) ? null : ComposePanelRunner.BucketAwareJson(reader.GetName(c), reader.GetValue(c));
            }

            rows.Add(row);
        }

        return rows.ToJsonString();
    }

    /// <summary>The overlay starts 40 minutes before the anchor (the map's watermark, 30 minutes back, less the 10 minute slack), and
    /// every server's last collection is 5 minutes back (10 for the first of the two servers that share a name), so the overlay reads the rows
    /// at -35, -20, -10 and -5 minutes.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var id = 99600000L;
        async Task Row(int serverId, string serverName, string? handle, string objectName, int minutesBack)
        {
            await using var command = new NpgsqlCommand(@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'Db', 'dbo', $5, $6, 1, 1, 1, 300)", connection);
            command.Parameters.AddWithValue(++id);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(Anchor.AddMinutes(-minutesBack), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(serverName);
            command.Parameters.AddWithValue(objectName);
            command.Parameters.AddWithValue(handle is null ? DBNull.Value : handle);
            await command.ExecuteNonQueryAsync(ct);
        }

        /* One server: 0xA renamed at the last collection, 0xB renamed in the middle one, 0xOLD seen three hours back only. */
        await Row(-9960001, "OvlOne", "0xA", "usp_a", 35);
        await Row(-9960001, "OvlOne", "0xA", "usp_a", 20);
        await Row(-9960001, "OvlOne", "0xA", "usp_a_v2", 5);
        await Row(-9960001, "OvlOne", "0xB", "usp_b_old", 35);
        await Row(-9960001, "OvlOne", "0xB", "usp_b_new", 20);
        await Row(-9960001, "OvlOne", "0xB", "usp_b_new", 5);
        await Row(-9960001, "OvlOne", "0xOLD", "usp_old", 180);
        await Row(-9960001, "OvlOne", null, "usp_null", 5);
        await Row(-9960001, "OvlOne", string.Empty, "usp_empty", 5);

        /* Another server reuses 0xA for its own module. */
        await Row(-9960002, "OvlTwo", "0xA", "usp_two_a", 35);
        await Row(-9960002, "OvlTwo", "0xA", "usp_two_a", 5);

        /* Two registry rows whose stored rows carry one historical name: the newest of the pair wins across both. */
        await Row(-9960003, "OldShared", "0xS", "usp_from_three", 10);
        await Row(-9960004, "OldShared", "0xS", "usp_from_four", 5);
        await Row(-9960004, "OldShared", "0xS", "usp_from_four_early", 35);
    }
}
