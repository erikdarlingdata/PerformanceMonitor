/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Live, end-to-end proof of the #4348 one-time scrub against real rows in both target tables, including a
/// compressed <c>pg_blocking_edges</c> chunk.
///
/// <para><b>#1776 own-store</b> — mints its own scratch database (<see cref="ScratchPostgres"/>) rather than
/// sharing the live fixture, the same reason <c>PgSettingScrubLiveTests</c> does: it creates its own
/// hypertable/compression shape on <c>collect.pg_blocking_edges</c>, which the shared fixture must never
/// inherit from a test.</para>
/// </summary>
public sealed class PgStatementTextScrubLiveTests
{
    private const int ServerA = -444501;
    private const int ServerB = -444502;
    private static readonly DateTime Day = DateTime.SpecifyKind(new DateTime(2026, 1, 1, 0, 0, 0), DateTimeKind.Unspecified);
    private static readonly DateTime OtherDay = DateTime.SpecifyKind(new DateTime(2026, 1, 2, 0, 0, 0), DateTimeKind.Unspecified);

    /// <summary>The first of two days inside one WIDENED (2-day) chunk — proving the #4383 chunk-range
    /// enumeration expands a chunk that is not exactly one day long to every calendar day it overlaps,
    /// not just the one its <c>range_start</c> falls on.</summary>
    private static readonly DateTime WideChunkDayOne = DateTime.SpecifyKind(new DateTime(2026, 2, 10, 0, 0, 0), DateTimeKind.Unspecified);
    private static readonly DateTime WideChunkDayTwo = DateTime.SpecifyKind(new DateTime(2026, 2, 11, 0, 0, 0), DateTimeKind.Unspecified);

    private const string Secret = "ALTER ROLE app PASSWORD 'secret-x'";
    private const string WiderOnly = "SELECT * FROM OPENDATASOURCE('SQLNCLI', 'Data Source=x').db.dbo.t";
    private const string Neighbor = "SELECT * FROM t WHERE password_changed_at > $1";
    private const string StampedFingerprint = "00000000-0000-0000-0000-00000000000b";

    [Fact]
    public async Task TheScrubReplacesMatchingRows_LeavesNeighborsUntouched_SetsTheMarker_AndTheSecondRunChangesNothing()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #4348 statement-text scrub (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);

        await using (var setupConnection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await setupConnection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(setupConnection, ct);

            Assert.True(await TimescaleSupport.TryEnableAsync(setupConnection, null, ct),
                "the dev fixture is expected to have TimescaleDB installed");
            await ExecAsync(setupConnection, "SELECT create_hypertable('collect.pg_blocking_edges', by_range('collection_time', INTERVAL '1 days'), if_not_exists => true)", ct);
            await ExecAsync(setupConnection, "ALTER TABLE collect.pg_blocking_edges SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id')", ct);

            /* collect.pg_statement_text — matching + neighbor row, for two servers. */
            await InsertStatementTextAsync(setupConnection, ServerA, 1001, Secret, ct);
            await InsertStatementTextAsync(setupConnection, ServerA, 1002, Neighbor, ct);
            await InsertStatementTextAsync(setupConnection, ServerB, 2001, Secret, ct);
            await InsertStatementTextAsync(setupConnection, ServerB, 2002, Neighbor, ct);

            /* collect.pg_blocking_edges — matching + neighbor row, for two servers across two days (two
               chunks), so the per-(server, day) candidate read is exercised on more than one group. */
            await InsertBlockingEdgeAsync(setupConnection, ServerA, Day, 1, Secret, Neighbor, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerA, Day, 2, Neighbor, Neighbor, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerB, Day, 3, Secret, Neighbor, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerB, Day, 4, Neighbor, Neighbor, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerA, OtherDay, 5, Secret, Neighbor, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerB, OtherDay, 6, Secret, Neighbor, ct);

            /* Widen the chunk interval so the next two rows land in ONE chunk spanning both
               WideChunkDayOne and WideChunkDayTwo — the #4383 chunk-range enumeration must expand that
               single chunk's range to both calendar days, not just the day its range_start falls on. */
            await ExecAsync(setupConnection, "SELECT set_chunk_time_interval('collect.pg_blocking_edges', INTERVAL '2 days')", ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerA, WideChunkDayOne, 7, Secret, Neighbor, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerA, WideChunkDayTwo, 8, Secret, Neighbor, ct);

            await ExecAsync(setupConnection, "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('collect.pg_blocking_edges') c", ct);

            Assert.True(await ContainsSecretAsync(setupConnection, ct), "seeding failed to plant the secret this test exists to catch");
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var first = await PgStatementTextScrub.RunAsync(postgres, logger: null, ct);
        Assert.False(first.AlreadyDone);
        Assert.Equal(2, first.StatementTextRowsUpdated);
        Assert.Equal(6, first.BlockingEdgesRowsUpdated);

        await using var verifyConnection = new NpgsqlConnection(scratch.ConnectionString);
        await verifyConnection.OpenAsync(ct);

        Assert.False(await ContainsSecretAsync(verifyConnection, ct), "the raw statement text survived the scrub");

        /* Matching rows became the placeholder. */
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerA, 1001, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerB, 2001, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 1, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerB, 3, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 5, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerB, 6, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 7, ct));
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 8, ct));

        /* Neighbor rows are byte-identical. */
        Assert.Equal(Neighbor,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerA, 1002, ct));
        Assert.Equal(Neighbor,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerB, 2002, ct));
        Assert.Equal(Neighbor,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 2, ct));
        Assert.Equal(Neighbor,
            await ScalarTextAsync(verifyConnection, "SELECT blocking_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 1, ct));

        /* The marker equals ScrubVersion. */
        var markerValue = await ScalarTextAsync(
            verifyConnection,
            "SELECT state_value FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
            DarlingObservability.FleetServerId, PgStatementTextScrub.StateCollectorName, PgStatementTextScrub.ScrubVersionStateKey, ct);
        Assert.Equal(PgStatementTextScrub.ScrubVersion.ToString(CultureInfo.InvariantCulture), markerValue);

        /* A second run changes 0 rows. */
        var second = await PgStatementTextScrub.RunAsync(postgres, logger: null, ct);
        Assert.True(second.AlreadyDone);
        Assert.Equal(0, second.StatementTextRowsUpdated);
        Assert.Equal(0, second.BlockingEdgesRowsUpdated);
    }

    /// <summary>#4383 own-store, no TimescaleDB at all — deliberately never calls <c>CREATE EXTENSION</c>,
    /// so <c>timescaledb_information.chunks</c> does not exist on this database. Proves the guard added for
    /// #4348: without it the chunk-days read throws 42P01, the caller's catch marks every server failed,
    /// and the marker is never written, so the scrub retries forever on a plain-PostgreSQL store. With the
    /// guard, the run takes the plain-table fallback, masks the seeded row, and sets the marker on the
    /// first run.</summary>
    [Fact]
    public async Task TheScrubCompletesAndSetsTheMarker_OnAStoreWithoutTimescaleDB()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #4383 no-TimescaleDB statement-text scrub (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);

        await using (var setupConnection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await setupConnection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(setupConnection, ct);

            /* Deliberately no TimescaleDB.TryEnableAsync / CREATE EXTENSION / create_hypertable here —
               this store must never see timescaledb_information.chunks. */
            await InsertBlockingEdgeAsync(setupConnection, ServerA, Day, 101, Secret, Neighbor, ct);

            Assert.True(await ContainsSecretAsync(setupConnection, ct), "seeding failed to plant the secret this test exists to catch");
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var first = await PgStatementTextScrub.RunAsync(postgres, logger: null, ct);
        Assert.False(first.AlreadyDone);
        Assert.Equal(1, first.BlockingEdgesRowsUpdated);

        await using var verifyConnection = new NpgsqlConnection(scratch.ConnectionString);
        await verifyConnection.OpenAsync(ct);

        Assert.False(await ContainsSecretAsync(verifyConnection, ct), "the raw statement text survived the scrub on a store without TimescaleDB");
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 101, ct));

        var markerValue = await ScalarTextAsync(
            verifyConnection,
            "SELECT state_value FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
            DarlingObservability.FleetServerId, PgStatementTextScrub.StateCollectorName, PgStatementTextScrub.ScrubVersionStateKey, ct);
        Assert.Equal(PgStatementTextScrub.ScrubVersion.ToString(CultureInfo.InvariantCulture), markerValue);
    }

    /// <summary>The stored-text scrub keeps its version 1 pattern (Erik's ruling, 2026-10-06: no stored row is
    /// rewritten by the wider statement filter). With no marker, a stored statement text and a stored blocking
    /// edge that only the wider shared pattern names stay byte-identical after the scrub, while a row the
    /// version 1 pattern names is withheld as on dev. The seed is first checked against both patterns so the
    /// pin cannot pass vacuously.</summary>
    [Fact]
    public async Task TheScrubKeepsItsVersionOnePattern_AWiderOnlyRowIsUntouched_AndAVersionOneRowIsWithheld()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #4348 frozen-pattern statement-text scrub (it mints its own scratch database).");

        Assert.Equal(1, PgStatementTextScrub.ScrubVersion);

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);

        await using (var setupConnection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await setupConnection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(setupConnection, ct);

            /* Named by the wider shared pattern only (a linked-source function the version 1 pattern lacks). */
            Assert.False(await MatchesAsync(setupConnection, WiderOnly, PgStatementTextScrub.Version1Pattern, ct),
                "the seeded wider-only statement must not match the version 1 pattern");
            Assert.True(await MatchesAsync(setupConnection, WiderOnly, PerformanceMonitor.Common.SensitiveStatements.Pattern, ct),
                "the seeded wider-only statement must match the wider shared pattern");
            Assert.True(await MatchesAsync(setupConnection, Secret, PgStatementTextScrub.Version1Pattern, ct));

            await InsertStatementTextAsync(setupConnection, ServerA, 3001, WiderOnly, ct);
            await InsertStatementTextAsync(setupConnection, ServerA, 3002, Secret, ct);
            await InsertBlockingEdgeAsync(setupConnection, ServerA, Day, 301, WiderOnly, Secret, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var run = await PgStatementTextScrub.RunAsync(postgres, logger: null, ct);
        Assert.False(run.AlreadyDone);
        Assert.Equal(1, run.StatementTextRowsUpdated);
        Assert.Equal(1, run.BlockingEdgesRowsUpdated);

        await using var verifyConnection = new NpgsqlConnection(scratch.ConnectionString);
        await verifyConnection.OpenAsync(ct);

        var placeholder = PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText;
        Assert.Equal(WiderOnly,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerA, 3001, ct));
        Assert.Equal(placeholder,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerA, 3002, ct));
        Assert.Equal(WiderOnly,
            await ScalarTextAsync(verifyConnection, "SELECT blocked_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 301, ct));
        Assert.Equal(placeholder,
            await ScalarTextAsync(verifyConnection, "SELECT blocking_query FROM collect.pg_blocking_edges WHERE server_id = $1 AND collection_id = $2", ServerA, 301, ct));

        var markerValue = await ScalarTextAsync(
            verifyConnection,
            "SELECT state_value FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3",
            DarlingObservability.FleetServerId, PgStatementTextScrub.StateCollectorName, PgStatementTextScrub.ScrubVersionStateKey, ct);
        Assert.Equal("1", markerValue);
    }

    /// <summary>A withheld statement carries no fingerprint (#12181): a stamped row the scrub replaces with the placeholder has none afterwards, and a
    /// stamped neighbour keeps its fingerprint.</summary>
    [Fact]
    public async Task TheScrubClearsTheFingerprintOfARowItReplaces_AndKeepsTheFingerprintOfANeighbor()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #12181 statement-text scrub fingerprint reset (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);

        await using (var setupConnection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await setupConnection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(setupConnection, ct);

            await InsertStatementTextAsync(setupConnection, ServerA, 4001, Secret, ct);
            await InsertStatementTextAsync(setupConnection, ServerA, 4002, Neighbor, ct);
            await ExecAsync(setupConnection, "UPDATE collect.pg_statement_text SET statement_fingerprint = '" + StampedFingerprint + "' WHERE server_id = " + ServerA.ToString(CultureInfo.InvariantCulture), ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var run = await PgStatementTextScrub.RunAsync(postgres, logger: null, ct);
        Assert.Equal(1, run.StatementTextRowsUpdated);

        await using var verifyConnection = new NpgsqlConnection(scratch.ConnectionString);
        await verifyConnection.OpenAsync(ct);

        const string fingerprintSql = "SELECT statement_fingerprint::text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2";
        Assert.Equal(PerformanceMonitor.Collectors.PgSensitiveStatementFilter.PlaceholderText,
            await ScalarTextAsync(verifyConnection, "SELECT query_text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", ServerA, 4001, ct));
        Assert.Null(await ScalarTextAsync(verifyConnection, fingerprintSql, ServerA, 4001, ct));
        Assert.Equal(StampedFingerprint, await ScalarTextAsync(verifyConnection, fingerprintSql, ServerA, 4002, ct));
    }

    private static async Task<bool> MatchesAsync(NpgsqlConnection connection, string text, string pattern, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT $1::text ~* $2::text", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = text });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = pattern });
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<bool> ContainsSecretAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var countCommand = new NpgsqlCommand(
            "SELECT count(*) FROM collect.pg_statement_text WHERE query_text = $1", connection);
        countCommand.Parameters.AddWithValue(Secret);
        var statementCount = (long)(await countCommand.ExecuteScalarAsync(ct))!;
        await countCommand.DisposeAsync();

        var edgesCommand = new NpgsqlCommand(
            "SELECT count(*) FROM collect.pg_blocking_edges WHERE blocked_query = $1 OR blocking_query = $1", connection);
        edgesCommand.Parameters.AddWithValue(Secret);
        var edgesCount = (long)(await edgesCommand.ExecuteScalarAsync(ct))!;
        await edgesCommand.DisposeAsync();

        return statementCount > 0 || edgesCount > 0;
    }

    private static async Task<string?> ScalarTextAsync(
        NpgsqlConnection connection, string sql, int serverId, long key, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = key });
        var result = await command.ExecuteScalarAsync(ct);
        return result as string;
    }

    private static async Task<string?> ScalarTextAsync(
        NpgsqlConnection connection, string sql, int serverId, string collectorName, string stateKey, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = collectorName });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = stateKey });
        var result = await command.ExecuteScalarAsync(ct);
        return result as string;
    }

    private static async Task InsertStatementTextAsync(
        NpgsqlConnection connection, int serverId, long queryId, string queryText, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen) " +
            "VALUES ($1, $2, $3, now()::timestamp, now()::timestamp)", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = queryId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = queryText });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertBlockingEdgeAsync(
        NpgsqlConnection connection, int serverId, DateTime day, long collectionId, string blockedQuery, string blockingQuery,
        CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.pg_blocking_edges (
    collection_id, collection_time, server_id, server_name, blocked_query, blocking_query)
VALUES ($1, $2, $3, $4, $5, $6)", connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = collectionId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = day });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = "server-" + serverId.ToString(CultureInfo.InvariantCulture) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = blockedQuery });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = blockingQuery });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
