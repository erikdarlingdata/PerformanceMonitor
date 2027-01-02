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
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the replication slots collector returns (#14673), from a stand-in slot view and stand-in WAL positions.</summary>
/* #1776 own-store: each test makes its own database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class PgReplicationSlotsCollectorRowsLiveTests
{
    [Fact]
    public async Task OnAPrimary_EachSlotHasItsStatusBothAgesAndTheWalItHoldsBack()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);
        await ExecuteAsync(connection, "INSERT INTO stand_in.wal VALUES (false, '0/9000', '0/3000', '0/5000')", ct);

        foreach (var isAurora in new[] { false, true })
        {
            var rows = await SlotsAsync(connection, isAurora, ct);

            Assert.Equal(["a_lost", "b_unbounded", "c_bounded"], rows.Select(r => r.SlotName));
            Assert.Equal(["lost", "extended", "reserved"], rows.Select(r => r.WalStatus));
            Assert.Equal([0L, 0x8000L, 0x1000L], rows.Select(r => r.RetainedWalBytes));
            Assert.Equal([-1L, -1L, 777L], rows.Select(r => r.SafeWalSizeBytes));
            Assert.Equal((-1L, -1L), (rows[0].XminAge, rows[0].CatalogXminAge));
            Assert.Equal(rows[1].CatalogXminAge + 10, rows[1].XminAge);
            Assert.Equal((-1L, rows[1].CatalogXminAge), (rows[2].XminAge, rows[2].CatalogXminAge));
        }
    }

    /// <summary>pg_current_wal_lsn() fails during recovery, as the stand-in does. An Aurora reader has the receive position only.</summary>
    [Theory]
    [InlineData("'0/3000'", 0x4000, 0x2000)]
    [InlineData("'0/6000'", 0x5000, 0x5000)]
    [InlineData("NULL", 0x4000, -1)]
    public async Task OnAStandby_TheWalHeldBackIsMeasuredFromTheReceivedOrReplayedPosition(string received, long retained, long retainedOnAurora)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenWithStandInsAsync(scratch, ct);
        await ExecuteAsync(connection, $"INSERT INTO stand_in.wal VALUES (true, NULL, {received}, '0/5000')", ct);

        foreach (var (isAurora, expected) in new[] { (false, retained), (true, retainedOnAurora) })
        {
            var rows = await SlotsAsync(connection, isAurora, ct);

            Assert.Equal([0L, expected], rows.Take(2).Select(r => r.RetainedWalBytes));
        }
    }

    private static async Task<List<PgReplicationSlotsCollector.Row>> SlotsAsync(NpgsqlConnection connection, bool isAurora, CancellationToken ct)
    {
        /* The WAL functions are the only names the statement writes with pg_catalog in front. */
        var sql = PgReplicationSlotsCollector.BuildQueryText(connection.PostgreSqlVersion.Major, isAurora)
            .Replace("pg_catalog.", "stand_in.", StringComparison.Ordinal);
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgReplicationSlotsCollector.Instance.ReadAsync(reader, null!, ct);
    }

    private static async Task<NpgsqlConnection> OpenWithStandInsAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = await OpenAsync(scratch, ct);
        /* A view, because a table cannot have a column named xmin. */
        await ExecuteAsync(connection, """
            CREATE SCHEMA stand_in;
            CREATE VIEW stand_in.pg_replication_slots AS
            SELECT s.*
            FROM jsonb_array_elements('[
                {"slot_name": "c_bounded", "slot_type": "logical", "active": true, "temporary": false, "restart_lsn": "0/8000", "wal_status": "reserved", "safe_wal_size": 777, "catalog_xmin": "30"},
                {"slot_name": "b_unbounded", "slot_type": "physical", "active": false, "temporary": false, "restart_lsn": "0/1000", "wal_status": "extended", "xmin": "20", "catalog_xmin": "30"},
                {"slot_name": "a_lost", "slot_type": "physical", "active": false, "temporary": false, "wal_status": "lost"}]') AS j (slot)
            CROSS JOIN jsonb_populate_record(NULL::pg_catalog.pg_replication_slots, j.slot) AS s;
            CREATE TABLE stand_in.wal (in_recovery boolean, written pg_lsn, received pg_lsn, replayed pg_lsn);
            CREATE FUNCTION stand_in.pg_is_in_recovery() RETURNS boolean LANGUAGE sql AS 'SELECT in_recovery FROM stand_in.wal';
            CREATE FUNCTION stand_in.pg_last_wal_receive_lsn() RETURNS pg_lsn LANGUAGE sql AS 'SELECT received FROM stand_in.wal';
            CREATE FUNCTION stand_in.pg_last_wal_replay_lsn() RETURNS pg_lsn LANGUAGE sql AS 'SELECT replayed FROM stand_in.wal';
            CREATE FUNCTION stand_in.pg_current_wal_lsn() RETURNS pg_lsn LANGUAGE plpgsql AS $$
            BEGIN
                IF (SELECT in_recovery FROM stand_in.wal) THEN RAISE EXCEPTION 'recovery is in progress'; END IF;
                RETURN (SELECT written FROM stand_in.wal);
            END $$;
            SET search_path = stand_in, pg_catalog;
            """, ct);
        return connection;
    }
}
