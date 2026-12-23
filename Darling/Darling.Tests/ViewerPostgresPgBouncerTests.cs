/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>#12844: the rows and show rules of the Viewer's PgBouncer sub-tab.</summary>
public sealed class ViewerPostgresPgBouncerTests
{
    private const string None = "\u2014";

    private static DarlingPgBouncerReader.PoolRow Pool(string database, long? waiting, long? waitUs, bool? paused = null, string? mode = "session") =>
        new(DateTime.UtcNow, "a:6432", false, null, null, database, "u", mode, 1, waiting, waitUs, 2, 3, 0, 0, 0, null, null, 20, paused);

    [Fact]
    public void PoolsKeepTheirOrderSayPausedAndDashWhatIsMissing()
    {
        var rows = PgDisplay.BouncerPools([Pool("z", 0, null, paused: true), Pool("a", null, null, mode: null)]);

        Assert.Equal(["z", "a"], rows.Select(r => r.Database));
        Assert.Equal("session, paused", rows[0].Mode);
        Assert.Equal((None, None, None, None), (rows[1].Mode, rows[1].Waiting, rows[1].Longest, rows[1].Host));
        Assert.Equal((0L, 2L, 20L), (rows[0].WaitingSort, rows[0].ServersSort, rows[0].SizeSort));
    }

    [Fact]
    public void APoolWarnsOnlyWithAClientWaitingTenSecondsOrMore()
    {
        var rows = PgDisplay.BouncerPools(
            [Pool("a", 1, 10_000_000), Pool("b", 1, 9_999_999), Pool("c", 0, 20_000_000), Pool("d", null, 20_000_000)]);

        Assert.Equal([true, false, false, false], rows.Select(r => r.IsWarning));
    }

    [Fact]
    public void TheOtherClientsRowNamesItselfAndAConsoleSaysOkOrItsMessage()
    {
        var clients = PgDisplay.BouncerClients([new("a:6432", null, null, null, null, null, 7, null, true)]);
        var consoles = PgDisplay.BouncerConsoles(
        [
            new("a:6432", "ok", null, "1.23", 3, 100, 20, DateTime.UtcNow),
            new("b:6432", "refused_login", "password authentication failed", null, null, null, null, DateTime.UtcNow),
        ]);

        Assert.Equal(("All other groups", None, 7L), (clients[0].State, clients[0].Address, clients[0].ClientsSort));
        Assert.Equal(["OK", "password authentication failed"], consoles.Select(c => c.Status));
        Assert.Equal((None, None), (consoles[1].Clients, consoles[1].Limit));
    }

    [Theory]
    [InlineData(false, 0, false)]
    [InlineData(true, 0, true)]
    [InlineData(false, 1, true)]
    public void TheTabShowsForAnAddressOrForRows(bool hasAddress, int rows, bool shown) =>
        Assert.Equal(shown, PgDisplay.BouncerShows(hasAddress, rows));

    [Fact]
    public void TheAddressColumnShowsOnlyForMoreThanOneAddress()
    {
        Assert.False(PgDisplay.BouncerAddressColumnShown(["a:6432", "a:6432"]));
        Assert.True(PgDisplay.BouncerAddressColumnShown(["a:6432", "b:6432"]));
    }
}
