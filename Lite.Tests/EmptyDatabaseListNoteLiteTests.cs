/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// A per-database run whose database list comes back empty records SUCCESS with 0 rows. Without a note that reads
/// as "nothing ran". Two things empty the list on an Azure SQL Database logical server: every user database is
/// monitored as its own server (the long-query read leaves those to their own registrations), or every database is
/// excluded. The run keeps SUCCESS and carries a note that says why nothing was read (#4961).
///
/// <para>The runs below go through the real per-database loop of the definition runner with the database list as
/// the only hook. An empty list opens no database connection, so no fake reader is needed.</para>
/// </summary>
public sealed class EmptyDatabaseListNoteLiteTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];

    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _configDir;

    public EmptyDatabaseListNoteLiteTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(_configDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    /* ── the shared notes ── */

    [Theory]
    [InlineData(EmptyDatabaseListNote.EverySeparatelyMonitored)]
    [InlineData(EmptyDatabaseListNote.EveryExcluded)]
    public void AServerWhoseEveryRunCarriesTheNote_ReadsItWithItsRunCount_AndNoQualifier(string note)
    {
        /* index_object_stats is a collector the health bands expect to find user databases for, so the missing
           qualifier comes from the note, not from the collector being left out of that list. */
        Assert.True(CollectorHealthClassifier.ExpectsUserDatabases("index_object_stats"));
        Assert.DoesNotContain(CollectorHealthClassifier.EmptyEnumerationMarker, note, StringComparison.Ordinal);
        Assert.False(CollectorHealthClassifier.HasMeasurements(note));

        var formatted = CollectorHealthClassifier.FormatCollectionNote(
            note, noteCount: 96, totalRuns: 96, collectorName: "index_object_stats", targetHasUserDatabases: true);

        Assert.Equal(note + " (all 96 runs)", formatted);
        Assert.DoesNotContain(CollectorHealthClassifier.HasUserDatabasesQualifier, formatted, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0, 0, false, false, false, null)]
    [InlineData(0, 0, false, true, false, EmptyDatabaseListNote.EveryExcluded)]
    [InlineData(0, 0, true, true, false, EmptyDatabaseListNote.EveryExcluded)]
    [InlineData(0, 0, false, true, true, null)]
    [InlineData(2, 0, true, false, false, EmptyDatabaseListNote.EverySeparatelyMonitored)]
    [InlineData(2, 0, true, true, true, EmptyDatabaseListNote.EverySeparatelyMonitored)]
    [InlineData(2, 1, true, false, false, null)]
    [InlineData(2, 2, false, true, false, null)]
    public void TheNote_NamesTheReasonTheListEmptied_AndNothingItCannotName(
        int listed, int read, bool skipsSeparatelyMonitored, bool exclusionsConfigured, bool databaseScoped, string? expected)
    {
        Assert.Equal(expected, EmptyDatabaseListNote.For(listed, read, skipsSeparatelyMonitored, exclusionsConfigured, databaseScoped));
    }

    /* ── the run ── */

    [Fact]
    public async Task EveryUserDatabaseMonitoredAsItsOwnServer_RecordsTheRunWithItsNote()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: new[] { "alpha", "zeta" }, excludedDatabases: Array.Empty<string>());
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string> { "alpha", "zeta" });

        var written = await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Equal(EmptyDatabaseListNote.EverySeparatelyMonitored, fixture.Service.TelemetryFor(fixture.ServerId).Note);
    }

    /* A real logical server lists master beside its user databases, and the long-query trace never keeps a session
       in master (LongQueryTraceDatabases), so a list of master plus user databases that are all registered
       separately has nothing left to read either. The tests above list user databases only. */

    [Fact]
    public async Task EveryUserDatabaseMonitoredAsItsOwnServer_WithMasterListed_RecordsTheRunWithItsNote()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: new[] { "alpha", "zeta" }, excludedDatabases: Array.Empty<string>());
        var read = ListThenReadNothing(fixture, "master", "alpha", "zeta");

        var written = await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Equal(EmptyDatabaseListNote.EverySeparatelyMonitored, fixture.Service.TelemetryFor(fixture.ServerId).Note);
        Assert.Empty(read);
    }

    [Fact]
    public async Task OnlyMasterListed_WithEveryUserDatabaseExcluded_RecordsTheExcludedNote_AndReadsNothing()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: Array.Empty<string>(), excludedDatabases: new[] { "alpha", "zeta" });
        var read = ListThenReadNothing(fixture, "master");

        var written = await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Equal(EmptyDatabaseListNote.EveryExcluded, fixture.Service.TelemetryFor(fixture.ServerId).Note);
        Assert.Empty(read);
    }

    [Fact]
    public async Task OnlyMasterListed_WithNothingExcluded_StaysWithoutANote_AndReadsNothing()
    {
        /* No user database at all: nothing is monitored separately and nothing is excluded, so no note can name a reason. */
        var fixture = await BuildFixtureAsync(registeredDatabases: Array.Empty<string>(), excludedDatabases: Array.Empty<string>());
        var read = ListThenReadNothing(fixture, "master");

        var written = await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Null(fixture.Service.TelemetryFor(fixture.ServerId).Note);
        Assert.Empty(read);
    }

    [Fact]
    public async Task AUserDatabaseNotMonitoredSeparately_IsStillRead_WithMasterListed()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: new[] { "alpha" }, excludedDatabases: Array.Empty<string>());
        var read = ListThenReadNothing(fixture, "master", "alpha", "zeta");

        await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(new[] { "zeta" }, read);
        Assert.Null(fixture.Service.TelemetryFor(fixture.ServerId).Note);
    }

    /// <summary>
    /// Guard, not RED first: only the long-query read leaves master out. Every other per-database collector still reads
    /// every database the server lists, master included, and a collector that skips nothing never gets this note.
    /// </summary>
    [Fact]
    public async Task ACollectorThatSkipsNothing_StillReadsMaster_AndTheSeparatelyMonitoredDatabases()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: new[] { "alpha", "zeta" }, excludedDatabases: Array.Empty<string>());
        var read = ListThenReadNothing(fixture, "master", "alpha", "zeta");

        await fixture.Service.RunCollectorDefinitionAsync(DeadlocksCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(new[] { "master", "alpha", "zeta" }, read);
        Assert.Null(fixture.Service.TelemetryFor(fixture.ServerId).Note);
    }

    [Fact]
    public async Task EveryDatabaseExcluded_RecordsTheRunWithItsNote()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: Array.Empty<string>(), excludedDatabases: new[] { "alpha", "zeta" });
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string>());

        var written = await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Equal(EmptyDatabaseListNote.EveryExcluded, fixture.Service.TelemetryFor(fixture.ServerId).Note);
    }

    [Fact]
    public async Task EveryDatabaseExcluded_NotesACollectorThatReadsEveryDatabaseToo()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: Array.Empty<string>(), excludedDatabases: new[] { "alpha", "zeta" });
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string>());

        await fixture.Service.RunCollectorDefinitionAsync(DeadlocksCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(EmptyDatabaseListNote.EveryExcluded, fixture.Service.TelemetryFor(fixture.ServerId).Note);
    }

    [Fact]
    public async Task AnEmptyListWithNoExclusions_StaysWithoutANote()
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: Array.Empty<string>(), excludedDatabases: Array.Empty<string>());
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(new List<string>());

        var written = await fixture.Service.RunCollectorDefinitionAsync(LongQueryCompletionsCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(0, written);
        Assert.Null(fixture.Service.TelemetryFor(fixture.ServerId).Note);
    }

    /// <summary>
    /// The blocking snapshot and the waiting tasks read <c>master</c> and every user database but the one monitored as its own
    /// server. A failed database costs only its own rows (#13667).
    /// </summary>
    [Theory]
    [InlineData("dmv_blocking_snapshot")]
    [InlineData("waiting_tasks")]
    public async Task BlockingAndWaits_StoreEveryDatabaseButTheSeparatelyMonitoredOne_InOneRun(string collector)
    {
        var fixture = await BuildFixtureAsync(registeredDatabases: new[] { "own" }, excludedDatabases: Array.Empty<string>());
        var read = new List<string>();
        fixture.Service.AzureDatabaseListOverrideForTests =
            (_, _) => Task.FromResult(new List<string> { "alpha", "broken", "beta", "master", "own" });
        fixture.Service.AzureDatabaseReaderOverrideForTests = (database, _) =>
        {
            read.Add(database);
            return database == "broken"
                ? throw new InvalidOperationException("the login may not open " + database)
                : Rows(collector, database).CreateDataReader();
        };

        var isBlocking = collector == "dmv_blocking_snapshot";
        var written = isBlocking
            ? await fixture.Service.RunCollectorDefinitionAsync(DmvBlockingSnapshotCollector.Instance, fixture.Server, CancellationToken.None)
            : await fixture.Service.RunCollectorDefinitionAsync(WaitingTasksCollector.Instance, fixture.Server, CancellationToken.None);

        Assert.Equal(3, written);
        Assert.Equal(new[] { "alpha", "beta", "broken", "master" }, read.Order(StringComparer.Ordinal));
        Assert.Contains("broken", fixture.Service.TelemetryFor(fixture.ServerId).Note, StringComparison.Ordinal);

        var stored = new List<(string Name, DateTime At, int Loop)>();
        using (var connection = _initializers[0].CreateConnection())
        {
            await connection.OpenAsync();
            using var command = connection.CreateCommand();
            command.CommandText = isBlocking
                ? "SELECT database_name, collection_time, monitor_loop FROM dmv_blocking_snapshots WHERE blocking_spid = 82"
                : "SELECT database_name, collection_time, 0 FROM waiting_tasks WHERE blocking_session_id = 82";
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                stored.Add((reader.GetString(0), reader.GetDateTime(1), reader.GetInt32(2)));
            }
        }

        Assert.Equal(new[] { "alpha", "beta", "master" }, stored.Select(r => r.Name).Order(StringComparer.Ordinal));
        Assert.Single(stored.Select(r => (r.At, r.Loop)).Distinct());

        if (isBlocking)
        {
            var partial = Assert.Single(SnapshotPassReach.For(collector)!.PartialPasses(fixture.ServerId));
            Assert.Equal(new[] { "broken" }, partial.Missed);
        }
    }

    /// <summary>The one row a collector's statement returns: session 82 blocks session 71 in every database. <c>master</c> gives no name.</summary>
    private static DataTable Rows(string collector, string database)
    {
        var table = new DataTable();
        object name = database == "master" ? DBNull.Value : database;
        object[] values = collector == "waiting_tasks"
            ? [(short)71, "LCK_M_X", 4500L, (short)82, name, DBNull.Value]
            :
            [
                name, 71, 0, DBNull.Value, 82, 0, DBNull.Value, 4500L, "X", "sleeping", "[dbo].[Orders]", "UPDATE", "BEGIN TRAN",
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
                DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value,
            ];
        foreach (var value in values)
        {
            table.Columns.Add(null, value is DBNull ? typeof(string) : value.GetType());
        }

        table.Rows.Add(values);
        return table;
    }

    private sealed record Fixture(RemoteCollectorService Service, ServerConnection Server, int ServerId);

    /// <summary>
    /// The server lists exactly these databases, and each database the run opens is recorded and read as an empty
    /// result, so a run never needs a connection.
    /// </summary>
    private static List<string> ListThenReadNothing(Fixture fixture, params string[] listed)
    {
        var read = new List<string>();
        fixture.Service.AzureDatabaseListOverrideForTests = (_, _) => Task.FromResult(listed.ToList());
        fixture.Service.AzureDatabaseReaderOverrideForTests = (database, _) =>
        {
            read.Add(database);
            return new DataTable().CreateDataReader();
        };

        return read;
    }

    /// <summary>
    /// A logical-server registration (no database named) on the Azure SQL Database engine edition, so the
    /// definition takes the per-database loop, plus one registration per named database on the same host.
    /// </summary>
    private async Task<Fixture> BuildFixtureAsync(string[] registeredDatabases, string[] excludedDatabases)
    {
        var duckDb = new DuckDbInitializer(_dbPath);
        _initializers.Add(duckDb);
        await duckDb.InitializeFromTemplateAsync();

        var serverManager = new ServerManager(_configDir);
        var server = new ServerConnection
        {
            ServerName = "azure-test",
            DisplayName = "azure-test",
            ExcludedDatabases = excludedDatabases.ToList(),
        };
        serverManager.AddServer(server);
        foreach (var database in registeredDatabases)
        {
            serverManager.AddServer(new ServerConnection
            {
                ServerName = "azure-test",
                DisplayName = "azure-test " + database,
                DatabaseName = database,
            });
        }

        serverManager.GetConnectionStatus(server.Id).SqlEngineEdition = 5;

        /* The long-query read names this install's session, so a run that reaches a database needs an install id to build
           its query. The runs that read nothing never get that far. */
        var service = new RemoteCollectorService(
            duckDb, serverManager, new ScheduleManager(_configDir),
            installIdStore: new InstallIdStore(_configDir, "test-machine", null));
        return new Fixture(service, server, RemoteCollectorService.GetServerId(server));
    }
}
