/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Removing a server-scoped server drops this install's own client-timeout session (#9895), by its per-install name only, and never
/// the shared <c>PerformanceMonitor_Attention</c> an older install may still read.
/// </summary>
[Collection("app-logger-statics")]
[InMemoryCredentials]
public sealed class AttentionXeSessionRemovalLiteTests : IDisposable
{
    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly string _tempDir;
    private readonly string _configDir;
    private readonly string _dbPath;

    public AttentionXeSessionRemovalLiteTests()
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
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private sealed class Rig
    {
        public required RemoteCollectorService Service { get; init; }
        public required ServerManager Servers { get; init; }
        public required ServerConnection Server { get; init; }
        public required ScheduleManager Schedules { get; init; }
        public required DuckDbInitializer DuckDb { get; init; }
        public List<string> Drops { get; } = new();

        /// <summary>The server name each client-timeout drop went to, in step with <see cref="Drops"/>.</summary>
        public List<string> DropTargets { get; } = new();

        /// <summary>The server names the client-timeout session was ensured on.</summary>
        public List<string> Ensures { get; } = new();

        /// <summary>The server, database and session of each drop the long-query trace's path ran.</summary>
        public List<(string Server, string Database, string Session)> TraceDrops { get; } = new();

        /// <summary>What a client-timeout drop throws, after it is recorded.</summary>
        public Exception? DropFailure { get; set; }

        public string OwnSession => Service.AlwaysOnOwnSessionName(AlwaysOnXeSessionKind.Attention)!;

        /// <summary>One pass over the server, with the attention run it dispatches when that collector is on.</summary>
        public async Task PassAsync()
        {
            await Service.ReconcileOwnXeSessionsAsync(Server, CancellationToken.None);
            await Service.EnsureAttentionXeSessionAsync(Server, engineEdition: 3, CancellationToken.None);
        }

        /// <summary>Turns one collector on or off for one server.</summary>
        public void Set(ServerConnection server, string collector, bool enabled)
        {
            var schedules = new[] { "attention", "long_query_completions" }
                .Select(name => new CollectorSchedule
                {
                    Name = name,
                    Enabled = name == collector ? enabled : Schedules.GetScheduleForServer(server.Id, name)?.Enabled ?? false,
                })
                .ToList();
            Schedules.SetScheduleForServer(server.Id, schedules);
        }

        /// <summary>Saves an edit of the server the way the window and MCP do, keeping its id.</summary>
        public void Edit(Action<ServerConnection> change, string? username = null, string? password = null)
        {
            var opened = Server.CopyForEdit();
            var edited = Server.CopyForEdit();
            change(edited);
            ServerEditSave.Persist(Servers, edited, opened, useProfile: false, username, password);
        }

        /// <summary>Records the instance name that a run of the server last read.</summary>
        public async Task SeedInstanceNameAsync(ServerConnection server, string name)
        {
            using var conn = DuckDb.CreateConnection();
            await conn.OpenAsync();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "INSERT OR REPLACE INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1,$2,$3,$4,$5)";
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = RemoteCollectorService.GetServerId(server) });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = "wait_stats" });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = ServerEpoch.IdentityStateKey });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter
            {
                Value = ServerEpoch.Serialize(new ServerEpoch.Stamp(new DateTime(2026, 10, 2, 8, 0, 0, DateTimeKind.Utc), name)),
            });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });
            await cmd.ExecuteNonQueryAsync();
        }
    }

    private async Task<Rig> BuildRigAsync(int engineEdition)
    {
        var duckDb = new DuckDbInitializer(_dbPath);
        _initializers.Add(duckDb);
        await duckDb.InitializeFromTemplateAsync();

        var server = new ServerConnection { ServerName = "attention-removal-sql", DisplayName = "attention-" + Guid.NewGuid().ToString("N")[..8] };
        var servers = new ServerManager(_configDir);
        servers.AddServer(server);
        servers.ConfirmHost(server);
        servers.GetConnectionStatus(server.Id).SqlEngineEdition = engineEdition;

        var schedules = new ScheduleManager(_configDir);
        schedules.UpdateSchedule("attention", enabled: true);

        var service = new RemoteCollectorService(
            duckDb, servers, schedules, installIdStore: new InstallIdStore(_configDir, "test-machine", null));
        var rig = new Rig { Service = service, Servers = servers, Server = server, Schedules = schedules, DuckDb = duckDb };
        service.AttentionSessionDropOverrideForTests = (target, sessionName, _) =>
        {
            /* The production drop resolves its connection string first, and a refusal ends it there. */
            servers.CredentialResolver.GetConnectionString(target);
            rig.Drops.Add(sessionName);
            rig.DropTargets.Add(target.ServerName);
            return rig.DropFailure is { } failure ? Task.FromException(failure) : Task.CompletedTask;
        };
        service.XeSessionServerEnsureOverrideForTests = (target, _, _) =>
        {
            rig.Ensures.Add(target.ServerName);
            return Task.CompletedTask;
        };
        service.LongQueryTraceListOverrideForTests = (_, _, _) => Task.FromResult(new List<string> { "alpha", "beta" });
        service.LongQueryTraceDatabaseOverrideForTests = (target, database, create, sessionName, _) =>
        {
            if (!create)
            {
                servers.CredentialResolver.GetConnectionString(target);
                rig.TraceDrops.Add((target.ServerName, database, sessionName));
            }

            return Task.CompletedTask;
        };

        return rig;
    }

    [Fact]
    public async Task RemovingAServerScopedServer_DropsThisInstallsOwnAttentionSession_NeverTheSharedOne()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        await rig.Service.DropLongQueryTraceOfRemovedServerAsync(rig.Server, CancellationToken.None);

        var dropped = Assert.Single(rig.Drops);
        Assert.Equal(AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.LiteProduct, rig.Service.GetInstallId(), AlwaysOnXeSessionKind.Attention), dropped);
        Assert.NotEqual(AlwaysOnXeSessions.SharedNameFor(AlwaysOnXeSessionKind.Attention), dropped);
    }

    [Fact]
    public async Task RemovingAnAzureSqlDatabaseServer_SendsNoServerScopedAttentionDrop()
    {
        var rig = await BuildRigAsync(engineEdition: 5);

        await rig.Service.DropLongQueryTraceOfRemovedServerAsync(rig.Server, CancellationToken.None);

        Assert.Empty(rig.Drops);
    }

    [Fact]
    public async Task RemovingAServer_WithAnotherRegistrationThatCouldKeepTheSession_LeavesIt()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        rig.Servers.AddServer(new ServerConnection { ServerName = "attention-removal-other", DisplayName = "attention-other" });

        await rig.Service.DropLongQueryTraceOfRemovedServerAsync(rig.Server, CancellationToken.None);

        Assert.Empty(rig.Drops);
    }

    [Fact]
    public async Task AServerBeingRemoved_IsNotEnsuredByACycleThatRunsDuringTheDrop()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        var ensures = 0;
        rig.Service.XeSessionServerEnsureOverrideForTests = (_, _, _) =>
        {
            ensures++;
            return Task.CompletedTask;
        };

        /* The removal has begun: the server is still registered, and the collection timer can still run its attention cycle. */
        await rig.Service.DropLongQueryTraceOfRemovedServerAsync(rig.Server, CancellationToken.None);
        await rig.Service.EnsureAttentionXeSessionAsync(rig.Server, engineEdition: 3, CancellationToken.None);

        Assert.Equal(0, ensures);

        /* A server that is not being removed is still ensured, so the guard is what stopped the call. */
        var other = new ServerConnection { ServerName = "attention-removal-kept", DisplayName = "attention-kept" };
        rig.Servers.AddServer(other);
        await rig.Service.EnsureAttentionXeSessionAsync(other, engineEdition: 3, CancellationToken.None);

        Assert.Equal(1, ensures);
    }

    [Fact]
    public async Task TurnedOff_DropsThisInstallsOwnSessionOnce_AndAgainAfterItWasOnInBetween()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        await rig.PassAsync();
        Assert.Empty(rig.Drops);

        rig.Set(rig.Server, "attention", enabled: false);
        await rig.PassAsync();
        await rig.PassAsync();
        Assert.Equal(rig.OwnSession, Assert.Single(rig.Drops));

        rig.Set(rig.Server, "attention", enabled: true);
        await rig.PassAsync();
        rig.Set(rig.Server, "attention", enabled: false);
        await rig.PassAsync();
        Assert.Equal(new[] { rig.OwnSession, rig.OwnSession }, rig.Drops);
    }

    [Theory]
    [InlineData("SQL01", 0)]
    [InlineData("SQL02", 1)]
    public async Task TurnedOff_IsKeptOnlyForAnotherEntryOfTheSameInstanceThatHasItOn(string otherInstance, int drops)
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        var other = new ServerConnection { ServerName = "attention-removal-alias", DisplayName = "attention-alias" };
        rig.Servers.AddServer(other);
        await rig.SeedInstanceNameAsync(rig.Server, "SQL01");
        await rig.SeedInstanceNameAsync(other, otherInstance);

        rig.Set(rig.Server, "attention", enabled: false);
        await rig.PassAsync();

        Assert.Equal(drops, rig.Drops.Count);
    }

    [Fact]
    public async Task TurnedOff_AFailedDropDoesNotFailThePass_AndALaterPassTriesAgain()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        rig.Set(rig.Server, "attention", enabled: false);

        rig.DropFailure = new InvalidOperationException("refused");
        await rig.PassAsync();
        rig.DropFailure = null;
        await rig.PassAsync();
        await rig.PassAsync();

        Assert.Equal(2, rig.Drops.Count);
    }

    [Fact]
    public async Task AMovedServer_DropsTheSessionsOnTheOldHost_AndIsEnsuredOnTheNewOne()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        rig.Set(rig.Server, "long_query_completions", enabled: true);
        var oldName = rig.Server.ServerName;
        await rig.PassAsync();

        /* An edit that does not move the server drops nothing. */
        rig.Edit(server => server.DisplayName = "attention-renamed");
        await rig.PassAsync();
        Assert.Empty(rig.Drops);
        rig.TraceDrops.Clear();

        rig.Edit(server => server.ServerName = "attention-moved-sql");
        rig.Ensures.Clear();
        await rig.PassAsync();
        await rig.PassAsync();

        Assert.Equal(oldName, Assert.Single(rig.DropTargets));
        Assert.Equal(rig.OwnSession, Assert.Single(rig.Drops));
        Assert.Contains(rig.TraceDrops, drop => drop.Server == oldName);
        Assert.Equal(new[] { "attention-moved-sql", "attention-moved-sql" }, rig.Ensures);
    }

    [Theory]
    [InlineData("SQL01", 0)]
    [InlineData("SQL02", 1)]
    public async Task AMovedServer_KeepsTheSessionOnlyWhereTheNewNameReachesTheSameInstance(string newInstance, int drops)
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        await rig.SeedInstanceNameAsync(rig.Server, "SQL01");
        await rig.PassAsync();

        rig.Edit(server => server.ServerName = "attention-moved-alias");
        await rig.SeedInstanceNameAsync(rig.Server, newInstance);
        await rig.PassAsync();

        Assert.Equal(drops, rig.Drops.Count);
    }

    /// <summary>
    /// A changed read-only intent alone reaches the same databases of Azure SQL Database, and the same instance where the name
    /// is known, so the client timeout session and the long-query session both stay.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task AnEditOfTheReadOnlyIntentAlone_DropsNothing(int engineEdition)
    {
        var rig = await BuildRigAsync(engineEdition);
        var opens = new List<string>();
        rig.Service.AlwaysOnXeDatabaseForTests = (_, database, _) =>
        {
            opens.Add(database);
            throw new InvalidOperationException("no drop is expected");
        };
        rig.Set(rig.Server, "long_query_completions", enabled: true);
        rig.Service.AlwaysOnChoices.Set(rig.Server.Id, "alpha", AlwaysOnXeSessionKind.Attention, AlwaysOnXeChoice.Own);
        await rig.SeedInstanceNameAsync(rig.Server, "SQL01");
        await rig.Service.ReconcileOwnXeSessionsAsync(rig.Server, CancellationToken.None);
        rig.TraceDrops.Clear();

        rig.Edit(server => server.ReadOnlyIntent = true);
        Assert.True(rig.Server.ReadOnlyIntent);
        await rig.SeedInstanceNameAsync(rig.Server, "SQL01");
        await rig.Service.ReconcileOwnXeSessionsAsync(rig.Server, CancellationToken.None);

        var longQuerySession = LongQueryCompletionsCollector.TryXeSessionNameFor(LongQueryCompletionsCollector.LiteProduct, rig.Service.GetInstallId());
        Assert.NotNull(longQuerySession);
        Assert.Empty(rig.Drops);
        Assert.DoesNotContain(rig.TraceDrops, drop => drop.Session == longQuerySession);
        if (engineEdition == 5)
        {
            Assert.Empty(opens);
            Assert.Equal(AlwaysOnXeChoice.Own, rig.Service.AlwaysOnChoices.Get(rig.Server.Id, "alpha", AlwaysOnXeSessionKind.Attention));
        }
    }

    /// <summary>Records the connection string of each long-query step, below the seam that hides it.</summary>
    private static List<(string Connection, LongQueryTraceStep Step)> RecordTraceSteps(Rig rig)
    {
        var steps = new List<(string Connection, LongQueryTraceStep Step)>();
        rig.Service.LongQueryTraceDatabaseOverrideForTests = null;
        rig.Service.LongQueryTraceStepOverrideForTests = (_, _, connectionString, step, _, _) =>
        {
            steps.Add((connectionString, step));
            return Task.CompletedTask;
        };
        return steps;
    }

    private static void UseSqlLogin(Rig rig) => rig.Edit(
        server => server.AuthenticationType = AuthenticationTypes.SqlServer, "old-login", "old-secret");

    [Fact]
    public async Task AMovedServer_WithANewLogin_IsLeftWithTheOldLogin_AndTheNewOneNeverGoesToTheOldHost()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        var oldName = rig.Server.ServerName;
        UseSqlLogin(rig);
        rig.Set(rig.Server, "long_query_completions", enabled: true);
        var steps = RecordTraceSteps(rig);
        await rig.PassAsync();
        steps.Clear();

        rig.Edit(server => server.ServerName = "attention-moved-sql", "new-login", "new-secret");
        await rig.PassAsync();
        await rig.PassAsync();

        var onOldHost = steps.Select(step => (Builder: new SqlConnectionStringBuilder(step.Connection), step.Step))
            .Where(step => step.Builder.DataSource.Contains(oldName, StringComparison.OrdinalIgnoreCase))
            .ToList();
        Assert.Contains(onOldHost, step => step.Step == LongQueryTraceStep.Drop);
        Assert.All(onOldHost, step =>
        {
            Assert.Equal("old-login", step.Builder.UserID);
            Assert.Equal("old-secret", step.Builder.Password);
        });
        Assert.All(steps.Where(step => !step.Connection.Contains(oldName, StringComparison.OrdinalIgnoreCase)),
            step => Assert.Equal("new-login", new SqlConnectionStringBuilder(step.Connection).UserID));
        Assert.Equal(oldName, Assert.Single(rig.DropTargets));
    }

    [Fact]
    public async Task AHostChangedWithoutAConfirmation_IsStillRefused_BeforeAndAfterAnEdit()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        UseSqlLogin(rig);
        var oldDefinition = rig.Server.CopyForEdit();
        await rig.PassAsync();

        /* The list names another host, as a changed servers.json would. */
        rig.Server.ServerName = "attention-unconfirmed-sql";
        Assert.Throws<ServerHostNotConfirmedException>(() => rig.Servers.CredentialResolver.GetConnectionString(rig.Server));
        rig.Server.ServerName = oldDefinition.ServerName;

        rig.Edit(server => server.ServerName = "attention-moved-sql", "new-login", "new-secret");
        var elsewhere = rig.Server.CopyForEdit();
        elsewhere.ServerName = "attention-unconfirmed-sql";
        Assert.Throws<ServerHostNotConfirmedException>(() => rig.Servers.CredentialResolver.GetConnectionString(elsewhere));
        Assert.Throws<ServerHostNotConfirmedException>(() => rig.Servers.CredentialResolver.GetConnectionString(oldDefinition));

        await rig.PassAsync();
        Assert.Throws<ServerHostNotConfirmedException>(() => rig.Servers.CredentialResolver.GetConnectionString(elsewhere));
        Assert.Throws<ServerHostNotConfirmedException>(() => rig.Servers.CredentialResolver.GetConnectionString(oldDefinition));
    }

    [Fact]
    public async Task AnEditAwayFromAnUnconfirmedHost_SendsItNoDrop()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        UseSqlLogin(rig);
        rig.Server.ServerName = "attention-unconfirmed-sql";
        await rig.Service.ReconcileOwnXeSessionsAsync(rig.Server, CancellationToken.None);

        rig.Edit(server => server.ServerName = "attention-moved-sql", "new-login", "new-secret");
        await rig.PassAsync();

        Assert.DoesNotContain("attention-unconfirmed-sql", rig.DropTargets);
        Assert.DoesNotContain(rig.TraceDrops, drop => drop.Server == "attention-unconfirmed-sql");
    }

    [Fact]
    public async Task AServerMovedTwiceBetweenPasses_IsLeftOnTheHostThePassLastSaw()
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        var oldName = rig.Server.ServerName;
        await rig.PassAsync();

        rig.Edit(server => server.ServerName = "attention-moved-sql");
        rig.Edit(server => server.ServerName = "attention-moved-again-sql");
        await rig.PassAsync();

        Assert.Equal(oldName, Assert.Single(rig.DropTargets));
    }

    [Fact]
    public async Task AMoveFromAzureSqlDatabaseToAServer_DropsPerDatabaseOnTheOldHost_AndNothingServerScoped()
    {
        var rig = await BuildRigAsync(engineEdition: 5);
        var oldName = rig.Server.ServerName;
        rig.Set(rig.Server, "long_query_completions", enabled: true);
        rig.Service.AlwaysOnChoices.Set(rig.Server.Id, "alpha", AlwaysOnXeSessionKind.Attention, AlwaysOnXeChoice.Own);
        var opens = new List<(string Server, string Database)>();
        rig.Service.AlwaysOnXeDatabaseForTests = (target, database, _) =>
        {
            rig.Servers.CredentialResolver.GetConnectionString(target);
            opens.Add((target.ServerName, database));
            throw new InvalidOperationException("only the open is recorded");
        };
        await rig.Service.ReconcileOwnXeSessionsAsync(rig.Server, CancellationToken.None);
        rig.TraceDrops.Clear();

        rig.Edit(server => server.ServerName = "attention-moved-sql");
        rig.Servers.GetConnectionStatus(rig.Server.Id).SqlEngineEdition = 3;
        await rig.Service.ReconcileOwnXeSessionsAsync(rig.Server, CancellationToken.None);

        var longQuerySession = LongQueryCompletionsCollector.TryXeSessionNameFor(LongQueryCompletionsCollector.LiteProduct, rig.Service.GetInstallId());
        var onOldHost = rig.TraceDrops.Where(drop => drop.Server == oldName && drop.Session == longQuerySession).Select(drop => drop.Database);
        Assert.Equal(new[] { "alpha", "beta" }, onOldHost.Order());
        Assert.Contains(opens, open => open.Server == oldName && string.Equals(open.Database, "alpha", StringComparison.OrdinalIgnoreCase));
        Assert.Empty(rig.Drops);
    }
    /// <summary>
    /// The server's own entry reads client timeouts in every database, also in one that has its own entry. So that entry with its
    /// collector off keeps the session while the server's entry, or its read-only intent partner, has the collector on.
    /// </summary>
    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public async Task ADatabaseEntryTurnedOff_KeepsTheSessionAServerEntryReadsThere(bool serverOn, bool partnerOn, bool dropped)
    {
        var rig = await BuildRigAsync(engineEdition: 5);
        var partner = new ServerConnection { ServerName = rig.Server.ServerName, DisplayName = "attention-partner", ReadOnlyIntent = true };
        var database = new ServerConnection { ServerName = rig.Server.ServerName, DisplayName = "attention-beta", DatabaseName = "beta" };
        foreach (var added in new[] { partner, database })
        {
            rig.Servers.AddServer(added);
            rig.Servers.GetConnectionStatus(added.Id).SqlEngineEdition = 5;
        }

        rig.Set(rig.Server, "attention", serverOn);
        rig.Set(partner, "attention", partnerOn);
        rig.Set(database, "attention", enabled: false);
        var opens = new List<string>();
        rig.Service.AlwaysOnXeDatabaseForTests = (_, name, _) =>
        {
            opens.Add(name);
            throw new InvalidOperationException("only the open is recorded");
        };

        await rig.Service.ReconcileOwnXeSessionsAsync(database, CancellationToken.None);

        Assert.Equal(dropped, opens.Contains("beta"));
    }

    /// <summary>A removal that runs while an ensure opens its connection finds no session to drop, so the ensure creates none after it.</summary>
    [Theory]
    [InlineData("attention")]
    [InlineData("long_query_completions")]
    public async Task ARemovalDuringTheOpen_LeavesNoSessionBehind(string collector)
    {
        var rig = await BuildRigAsync(engineEdition: 3);
        rig.Set(rig.Server, "long_query_completions", enabled: true);
        var traceCreates = 0;
        rig.Service.LongQueryTraceDatabaseOverrideForTests = (_, _, create, _, _) =>
        {
            traceCreates += create ? 1 : 0;
            return Task.CompletedTask;
        };
        var opening = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var opened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Service.XeSessionServerOpenForTests = _ =>
        {
            opening.TrySetResult();
            return opened.Task;
        };

        var ensure = collector == "attention"
            ? rig.Service.EnsureAttentionXeSessionAsync(rig.Server, engineEdition: 3, CancellationToken.None)
            : rig.Service.ReconcileLongQueryCompletionsXeSessionAsync(rig.Server, CancellationToken.None);
        await opening.Task.WaitAsync(TimeSpan.FromSeconds(30));
        await rig.Service.DropLongQueryTraceOfRemovedServerAsync(rig.Server, CancellationToken.None);
        opened.SetResult();
        await ensure;

        Assert.Single(rig.Drops);
        Assert.Empty(rig.Ensures);
        Assert.Equal(0, traceCreates);
    }

    /// <summary>With read-only intent the definition goes over a second connection, opened after the check of the replica.</summary>
    [Fact]
    public async Task ARemovalBeforeTheSecondOpen_LeavesNoLongQuerySessionBehind()
    {
        var rig = await BuildRigAsync(engineEdition: 5);
        rig.Edit(server => server.ReadOnlyIntent = true);
        rig.Servers.GetConnectionStatus(rig.Server.Id).SqlEngineEdition = 5;
        rig.Set(rig.Server, "long_query_completions", enabled: true);
        var steps = new List<LongQueryTraceStep>();
        rig.Service.LongQueryTraceDatabaseOverrideForTests = null;
        rig.Service.LongQueryTraceStepOverrideForTests = async (_, _, _, step, _, _) =>
        {
            steps.Add(step);
            if (step == LongQueryTraceStep.Check)
            {
                await rig.Service.DropLongQueryTraceOfRemovedServerAsync(rig.Server, CancellationToken.None);
            }
        };

        await rig.Service.ReconcileLongQueryCompletionsXeSessionAsync(rig.Server, CancellationToken.None);

        Assert.Single(steps, LongQueryTraceStep.Check);
        Assert.DoesNotContain(LongQueryTraceStep.CreateDefinition, steps);
        Assert.DoesNotContain(LongQueryTraceStep.Start, steps);
    }
}
