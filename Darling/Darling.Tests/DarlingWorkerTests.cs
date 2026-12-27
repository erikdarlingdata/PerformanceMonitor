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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// M2 slice D: the collection loop's dispatch must cover every collector in the shared catalog
/// and every scheduled default — a new definition that isn't wired into the worker fails here,
/// not silently in production.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingWorkerTests
{
    [Fact]
    public void Dispatch_CoversEveryCatalogCollector_AndEveryScheduleDefault()
    {
        var dispatched = DarlingWorker.DispatchedCollectorNames.ToHashSet(StringComparer.OrdinalIgnoreCase);

        foreach (var definition in CollectorCatalog.All)
        {
            Assert.True(dispatched.Contains(definition.Name), $"worker dispatch missing catalog collector '{definition.Name}'");
        }

        foreach (var name in CollectorScheduleDefaults.All.Keys)
        {
            Assert.True(dispatched.Contains(name), $"worker dispatch missing scheduled collector '{name}'");
        }

        Assert.Equal(CollectorCatalog.All.Count, dispatched.Count);
    }

    /// <summary>
    /// A bring-your-own store connection string that omits the search path must get the canonical
    /// collect/config/public one injected BEFORE the data source is created — otherwise the Npgsql
    /// pool's first physical connections keep a pre-migration session search_path and a fresh BYO
    /// store silently collects nothing (42P01) until the service restarts. The injected path pins
    /// against the managed constant so both modes carry the same schemas in the same order.
    /// </summary>
    [Fact]
    public void EnsureStoreSearchPath_InjectsCanonicalPath_WhenByoStringOmitsIt()
    {
        const string byo = "Host=localhost;Port=5432;Username=darling;Database=darling";
        Assert.Empty(new NpgsqlConnectionStringBuilder(byo).SearchPath ?? string.Empty);

        var result = DarlingStoreConnection.EnsureStoreSearchPath(byo);

        var parsed = new NpgsqlConnectionStringBuilder(result);
        Assert.Equal("collect,config,public", parsed.SearchPath);
        Assert.Equal(DarlingManagedPostgres.SearchPath, parsed.SearchPath);

        /* The rest of the connection string is preserved. */
        Assert.Equal("localhost", parsed.Host);
        Assert.Equal(5432, parsed.Port);
        Assert.Equal("darling", parsed.Username);
        Assert.Equal("darling", parsed.Database);
    }

    /// <summary>
    /// The Stage 2 pause gate: the collection sweep runs only when NOT paused. This pins the gate the loop
    /// keys off (config_service.paused -> _paused -> skip collection/alert/analysis/purge) so a future edit
    /// can't silently invert or drop it; the command loop keeps running while paused so a resume is honored.
    /// </summary>
    [Fact]
    public void ShouldRunCollection_SkipsOnlyWhenPaused()
    {
        Assert.True(DarlingWorker.ShouldRunCollection(paused: false));
        Assert.False(DarlingWorker.ShouldRunCollection(paused: true));
    }

    /// <summary>
    /// A connection string that ALREADY specifies a Search Path (managed mode carries it, and a BYO
    /// operator may set their own) is returned untouched — no double-set, and a non-default choice
    /// is respected.
    /// </summary>
    [Fact]
    public void EnsureStoreSearchPath_LeavesExistingSearchPathUnchanged()
    {
        /* Managed-mode shape: already carries collect,config,public. */
        var managed = DarlingManagedPostgres.BuildConnectionString(5641, "pw123");
        Assert.Equal(managed, DarlingStoreConnection.EnsureStoreSearchPath(managed));

        /* A BYO operator's own non-default choice is respected, not overwritten. */
        const string custom = "Host=pg.example.com;Database=metrics;Search Path=collect,config,reporting,public";
        var result = DarlingStoreConnection.EnsureStoreSearchPath(custom);
        Assert.Equal("collect,config,reporting,public", new NpgsqlConnectionStringBuilder(result).SearchPath);
    }

    /// <summary>
    /// Win 1: a cost-only edit must NOT count as a server-definition change, so ReconcileServers does not tear
    /// down and re-establish the connection for it. The reload's
    /// <see cref="DarlingObservability.SyncServerEnabledStatesAsync"/> mirrors the new MonthlyCostUsd straight
    /// onto collect.servers (which the FinOps display reads) with no connection churn.
    /// </summary>
    [Fact]
    public void ServerDefinitionEquals_CostOnlyDelta_IsEqual_SoNoReconnect()
    {
        var original = SampleServer();
        var costChanged = SampleServer();
        costChanged.MonthlyCostUsd = original.MonthlyCostUsd + 250m;

        Assert.True(DarlingWorker.ServerDefinitionEquals(original, costChanged),
            "a cost-only change must compare equal (no reconnect) — cost is synced onto collect.servers without connection churn");
    }

    /// <summary>
    /// #1236: a per-server alert-delivery override edit is likewise NON-connection — it must compare equal so
    /// ReconcileServers does not tear down the connection. The deliverer reads the override live off the
    /// refreshed state.Config, so the change still takes effect on the reload without connection churn.
    /// </summary>
    [Fact]
    public void ServerDefinitionEquals_DeliveryOverrideDelta_IsEqual_SoNoReconnect()
    {
        var original = SampleServer();
        original.AlertDeliveryModeOverride = null;

        var overrideSet = SampleServer();
        overrideSet.AlertDeliveryModeOverride = AlertNotificationMode.PerEvent;

        Assert.True(DarlingWorker.ServerDefinitionEquals(original, overrideSet),
            "an alert-delivery-override change must compare equal (no reconnect) — it is read live off state.Config, not a connection field");
    }

    /// <summary>
    /// The flip side: a genuine connection- or collection-affecting change (host, excluded databases) still
    /// compares NOT equal, so ReconcileServers reconnects the server with the new definition.
    /// </summary>
    [Fact]
    public void ServerDefinitionEquals_ConnectionOrDbDelta_IsNotEqual_SoReconnects()
    {
        var original = SampleServer();

        var hostChanged = SampleServer();
        hostChanged.Host = "other-host";
        Assert.False(DarlingWorker.ServerDefinitionEquals(original, hostChanged), "a host change must reconnect");

        var excludedChanged = SampleServer();
        excludedChanged.ExcludedDatabases = new List<string> { "tempdb", "reporting" };
        Assert.False(DarlingWorker.ServerDefinitionEquals(original, excludedChanged), "an excluded-databases change must reconnect");

        var databaseCaseChanged = SampleServer();
        original.Database = "Orders";
        databaseCaseChanged.Database = "orders";
        Assert.False(DarlingWorker.ServerDefinitionEquals(original, databaseCaseChanged), "a changed case of the database can name another database (#13444)");
        original.Database = SampleServer().Database;

        var portChanged = SampleServer();
        portChanged.Port = 5433;
        Assert.False(DarlingWorker.ServerDefinitionEquals(original, portChanged), "a port-only change must reconnect: the connection is built from it");

        var engineChanged = SampleServer();
        engineChanged.Engine = "postgres";
        Assert.False(DarlingWorker.ServerDefinitionEquals(original, engineChanged), "an engine change must reconnect");

        /* Sanity: two identical definitions compare equal. */
        Assert.True(DarlingWorker.ServerDefinitionEquals(original, SampleServer()));
    }

    /// <summary>
    /// #12299: the Azure resource id reaches the runtime's Config only at connect, so an edit that sets, changes or
    /// clears it is a definition change (the server reconnects), while a blank value stays equal to none.
    /// </summary>
    [Fact]
    public void ServerDefinitionEquals_AzureResourceIdDelta_IsNotEqual_SoReconnects()
    {
        const string idA = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/a";
        const string idB = "/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/rg/providers/Microsoft.DBforPostgreSQL/flexibleServers/b";
        var none = SampleServer();
        var withA = SampleServer();
        withA.AzureResourceId = idA;
        var withB = SampleServer();
        withB.AzureResourceId = idB;

        Assert.False(DarlingWorker.ServerDefinitionEquals(none, withA), "setting the id must reconnect");
        Assert.False(DarlingWorker.ServerDefinitionEquals(withA, none), "clearing the id must reconnect");
        Assert.False(DarlingWorker.ServerDefinitionEquals(withA, withB), "changing the id must reconnect");

        var sameA = SampleServer();
        sameA.AzureResourceId = "  " + idA + " ";
        Assert.True(DarlingWorker.ServerDefinitionEquals(withA, sameA), "the same id with stray spaces is not a change");
        var blank = SampleServer();
        blank.AzureResourceId = "  ";
        Assert.True(DarlingWorker.ServerDefinitionEquals(none, blank), "a blank id is no id");
    }

    /// <summary>#12875: the Patroni addresses reach the collector target only at connect, so an edit reconnects.</summary>
    [Fact]
    public void ServerDefinitionEquals_PatroniUrlsDelta_IsNotEqual_SoReconnects()
    {
        var none = SampleServer();
        var withA = SampleServer();
        withA.PatroniUrls = "https://pg1:8008";
        var withB = SampleServer();
        withB.PatroniUrls = "https://pg2:8008";
        var spaced = SampleServer();
        spaced.PatroniUrls = " https://pg1:8008 ";

        Assert.False(DarlingWorker.ServerDefinitionEquals(none, withA), "setting the addresses must reconnect");
        Assert.False(DarlingWorker.ServerDefinitionEquals(withA, withB), "changing the addresses must reconnect");
        Assert.True(DarlingWorker.ServerDefinitionEquals(withA, spaced), "stray spaces are not a change");
    }

    /// <summary>
    /// D-BYO: managed=false with postgres.network.* set warns that the fields are ignored (the operator's own
    /// PostgreSQL governs exposure). Asserted against the pure function's returned strings, NOT a live logger and
    /// NOT Validate().
    /// </summary>
    [Fact]
    public void GetNetworkStartupWarnings_ByoWithStoreNetwork_WarnsItIgnored()
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig
            {
                Managed = false,
                ConnectionString = "Host=pg;Database=darling",
                Network = new PostgresNetworkConfig { Listen = "192.168.1.205" },
            },
            Mcp = new McpConfig { Network = new McpNetworkConfig { Listen = "192.168.1.205" } },
        };

        var warnings = DarlingWorker.GetNetworkStartupWarnings(config);
        Assert.Contains(warnings, w => w.Contains("postgres.network", StringComparison.Ordinal) && w.Contains("bring-your-own", StringComparison.Ordinal));
        /* #9894: the mcp network block is honored with a dedicated login, so it never lands in this list. */
        Assert.DoesNotContain(warnings, w => w.Contains("mcp.network", StringComparison.Ordinal));
        /* BYO never emits the admin-pivot warning — the network config is ignored anyway. */
        Assert.DoesNotContain(warnings, w => w.Contains("pivot", StringComparison.OrdinalIgnoreCase) || w.Contains("config_command", StringComparison.Ordinal));
    }

    /// <summary>
    /// #9894: an own-store config's mcp network block is honored, not ignored: with a dedicated login it exposes, and without one the
    /// host start says so at Critical. The startup warnings list never calls it ignored, whatever the block holds.
    /// </summary>
    [Theory]
    [InlineData("a-long-token-value-0123456789", null, null, null)]
    [InlineData(null, "encrypted-token-blob", null, null)]
    [InlineData("a-long-token-value-0123456789", null, "192.168.1.205", "192.168.1.0/24")]
    [InlineData(null, null, "0.0.0.0", "10.0.0.0/8")]
    public void GetNetworkStartupWarnings_ByoWithMcpNetworkBlock_HasNoMcpNetworkWarning(
        string? token, string? encryptedToken, string? listen, string? allowFrom)
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig { Managed = false, ConnectionString = "Host=pg;Database=darling" },
            Mcp = new McpConfig { Network = new McpNetworkConfig { Token = token, EncryptedToken = encryptedToken, Listen = listen, AllowFrom = allowFrom } },
        };

        Assert.DoesNotContain(DarlingWorker.GetNetworkStartupWarnings(config), w => w.Contains("mcp.network", StringComparison.Ordinal));
    }

    /// <summary>
    /// D7: managed mode + an EXPOSED store whose network role is admin warns about the config-write /
    /// service-credential pivot a remote admin connection can reach.
    /// </summary>
    [Fact]
    public void GetNetworkStartupWarnings_ManagedExposedAdminRole_WarnsPivot()
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig
            {
                Managed = true,
                Network = new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = "admin" },
            },
        };

        var warnings = DarlingWorker.GetNetworkStartupWarnings(config);
        Assert.Contains(warnings, w => w.Contains("network.role admits 'admin'", StringComparison.Ordinal) && w.Contains("config_command", StringComparison.Ordinal));
        /* Managed mode does not emit the BYO "ignored" notices. */
        Assert.DoesNotContain(warnings, w => w.Contains("IGNORED", StringComparison.Ordinal));
    }

    /// <summary>
    /// #2665: the pivot warning follows the ROLE, not the spelling of the field. A value admitting both roles
    /// makes a remote admin connection just as reachable as <c>"admin"</c> alone does, so the D7 warning has to
    /// fire for every list form — the one that would silently stop warning is the one an operator reaches for
    /// precisely because they were thinking about the read-only half.
    /// </summary>
    [Theory]
    [InlineData("admin,viewer")]
    [InlineData("viewer,admin")]
    [InlineData("admin+viewer")]
    [InlineData("VIEWER, Admin")]
    public void GetNetworkStartupWarnings_ManagedExposedRoleListIncludingAdmin_StillWarnsPivot(string role)
    {
        var config = new DarlingConfig
        {
            Postgres = new PostgresConfig
            {
                Managed = true,
                Network = new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = role },
            },
        };

        Assert.Contains(
            DarlingWorker.GetNetworkStartupWarnings(config),
            w => w.Contains("network.role admits 'admin'", StringComparison.Ordinal) && w.Contains("config_command", StringComparison.Ordinal));
    }

    /// <summary>The secure defaults are silent: managed + viewer role, managed + no network, and managed +
    /// admin role that is NOT exposed (loopback listen) all produce zero warnings.</summary>
    [Fact]
    public void GetNetworkStartupWarnings_ManagedViewerOrLoopback_IsSilent()
    {
        var viewerExposed = new DarlingConfig
        {
            Postgres = new PostgresConfig
            {
                Managed = true,
                Network = new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = "viewer" },
            },
        };
        Assert.Empty(DarlingWorker.GetNetworkStartupWarnings(viewerExposed));

        Assert.Empty(DarlingWorker.GetNetworkStartupWarnings(new DarlingConfig { Postgres = new PostgresConfig { Managed = true } }));

        /* admin role but bound to loopback = not exposed => no pivot warning (nothing is reachable). */
        var adminButLoopback = new DarlingConfig
        {
            Postgres = new PostgresConfig
            {
                Managed = true,
                Network = new PostgresNetworkConfig { Listen = "127.0.0.1", AllowFrom = "192.168.1.0/24", Role = "admin" },
            },
        };
        Assert.Empty(DarlingWorker.GetNetworkStartupWarnings(adminButLoopback));
    }

    /// <summary>A fully-populated server definition the equality tests perturb a single field of.</summary>
    private static MonitoredServer SampleServer() => new()
    {
        Name = "prod-01",
        Host = "prod-host",
        Database = "AppDb",
        Auth = "sql",
        Username = "monitor",
        EncryptedPassword = "AQAAblob==",
        Password = null,
        EncryptMode = "Mandatory",
        TrustServerCertificate = true,
        ReadOnlyIntent = false,
        MultiSubnetFailover = false,
        MonthlyCostUsd = 500m,
        ExcludedDatabases = new List<string> { "tempdb" },
    };
}
