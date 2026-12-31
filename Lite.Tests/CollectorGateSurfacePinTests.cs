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
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// THE forcing function for the collector gate-surface collapse (parity audit §01, Tier 0). Before this,
/// Lite gated in two places — the shared <see cref="ICollectorSchemaInfo.AppliesTo"/> AND its own
/// <c>IsCollectorSupported</c> — while Darling ran only <c>AppliesTo</c>, so every gate Lite kept in the
/// second layer (server_config/trace_flags on Azure SQL DB, the query_stats/query_store version gate, and
/// the running_jobs/job_history/agent_status msdb gate) was silently ignored by Darling. That layer is gone.
/// These pins assert:
/// <list type="number">
/// <item>each moved gate's <c>AppliesTo</c> truth table (Azure SQL DB / AWS RDS / pre-2016), so a
/// gate can't silently regress. msdb access is deliberately NOT among them since #2559 — it is a grant
/// rather than an engine capability, so the Agent collectors attempt and fail into PERMISSIONS instead of
/// gating off on a cached probe;</item>
/// <item>that the by-name surface Lite dispatches through (<see cref="CollectorCatalog.AppliesTo(string, CollectorTargetInfo)"/>)
/// agrees with the definition's own <c>AppliesTo</c> that Darling's runner calls — the proof both SKUs now
/// gate identically off ONE surface;</item>
/// <item>the <see cref="CollectorTargetInfo.HasMsdbAccess"/> default (unknown ⇒ assume access) and the
/// unknown-collector-name fall-through.</item>
/// <item>that every collector Lite schedules has an arm in <c>RunCollectorAsync</c>'s dispatch switch.</item>
/// </list>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class CollectorGateSurfacePinTests
{
    /* Representative targets spanning every gate dimension. */
    private static readonly CollectorTargetInfo OnPrem2016 = new() { SqlMajorVersion = 13 };
    private static readonly CollectorTargetInfo OnPrem2014 = new() { SqlMajorVersion = 12 };
    private static readonly CollectorTargetInfo AzureSqlDb = new() { IsAzureSqlDb = true, SqlMajorVersion = 12 };
    private static readonly CollectorTargetInfo AzureMi = new() { IsAzureManagedInstance = true, SqlMajorVersion = 12 };
    private static readonly CollectorTargetInfo AwsRds = new() { IsAwsRds = true, SqlMajorVersion = 15 };
    private static readonly CollectorTargetInfo NoMsdb = new() { SqlMajorVersion = 15, HasMsdbAccess = false };
    private static readonly CollectorTargetInfo Unknown = new();

    private static readonly CollectorTargetInfo[] AllTargets =
        { OnPrem2016, OnPrem2014, AzureSqlDb, AzureMi, AwsRds, NoMsdb, Unknown };

    [Fact]
    public void ServerConfig_AppliesTo_SkipsOnlyAzureSqlDb()
    {
        Assert.False(ServerConfigCollector.Instance.AppliesTo(AzureSqlDb));  /* no sys.configurations */
        Assert.True(ServerConfigCollector.Instance.AppliesTo(AzureMi));
        Assert.True(ServerConfigCollector.Instance.AppliesTo(AwsRds));
        Assert.True(ServerConfigCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(ServerConfigCollector.Instance.AppliesTo(NoMsdb));
        Assert.True(ServerConfigCollector.Instance.AppliesTo(Unknown));
    }

    /// <summary>
    /// tempdb_stats applies EVERYWHERE, Azure SQL Database included (#2512).
    ///
    /// <para><b>This assertion was flipped, and it is worth being precise about what it used to pin.</b>
    /// It was written for the #2150 field report — 11x consecutive on an Azure SQL DB elastic pool with
    /// error 262, "VIEW DATABASE PERFORMANCE STATE permission denied in database 'tempdb'" — and it pinned
    /// TWO different claims in one <c>Assert.False</c>. The first, that the three-part
    /// <c>tempdb.sys.dm_db_file_space_usage</c> reference cannot be served on Azure SQL Database, was
    /// checkable and is false: the collector's SQL runs verbatim on GP_S_Gen5_2 and HS_S_Gen5_2 and returns
    /// real, moving numbers (see <see cref="TempDbStatsCollector.AppliesTo"/> for the measurement). The
    /// second, that a login might not be able to READ it, is true — but it is a property of the login, not
    /// of the tier, so it belongs to the fault classifier
    /// (<see cref="SqlServerPermissionErrors.IsPermissionDenied"/>, which now covers 262) and not to a gate
    /// that denies every properly-permissioned Azure target to spare the one that is not.</para>
    ///
    /// <para><b>The other half of this pin never changed and is the reason it survives rather than being
    /// deleted.</b> Managed Instance was never gated — it has a real tempdb and full DMV access — and the
    /// original comment says outright that asserting BOTH directions is what stops an "anything Azure"
    /// gate creeping in. That risk runs the other way now: this must not be re-narrowed to Azure SQL DB
    /// later on the strength of the stale doc comment, so both directions still get asserted.</para>
    /// </summary>
    [Fact]
    public void TempDbStats_AppliesTo_EveryTarget_IncludingAzureSqlDb()
    {
        /* #2512: the gate is gone. The DMVs bind and return real data on both Azure SQL DB tiers. */
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(AzureSqlDb));
        /* Never gated, and must stay that way — MI has a real tempdb. */
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(AzureMi));
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(AwsRds));
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(OnPrem2014));
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(NoMsdb));
        Assert.True(TempDbStatsCollector.Instance.AppliesTo(Unknown));

        /* The surface the runners actually call — the composed engine gate — must agree, or Darling
           would still skip what Lite now runs. AppliesTo alone cannot see that half. */
        Assert.True(CollectorCatalog.AppliesTo(TempDbStatsCollector.Instance, AzureSqlDb));
        Assert.True(CollectorCatalog.AppliesTo(TempDbStatsCollector.Instance, AzureMi));
        Assert.True(CollectorCatalog.AppliesTo(TempDbStatsCollector.Instance.Name, AzureSqlDb));
    }

    [Fact]
    public void TraceFlags_AppliesTo_SkipsOnlyAzureSqlDb()
    {
        Assert.False(TraceFlagsCollector.Instance.AppliesTo(AzureSqlDb));    /* no DBCC TRACESTATUS */
        Assert.True(TraceFlagsCollector.Instance.AppliesTo(AzureMi));
        Assert.True(TraceFlagsCollector.Instance.AppliesTo(AwsRds));
        Assert.True(TraceFlagsCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(TraceFlagsCollector.Instance.AppliesTo(Unknown));
    }

    [Fact]
    public void QueryStats_AppliesTo_SkipsOnlyPreSql2016OnPrem()
    {
        Assert.False(QueryStatsCollector.Instance.AppliesTo(OnPrem2014)); /* pre-2016 lacks columns read */
        Assert.True(QueryStatsCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(QueryStatsCollector.Instance.AppliesTo(AzureSqlDb));  /* low ProductMajorVersion, DMV OK */
        Assert.True(QueryStatsCollector.Instance.AppliesTo(AzureMi));
        Assert.True(QueryStatsCollector.Instance.AppliesTo(Unknown));     /* 0 ⇒ assume newest */
    }

    [Fact]
    public void QueryStore_AppliesTo_SkipsOnlyPreSql2016OnPrem()
    {
        Assert.False(QueryStoreCollector.Instance.AppliesTo(OnPrem2014)); /* Query Store shipped in 2016 */
        Assert.True(QueryStoreCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(QueryStoreCollector.Instance.AppliesTo(AzureSqlDb));
        Assert.True(QueryStoreCollector.Instance.AppliesTo(AzureMi));
        Assert.True(QueryStoreCollector.Instance.AppliesTo(Unknown));
    }

    [Fact]
    public void RunningJobs_AppliesTo_SkipsAzureSqlDbAndRds_ButAttemptsWithoutMsdb()
    {
        Assert.False(RunningJobsCollector.Instance.AppliesTo(AzureSqlDb));
        Assert.False(RunningJobsCollector.Instance.AppliesTo(AwsRds));    /* joins msdb.dbo.syssessions */
        Assert.True(RunningJobsCollector.Instance.AppliesTo(NoMsdb));   // #2559: reported, not dispatched on
        Assert.True(RunningJobsCollector.Instance.AppliesTo(AzureMi));
        Assert.True(RunningJobsCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(RunningJobsCollector.Instance.AppliesTo(Unknown));
    }

    [Fact]
    public void JobHistory_AppliesTo_SkipsAzureSqlDb_ButNotRdsAndNotNoMsdb()
    {
        Assert.False(JobHistoryCollector.Instance.AppliesTo(AzureSqlDb));
        Assert.True(JobHistoryCollector.Instance.AppliesTo(NoMsdb));   // #2559: reported, not dispatched on
        Assert.True(JobHistoryCollector.Instance.AppliesTo(AwsRds));      /* never touches syssessions */
        Assert.True(JobHistoryCollector.Instance.AppliesTo(AzureMi));
        Assert.True(JobHistoryCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(JobHistoryCollector.Instance.AppliesTo(Unknown));
    }

    [Fact]
    public void AgentStatus_AppliesTo_SkipsAzureSqlDbAndRds_ButAttemptsWithoutMsdb()
    {
        Assert.False(AgentStatusCollector.Instance.AppliesTo(AzureSqlDb));
        Assert.False(AgentStatusCollector.Instance.AppliesTo(AwsRds));    /* no sys.dm_server_services */
        Assert.True(AgentStatusCollector.Instance.AppliesTo(NoMsdb));   // #2559: reported, not dispatched on
        Assert.True(AgentStatusCollector.Instance.AppliesTo(AzureMi));
        Assert.True(AgentStatusCollector.Instance.AppliesTo(OnPrem2016));
        Assert.True(AgentStatusCollector.Instance.AppliesTo(Unknown));
    }

    [Fact]
    public void CatalogByNameGate_AgreesWithDefinitionAppliesTo_ForEveryCollectorAndTarget()
    {
        /* The parity crux: Lite consults CollectorCatalog.AppliesTo(NAME, target) pre-dispatch, Darling's
           runner calls CollectorCatalog.AppliesTo(DEFINITION, target). If those ever disagreed the two SKUs
           would gate differently — exactly the drift this collapse removes.
        
           Both COMPOSED forms, deliberately. This used to compare the raw definition.AppliesTo(target)
           against the by-name form, which was equivalent only while every collector was SQL Server: the
           composed overload also requires definition.TargetEngine == target.Engine, so a PostgreSQL
           definition whose own AppliesTo returns true unconditionally (the slots collector) legitimately
           disagrees with its raw gate when handed a SQL Server target. Comparing raw-to-composed would force
           either a wrong assertion or a filtered loop; comparing composed-to-composed is the claim that
           actually matters and holds for every collector against every target. */
        foreach (var definition in CollectorCatalog.All)
        {
            foreach (var target in AllTargets)
            {
                /* The expectation is SPELLED OUT rather than delegated to the other overload. Comparing
                   AppliesTo(definition, t) against AppliesTo(name, t) is nearly circular — the by-name
                   overload just looks the name up and calls the by-definition one, so only a corrupt
                   name->definition map could fail it, and a bug in the composed rule itself would pass.
                   Stating the rule independently means BOTH the lookup and the composition are pinned. */
                var expected = definition.TargetEngine == target.Engine && definition.AppliesTo(target);

                Assert.Equal(expected, CollectorCatalog.AppliesTo(definition, target));
                Assert.Equal(expected, CollectorCatalog.AppliesTo(definition.Name, target));
            }
        }
    }

    [Fact]
    public void CatalogGate_UnknownCollectorName_IsNotGated()
    {
        /* A typo'd/renamed name is not silently skipped — it falls through to true so the host's dispatch
           switch raises its "Unknown collector" error instead of the gate masking it. */
        Assert.True(CollectorCatalog.AppliesTo("no_such_collector", AzureSqlDb));
        Assert.True(CollectorCatalog.AppliesTo("no_such_collector", NoMsdb));
    }

    [Fact]
    public void HasMsdbAccess_DefaultsToTrue_AndTheAgentCollectorsAttemptRegardless()
    {
        /* The probe returns NULL ⇒ assume access, and every bare CollectorTargetInfo mirrors that. Since
           #2559 the three Agent collectors attempt whatever this says, so the default no longer decides
           dispatch — but it is still the value reported on a connection surface, and it staying true is
           what keeps an unclassified target from being described as having no msdb access. */
        Assert.True(new CollectorTargetInfo().HasMsdbAccess);
        Assert.True(RunningJobsCollector.Instance.AppliesTo(new CollectorTargetInfo()));
        Assert.True(JobHistoryCollector.Instance.AppliesTo(new CollectorTargetInfo()));
        Assert.True(AgentStatusCollector.Instance.AppliesTo(new CollectorTargetInfo()));
    }

    // ── PIN C: every collector Lite schedules has a dispatch arm ─────────────────────────────────────────

    /// <summary>
    /// A scheduled name with no arm in <c>RunCollectorAsync</c>'s switch (a rename, a typo) is never collected: the run
    /// ends at "Unknown collector". Each run here carries a token that is already cancelled, so no SQL Server is reached.
    /// </summary>
    [Fact]
    public async Task EveryScheduledCollector_HasADispatchArm()
    {
        var dir = Path.Combine(Path.GetTempPath(), "LiteDispatchArms_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var serverManager = new ServerManager(dir);
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "dispatch-arms", DisplayName = "dispatch-arms" };
            serverManager.AddServer(server);
            serverManager.GetConnectionStatus(server.Id).SqlEngineEdition = 3;
            serverManager.GetConnectionStatus(server.Id).SqlMajorVersion = 16;

            var duckDb = new DuckDbInitializer(Path.Combine(dir, "arms.duckdb"));
            await duckDb.InitializeFromTemplateAsync();
            var schedules = new ScheduleManager(dir);
            var service = new RemoteCollectorService(duckDb, serverManager, schedules);
            var names = schedules.GetDefaultSchedule().Select(s => s.Name).ToList();
            Assert.Contains("wait_stats", names);
            /* A name the catalog lacks passes every AppliesTo gate, so its collector would run where it must be skipped. */
            Assert.Empty(names.Except(CollectorCatalog.All.Select(d => d.Name), StringComparer.Ordinal));

            using var stopped = new CancellationTokenSource();
            await stopped.CancelAsync();
            foreach (var name in names)
                await Record.ExceptionAsync(() => service.RunCollectorAsync(server, name, stopped.Token));

            Assert.Empty(service.GetHealthSummary(server).Errors
                .Where(e => e.LastErrorMessage?.StartsWith("Unknown collector", StringComparison.Ordinal) == true)
                .Select(e => e.CollectorName));
            duckDb.Dispose();
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch (IOException) { }
        }
    }
}
