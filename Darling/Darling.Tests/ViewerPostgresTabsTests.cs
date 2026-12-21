/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The WPF viewer's PostgreSQL tab set (#2530) — the counterpart of <c>ServerPageTabsTests</c>, which
/// holds the web dashboard's two registries to the same standard.
///
/// <para><b>What these pins are for.</b> The nine PostgreSQL collectors spent three releases MCP-only, and
/// nothing went red about it: no check could see that the graphical surface had fallen behind the data.
/// So the placement question is asked in BOTH directions and DERIVED from
/// <see cref="CollectorCatalog"/> — a tenth PostgreSQL collector turns
/// <see cref="EveryPostgresCollector_IsShownOnExactlyOnePostgresTab"/> red naming itself, and a registry
/// entry for a collector that does not exist turns its twin red. An enumerated list of nine would have
/// passed through the whole failure it exists to prevent.</para>
/// </summary>
public sealed class ViewerPostgresTabsTests
{
    // ── Placement, derived from the catalog in both directions ───────────────────────────────────

    /// <summary>
    /// Every PostgreSQL collector the catalog ships reaches exactly one PostgreSQL tab. The forward
    /// direction: add a collector and forget the screen, and this names it.
    /// </summary>
    [Fact]
    public void EveryPostgresCollector_IsShownOnExactlyOnePostgresTab()
    {
        var placements = ViewerPostgresTabs.All
            .SelectMany(tab => tab.Collectors.Select(c => (Collector: c, tab.Id)))
            .ToList();

        var missing = new List<string>();
        var duplicated = new List<string>();

        foreach (var definition in ViewerPostgresTabs.PostgresCollectors())
        {
            var on = placements.Where(p => string.Equals(p.Collector, definition.Name, StringComparison.Ordinal)).ToList();
            if (on.Count == 0)
            {
                missing.Add($"{definition.Name} (stored in {definition.TargetTable})");
            }
            else if (on.Count > 1)
            {
                duplicated.Add($"{definition.Name} on {string.Join(", ", on.Select(p => p.Id))}");
            }
        }

        Assert.True(missing.Count == 0,
            "The service collects these PostgreSQL signals and no PostgreSQL viewer tab shows them. Add a " +
            "panel and list the collector on that tab in ViewerPostgresTabs.All — do NOT relax this pin, " +
            "which exists because eight of them shipped invisible for three releases:\n  " +
            string.Join("\n  ", missing));

        Assert.True(duplicated.Count == 0,
            "A collector is claimed by more than one PostgreSQL tab, so its panel has two homes and the " +
            "'which screen shows this' question has two answers:\n  " + string.Join("\n  ", duplicated));
    }

    /// <summary>
    /// The reverse: the registry may only name collectors that exist, are PostgreSQL, and whose store table
    /// resolves. A panel wired to a name the catalog does not know can never fill.
    /// </summary>
    [Fact]
    public void TheRegistry_NamesOnlyRealPostgresCollectors()
    {
        var bad = new List<string>();

        foreach (var tab in ViewerPostgresTabs.All)
        {
            foreach (var name in tab.Collectors)
            {
                var definition = CollectorCatalog.Find(name);
                if (definition is null)
                {
                    bad.Add($"{tab.Id}: '{name}' is not in CollectorCatalog");
                }
                else if (definition.TargetEngine != CollectorTargetEngine.PostgreSql)
                {
                    bad.Add($"{tab.Id}: '{name}' is a {definition.TargetEngine} collector");
                }
                else if (string.IsNullOrWhiteSpace(ViewerPostgresTabs.TableOf(name)))
                {
                    bad.Add($"{tab.Id}: '{name}' resolves to no store table");
                }
            }
        }

        Assert.True(bad.Count == 0, "PostgreSQL tab registry names collectors that cannot serve it:\n  " +
                                    string.Join("\n  ", bad));
    }

    /// <summary>
    /// The Aurora-only collectors are on the tab set, not hidden from it — the decision #2547 made for the
    /// web, pinned here so the viewer cannot quietly diverge. <c>pg_wait_stats</c> gates on
    /// <c>IsAurora</c>, so on stock PostgreSQL it can never have content; since #2532 it answers with a
    /// sentence naming the exact Aurora surface instead of a blank, so the defect this issue is about —
    /// UNEXPLAINED emptiness — is closed by showing it, and hiding it would make the tab strip a different
    /// shape on two PostgreSQL servers in one fleet.
    /// <para>The count is ONE from #2625 on, not two: <c>pg_statement_stats</c> learned to read the vanilla
    /// <c>pg_stat_statements</c> view and is no longer Aurora-only. The assertion is derived, so it moved on
    /// its own — which is the point of deriving it. A hardcoded pair would have failed here and been
    /// "fixed" by editing the number, hiding that a whole capability had crossed over.</para>
    /// <para>Derived from the shipped gates rather than named: this reads which collectors are Aurora-only
    /// out of <see cref="CollectorEngineCapability"/> and requires each to be placed.</para>
    /// </summary>
    [Fact]
    public void TheAuroraOnlyCollectors_AreShown_NotHidden()
    {
        var auroraOnly = ViewerPostgresTabs.PostgresCollectors()
            .Where(d => !CollectorEngineCapability.IsCollectedOnEngineKind(d, MonitoredEngineKind.Postgres))
            .Where(d => CollectorEngineCapability.IsCollectedOnEngineKind(d, MonitoredEngineKind.AuroraPostgres))
            .Select(d => d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

        Assert.True(auroraOnly.Count >= 1,
            "Expected at least one Aurora-only PostgreSQL collector (pg_wait_stats reads an aurora_stat_* " +
            "surface with no vanilla equivalent). Found: " + string.Join(", ", auroraOnly));

        var placed = ViewerPostgresTabs.All.SelectMany(t => t.Collectors).ToHashSet(StringComparer.Ordinal);
        var hidden = auroraOnly.Where(n => !placed.Contains(n)).ToList();

        Assert.True(hidden.Count == 0,
            "Aurora-only collector(s) were dropped from the PostgreSQL tab set: " + string.Join(", ", hidden) +
            ". They are SHOWN deliberately — the panel prints CollectorEngineCapability's sentence naming " +
            "the Aurora surface, which is the opposite of the unexplained blank this issue is about.");
    }

    // ── The registry, the XAML and the dispatch agree ────────────────────────────────────────────

    /// <summary>
    /// The registry's indices, headers and order are what the XAML actually declares. Three separate things
    /// could drift — an index constant, a header string, the TabItem order — and each one silently sends a
    /// tab click to the wrong loader, which is not a failure any of the other pins here can see.
    /// </summary>
    [Fact]
    public void TheRegistry_MatchesTheTabItemsDeclaredInTheXaml()
    {
        var xaml = ViewerFile("ViewerServerTab.xaml");

        /* Top-level TabItems only: the nested sub-tab groups (Queries, Memory, Activity...) are indented
           further, and the inner TabControl's own items are not inner-tab indices. */
        var headers = Regex
            .Matches(xaml, "^        <TabItem[^>]*?Header=\"([^\"]+)\"", RegexOptions.Multiline)
            .Select(m => m.Groups[1].Value)
            .ToList();

        Assert.True(headers.Count > ViewerPostgresTabs.All.Count,
            $"Only {headers.Count} top-level TabItems found in ViewerServerTab.xaml — the scan is not " +
            "matching the file's shape any more.");

        foreach (var tab in ViewerPostgresTabs.All)
        {
            Assert.True(tab.InnerTabIndex < headers.Count,
                $"Registry tab '{tab.Id}' claims inner-tab index {tab.InnerTabIndex}, but ViewerServerTab.xaml " +
                $"declares only {headers.Count} top-level TabItems.");

            Assert.Equal(tab.Header, Unescape(headers[tab.InnerTabIndex]));
        }

        /* The PostgreSQL run is a CONTIGUOUS block at the END. That is what lets both engines keep fixed
           indices: every SQL Server tab is collapsed for a PostgreSQL server and vice versa, and no
           existing index constant moves. A tab inserted between them would renumber the SQL Server run and
           break every drill-down that navigates by one of those constants. */
        var indices = ViewerPostgresTabs.All.Select(t => t.InnerTabIndex).ToList();
        Assert.Equal(indices.OrderBy(i => i).ToList(), indices);
        Assert.Equal(headers.Count - ViewerPostgresTabs.All.Count, indices[0]);
        Assert.Equal(headers.Count - 1, indices[^1]);
        Assert.Equal(indices.Count, indices.Distinct().Count());
    }

    /// <summary>
    /// Every PostgreSQL tab has its OWN arm in <c>LoadInnerTabAsync</c>. Without one it would fall through
    /// to <c>default:</c> and run the SQL Server correlated-lane reads — four collectors that cannot run on
    /// this engine — against a PostgreSQL server, painting the exact blank panels this issue is about.
    /// </summary>
    [Fact]
    public void EveryPostgresTab_HasItsOwnArmInTheDispatch()
    {
        var code = ViewerFile("ViewerServerTab.xaml.cs");

        var constants = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["overview"] = "PgOverviewInnerTabIndex",
            ["activity"] = "PgActivityInnerTabIndex",
            ["vacuum"] = "PgVacuumInnerTabIndex",
            ["waits"] = "PgWaitsInnerTabIndex",
            ["io"] = "PgIoInnerTabIndex",
            ["replication"] = "PgReplicationInnerTabIndex",
            ["storage"] = "PgStorageInnerTabIndex",
        };

        var missing = new List<string>();
        foreach (var tab in ViewerPostgresTabs.All)
        {
            Assert.True(constants.ContainsKey(tab.Id), $"No index constant is mapped for tab id '{tab.Id}'.");

            if (!code.Contains($"case {constants[tab.Id]}:", StringComparison.Ordinal))
            {
                missing.Add($"{tab.Id} (case {constants[tab.Id]}:)");
            }
        }

        Assert.True(missing.Count == 0,
            "PostgreSQL tab(s) have no arm in LoadInnerTabAsync and would fall through to the SQL Server " +
            "Overview lanes: " + string.Join(", ", missing));
    }

    /// <summary>
    /// No SQL Server tab loader reaches a PostgreSQL read. The "and from no other tab" half of the web's
    /// pin, in the shape the viewer has: the PostgreSQL reads live behind <c>GetPg*</c> on the data service,
    /// and only the PostgreSQL loader file may call them.
    /// </summary>
    [Fact]
    public void NoSqlServerTabLoader_CallsAPostgresRead()
    {
        var offenders = new List<string>();

        foreach (var file in ViewerFiles("ViewerServerTab"))
        {
            /* The PostgreSQL tab's own partial: its data-start probe helper (#4966) is a PostgreSQL read by design. */
            if (Path.GetFileName(file).Equals("ViewerServerTab.Postgres.cs", StringComparison.OrdinalIgnoreCase)
                || Path.GetFileName(file).Equals("ViewerServerTab.PostgresDataStart.cs", StringComparison.OrdinalIgnoreCase)
                /* #6385: the four PostgreSQL trend charts, loaded from the Activity, Waits and I/O loaders above. */
                || Path.GetFileName(file).Equals("ViewerServerTab.PgTrends.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var text = File.ReadAllText(file);
            foreach (Match match in Regex.Matches(text, @"_dataService\.GetPg[A-Za-z]+Async"))
            {
                offenders.Add($"{Path.GetFileName(file)}: {match.Value}");
            }
        }

        Assert.True(offenders.Count == 0,
            "A SQL Server tab loader calls a PostgreSQL read. Those tabs are collapsed for a PostgreSQL " +
            "server and shown for a SQL Server one, so this can only ever run against the wrong engine:\n  " +
            string.Join("\n  ", offenders));
    }

    // ── The tab set switches only on a positive claim ────────────────────────────────────────────

    /// <summary>
    /// Only a POSITIVE PostgreSQL claim switches the tab set. Absence is not evidence for either engine,
    /// and the unclaimed population is every server that has not reconnected since the engine-kind rung
    /// landed — guessing PostgreSQL from a NULL would break every one of them.
    /// </summary>
    [Theory]
    [InlineData(null, false)]
    [InlineData("", false)]
    [InlineData("   ", false)]
    [InlineData("sqlserver", false)]
    [InlineData("mysql", false)]
    [InlineData("postgres", true)]
    [InlineData("POSTGRES", true)]
    [InlineData("aurora-postgres", true)]
    public void TheTabSet_SwitchesOnlyOnAPositivePostgresClaim(string? engineKind, bool expected)
    {
        Assert.Equal(expected, Server(engineKind).IsPostgres);
    }

    /// <summary>
    /// The engine badge has three answers, and the asymmetry is the point: NO badge for a server the store
    /// makes no claim about (the tabs it gets are a default, not a finding), the describer's words for a
    /// recognised token, and the RAW TOKEN for one this build does not recognise — because the describer's
    /// "an unrecognised engine" is worded to sit mid-sentence in the capability messages and reads wrong as
    /// a label, while the literal string is what an operator would search their store for.
    /// </summary>
    [Fact]
    public void TheEngineBadge_ShowsNothingRatherThanGuessing()
    {
        Assert.Null(Server(null).EngineDescription);
        Assert.Null(Server("").EngineDescription);
        Assert.Null(Server("   ").EngineDescription);

        Assert.Equal("SQL Server", Server("sqlserver").EngineDescription);
        Assert.Equal("PostgreSQL", Server("postgres").EngineDescription);
        Assert.Equal("Aurora PostgreSQL", Server("aurora-postgres").EngineDescription);

        Assert.Equal("cockroach", Server("cockroach").EngineDescription);
    }

    /// <summary>
    /// BOTH server reads carry the discriminator. The sidebar uses <c>ManagedServersSql</c> on any seeded
    /// store — i.e. every real deployment — so a column added to only <c>ServersSql</c> would have left
    /// every PostgreSQL target on the SQL Server tab set while a unit test over the other query passed.
    /// </summary>
    [Fact]
    public void BothServerReads_CarryTheEngineDiscriminator()
    {
        foreach (var sql in new[] { ViewerDataService.ServersSql, ViewerDataService.ManagedServersSql })
        {
            Assert.Contains("engine_kind", sql, StringComparison.Ordinal);
            Assert.Contains("sql_engine_edition", sql, StringComparison.Ordinal);
        }
    }

    // ── The Overview grid is built from the catalog, not from the log ────────────────────────────

    /// <summary>
    /// The Overview grid shows every PostgreSQL collector, including the ones that wrote no
    /// <c>collection_log</c> row because dispatch filtered them out — and it says why. A grid built from the
    /// log alone would drop precisely the collector an operator most needs explained, which is the same
    /// defect as a blank tab one layer down.
    /// </summary>
    [Fact]
    public void TheOverviewGrid_ShowsAGatedOffCollector_WithTheReason()
    {
        var collectors = ViewerPostgresTabs.PostgresCollectors();
        var stock = Server(MonitoredEngineKind.Postgres);

        /* No log rows at all: the harshest case, and the one a stock PostgreSQL target actually produces
           for the two Aurora-only collectors. */
        var rows = ViewerDataService.BuildPostgresCollectorHealth(
            stock, collectors, Array.Empty<ViewerDataService.PostgresCollectorLogFacts>());

        Assert.Equal(collectors.Count, rows.Count);

        var waits = rows.Single(r => r.Collector == "pg_wait_stats");
        Assert.True(waits.IsPermanentGap);
        Assert.False(waits.IsFault);
        Assert.Contains("aurora_stat_system_waits()", waits.Explanation, StringComparison.Ordinal);
        Assert.Contains("never will", waits.Explanation, StringComparison.Ordinal);
        /* #6135: the sentence names the server the way every other screen does, not by its connection key. */
        Assert.Contains(stock.DisplayName, waits.Explanation, StringComparison.Ordinal);
        Assert.DoesNotContain(stock.ServerName, waits.Explanation, StringComparison.Ordinal);

        /* A collector that CAN run here and has no rows is a fault to chase, not a fact to read. The two
           states are deliberately distinct because they need different responses. */
        var xmin = rows.Single(r => r.Collector == "pg_xmin_horizon");
        Assert.False(xmin.IsPermanentGap);
        Assert.True(xmin.IsFault);
    }

    /// <summary>On AURORA the same two collectors are not a gap at all — proving the row's state is derived
    /// from the engine rather than from the collector's name.</summary>
    [Fact]
    public void TheOverviewGrid_DoesNotCallAnAuroraCollectorAGap_OnAurora()
    {
        var collectors = ViewerPostgresTabs.PostgresCollectors();
        var aurora = Server(MonitoredEngineKind.AuroraPostgres);

        var facts = new[]
        {
            new ViewerDataService.PostgresCollectorLogFacts(
                "pg_wait_stats", new DateTime(2026, 8, 22, 12, 0, 0), new DateTime(2026, 8, 22, 12, 0, 0),
                Runs: 60, FailedRuns: 0, RowsCollected: 1200, LastStatus: "SUCCESS", LastMessage: null),
        };

        var rows = ViewerDataService.BuildPostgresCollectorHealth(aurora, collectors, facts);
        var waits = rows.Single(r => r.Collector == "pg_wait_stats");

        Assert.False(waits.IsPermanentGap);
        Assert.False(waits.IsFault);
        Assert.Equal("Collecting", waits.Status);
        Assert.Equal(60, waits.Runs);
        Assert.Equal(1200, waits.RowsCollected);
        Assert.Equal("", waits.Explanation);
    }

    /// <summary>
    /// #8913: an Aurora server whose stored extension list shows pg_stat_kcache absent gets the engine limit on the Overview grid, as
    /// Collection Health gives it, and not the missing-extension fault the collector's own log row carries. A stock PostgreSQL server
    /// keeps the setup sentence.
    /// </summary>
    [Fact]
    public void TheOverviewGrid_ShowsTheEngineLimit_ForAnAuroraExtensionTheServerDoesNotOffer()
    {
        var collectors = ViewerPostgresTabs.PostgresCollectors();
        const string setup = "CREATE EXTENSION pg_stat_kcache";
        var facts = new[]
        {
            new ViewerDataService.PostgresCollectorLogFacts(
                "pg_kernel_stats", new DateTime(2026, 8, 22, 12, 0, 0), new DateTime(2026, 8, 22, 12, 0, 0),
                Runs: 60, FailedRuns: 60, RowsCollected: 0, LastStatus: "EXTENSION_MISSING", LastMessage: setup + " to create it, then set shared_preload_libraries"),
        };
        var absent = new[] { "pg_stat_kcache", "pg_qualstats" };

        var aurora = ViewerDataService.BuildPostgresCollectorHealth(
            Server(MonitoredEngineKind.AuroraPostgres), collectors, facts, absent).Single(r => r.Collector == "pg_kernel_stats");
        Assert.True(aurora.IsPermanentGap);
        Assert.False(aurora.IsFault);
        Assert.Equal("Not collected on this engine", aurora.Status);
        Assert.Contains("does not offer the pg_stat_kcache extension", aurora.Explanation, StringComparison.Ordinal);
        Assert.DoesNotContain(setup, aurora.Explanation, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_preload_libraries", aurora.Explanation, StringComparison.Ordinal);

        /* #12551: Aurora never offers it, so an unread list changes nothing. Amazon RDS has the stock kind, so the stored RDS fact says it. */
        var rdsServer = Server(MonitoredEngineKind.Postgres);
        rdsServer.AwsRdsKind = AwsRdsKind.Rds;
        foreach (var server in new[] { Server(MonitoredEngineKind.AuroraPostgres), rdsServer })
        {
            var managed = ViewerDataService.BuildPostgresCollectorHealth(server, collectors, facts, null).Single(r => r.Collector == "pg_kernel_stats");
            Assert.True(managed.IsPermanentGap);
            Assert.False(managed.IsFault);
            Assert.DoesNotContain(setup, managed.Explanation, StringComparison.Ordinal);
        }

        /* Vanilla PostgreSQL is untouched even when handed the same list. */
        var vanilla = ViewerDataService.BuildPostgresCollectorHealth(
            Server(MonitoredEngineKind.Postgres), collectors, facts, absent).Single(r => r.Collector == "pg_kernel_stats");
        Assert.False(vanilla.IsPermanentGap);
        Assert.True(vanilla.IsFault);
        Assert.Contains(setup, vanilla.Explanation, StringComparison.Ordinal);
    }

    /// <summary>
    /// #12296: <c>pg_cpu_utilization</c> and <c>pg_wait_insights</c> run on Aurora and plain RDS, and a stock-kind server is self-hosted or RDS. The kind
    /// axis no longer gates them, so the Overview grid asks the run record: no run of either for a stock-kind server is an engine gap (not a fault), a run
    /// means RDS and the collector is expected, and an unread record makes no claim.
    /// </summary>
    [Fact]
    public void TheOverviewGrid_SaysAStockServerWithNoRunsDoesNotCollectTheRdsOnlyCollectors_AndAnRdsServerWithRunsDoes()
    {
        var collectors = ViewerPostgresTabs.PostgresCollectors();
        var rdsOnly = new[] { "pg_cpu_utilization", "pg_wait_insights" };
        var none = Array.Empty<ViewerDataService.PostgresCollectorLogFacts>();

        var selfHosted = ViewerDataService.BuildPostgresCollectorHealth(
            Server(MonitoredEngineKind.Postgres), collectors, none, rdsEndpointRan: new HashSet<string>());
        foreach (var name in rdsOnly)
        {
            var row = selfHosted.Single(r => r.Collector == name);
            Assert.True(row.IsPermanentGap, name);
            Assert.False(row.IsFault, name);
            Assert.Equal("Not collected on this engine", row.Status);
            Assert.Contains("Aurora or RDS endpoint", row.Explanation, StringComparison.Ordinal);
        }

        var rds = ViewerDataService.BuildPostgresCollectorHealth(
            Server(MonitoredEngineKind.Postgres), collectors, none, rdsEndpointRan: new HashSet<string>(rdsOnly));
        foreach (var name in rdsOnly)
        {
            Assert.False(rds.Single(r => r.Collector == name).IsPermanentGap, name);
        }

        var unread = ViewerDataService.BuildPostgresCollectorHealth(Server(MonitoredEngineKind.Postgres), collectors, none);
        Assert.All(rdsOnly, name => Assert.False(unread.Single(r => r.Collector == name).IsPermanentGap, name));

        /* Aurora has the fact in its kind, so an Aurora server with no runs is a collector to chase, not a gap. */
        var aurora = ViewerDataService.BuildPostgresCollectorHealth(
            Server(MonitoredEngineKind.AuroraPostgres), collectors, none, rdsEndpointRan: new HashSet<string>());
        foreach (var name in rdsOnly)
        {
            var row = aurora.Single(r => r.Collector == name);
            Assert.False(row.IsPermanentGap, name);
            Assert.True(row.IsFault, name);
        }
    }

    // ── Empty-state prose ────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Every note element the PostgreSQL XAML declares is actually filled by the loaders, and every panel
    /// collector goes through <c>PanelNote</c> — the one place that asks
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/> first. A panel whose note is never
    /// assigned is a blank rectangle with no explanation, which is the defect, not a cosmetic gap.
    /// </summary>
    [Fact]
    public void EveryPostgresPanel_ExplainsItsOwnEmptyState()
    {
        var xaml = ViewerFile("ViewerServerTab.xaml");
        /* #6385: the trend charts' notes are filled in the PostgreSQL trend partial. */
        var loaders = ViewerFile("ViewerServerTab.Postgres.cs") + ViewerFile("ViewerServerTab.PgTrends.cs");

        var notes = Regex
            .Matches(xaml, "x:Name=\"(Pg[A-Za-z]*Note)\"")
            .Select(m => m.Groups[1].Value)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

        Assert.True(notes.Count >= ViewerPostgresTabs.All.Count,
            $"Only {notes.Count} PostgreSQL note elements found in the XAML; expected at least one per tab.");

        /* #7410: a note filled through ShowNote(Name, ...) is filled the same as one assigned to Name.Text. */
        var unfilled = notes.Where(n => !loaders.Contains($"{n}.Text", StringComparison.Ordinal) && !loaders.Contains($"ShowNote({n},", StringComparison.Ordinal)).ToList();
        Assert.True(unfilled.Count == 0,
            "PostgreSQL panel note(s) are declared in the XAML and never filled, so those panels can be " +
            "blank with no explanation: " + string.Join(", ", unfilled));

        /* The ONE stated exemption: pg_database_size_stats (V136, #3691) is written by its collector and read by
           nothing yet — the analysis consumer (lane 32) and its Viewer panel are follow-on lanes on #3691. It is
           PLACED on the Storage tab (the placement census above has no exemption path, deliberately) and the
           tab's note tells the operator it is collected and not yet drawn; PgRegistryPanelPlacementTests carries
           the matching entry. Both come off in the panel's PR. */
        var placedNotDrawn = new HashSet<string>(StringComparer.Ordinal) { "pg_database_size_stats", "pg_standby_stats" /* #12099: served by get_pg_standby_stats, no WPF panel */, "pg_slru_stats" /* #12136: served as get_pg_write_stats' slru list, no WPF panel */, "pg_wait_insights" /* #12055: served by get_pg_wait_sampling, no WPF panel */ };

        var unasked = ViewerPostgresTabs.All
            .SelectMany(t => t.Collectors)
            .Distinct(StringComparer.Ordinal)
            .Where(c => !placedNotDrawn.Contains(c))
            .Where(c => !loaders.Contains($"\"{c}\"", StringComparison.Ordinal))
            .OrderBy(c => c, StringComparer.Ordinal)
            .ToList();

        Assert.True(unasked.Count == 0,
            "Panel collector(s) are never named in the loaders, so their panel never asks the capability " +
            "question and cannot print the engine sentence: " + string.Join(", ", unasked));
    }

    // ── Display projections: the sentinels never reach a cell ────────────────────────────────────

    /// <summary>
    /// The store's <c>-1</c> not-applicable sentinel never renders as a number. It is <c>-1</c> and not
    /// <c>0</c> precisely because <c>0</c> would read as a measurement — "started this instant", "retains
    /// nothing" — and printing <c>-1</c> in a grid makes exactly that mistake one step later.
    /// </summary>
    [Fact]
    public void TheNotApplicableSentinel_NeverRendersAsANumber()
    {
        Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.Bytes(-1));
        Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.Count(-1));
        Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.Milliseconds(-1));
        Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.ByteDelta(-1, 4096));
        Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.ByteDelta(4096, -1));

        /* Zero is a real measurement and must NOT be swallowed by the same guard. */
        Assert.Equal("0 B", PgDisplay.Bytes(0));
        Assert.Equal("0", PgDisplay.Count(0));
        Assert.Equal("0 ms", PgDisplay.Milliseconds(0));
    }

    /// <summary>
    /// #8564: one labelled duration format in a column, from milliseconds to days. The clock-style text it replaced ("02:05", "1.08:23:10")
    /// sat beside "41 ms" in the Backend Age column and read as hours and minutes as easily as minutes and seconds.
    /// </summary>
    [Theory]
    [InlineData(41L, "41 ms")]
    [InlineData(999L, "999 ms")]
    [InlineData(1_000L, "1s")]
    [InlineData(59_999L, "59s")]
    [InlineData(125_000L, "2m 5s")]
    [InlineData(3_600_000L, "1h 0m")]
    [InlineData(3_900_000L, "1h 5m")]
    [InlineData(116_590_000L, "1d 8h 23m")]
    public void Milliseconds_ReadsInOneLabelledFormat(long ms, string expected)
    {
        Assert.Equal(expected, PgDisplay.Milliseconds(ms));
    }

    /// <summary>
    /// A size never renders expressed in its own next unit. The unit is chosen against the quotient and the
    /// quotient is then ROUNDED, so one byte short of a megabyte would otherwise print "1024.0 KB" — a
    /// number that reads as a typo rather than as a size, on every column built over bytes.
    /// </summary>
    [Fact]
    public void ASize_NeverRendersExpressedInItsOwnNextUnit()
    {
        var boundaries = new[]
        {
            1024L * 1024 - 1,                      // one byte short of 1 MB
            1024L * 1024 * 1024 - 1,               // one byte short of 1 GB
            1024L * 1024 * 1024 * 1024 - 1,        // one byte short of 1 TB
        };

        foreach (var value in boundaries)
        {
            Assert.DoesNotContain("1024", PgDisplay.Bytes(value), StringComparison.Ordinal);
        }

        /* The exact boundaries and the last value below them still read correctly — a guard that fixed the
           rounding by breaking the ordinary case would be worse than the defect. */
        Assert.Equal("1,023 B", PgDisplay.Bytes(1023));
        Assert.StartsWith("1.0 KB", PgDisplay.Bytes(1024), StringComparison.Ordinal);
        Assert.StartsWith("1.0 MB", PgDisplay.Bytes(1024 * 1024), StringComparison.Ordinal);
        Assert.StartsWith("1.0 MB", PgDisplay.Bytes(1024L * 1024 - 1), StringComparison.Ordinal);
    }

    /// <summary>
    /// In every PostgreSQL row style, the LEAST severe highlight is declared first.
    ///
    /// <para>WPF applies the LAST matching <c>DataTrigger</c> when several set the same property, and these
    /// flags are not exclusive — an invalidated replication slot is usually also inactive, because its
    /// subscriber has already gone. Declaring the informational amber last paints it over the red on exactly
    /// the rows that need the red, which understates severity to someone scanning row colours. Asserted as a
    /// rule over every row style on these tabs rather than fixed on the one grid where review found it.</para>
    /// </summary>
    [Fact]
    public void EveryPostgresRowStyle_DeclaresItsSeverestHighlightLast()
    {
        var xaml = ViewerFile("ViewerServerTab.xaml");
        var pgRegion = xaml[xaml.IndexOf("<TabItem x:Name=\"PgOverviewTab\"", StringComparison.Ordinal)..];

        /* 2 = act on this, 1 = read this. A flag with no entry fails the scan rather than being skipped:
           an unranked highlight is one nobody decided the severity of.

           3 is a later addition and is NOT a severity: it is "this row carries no trustworthy number at
           all", which has to outrank every severity because colouring such a row BY a severity asserts
           exactly what the flag denies. Only estimate suppression has earned it (#2542). Ranking it 2
           alongside IsHighBloat would leave their order unconstrained here, and the guarantee that a
           suppressed estimate is never painted as a high one is the whole point. */
        var severity = new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["IsFault"] = 2,
            ["IsInvalidated"] = 2,
            ["AutovacuumDisabled"] = 2,
            /* An INVALID index is act-on-this: the planner will never use it while writes still maintain
               it, so it is the one index state where "unused" and "safe to remove" genuinely coincide. */
            ["IsInvalid"] = 2,
            ["IsPermanentGap"] = 1,
            ["IsInactive"] = 1,
            /* #12101: a subscription with no apply worker or with errors in the window is act-on-this, and its grid has this one highlight. */
            ["IsStalled"] = 2,
            /* Read-this. An unscanned index is a CANDIDATE, never a conclusion, so it must never be
               painted over an invalid one - the amber says "look", the red says "this is broken". */
            ["IsUnscanned"] = 1,
            /* Read-this, and NOT a weaker version of the red below it (#2540). A session idle in
               transaction that pins NOTHING holds a connection and its locks and costs VACUUM exactly
               zero, so it must never be painted over a session that IS pinning the horizon: that would
               show the harmless shape in the colour reserved for the harmful one. */
            ["IsLongIdleTransaction"] = 1,
            /* Act-on-this: a SUSTAINED xmin holder is the thing actually starving vacuum across the whole
               cluster. Sustained, not any sighting - every write transaction is momentarily the oldest
               holder, and the projection is what draws that line. */
            ["IsSustainedHorizonHolder"] = 2,
            /* High estimated bloat is act-on-this, but only ever on a row whose estimate was PUBLISHED. */
            ["IsHighBloat"] = 2,
            /* And a SUPPRESSED estimate outranks it, which is the one entry here that is not a severity at
               all. The row has no trustworthy percentage; colouring it by one would assert exactly what the
               suppression denies, so it is ranked highest to guarantee it is declared - and therefore
               painted - last. */
            ["EstimateSuppressed"] = 3,
            /* The second row-state to earn 3, and for the same reason rather than by analogy (#2540): a
               session whose state columns PostgreSQL redacted - because the monitoring login lacks
               pg_monitor - carries no trustworthy observation at all. Its duration, its state and its
               idle-in-transaction count all came back NULL, so painting it either amber or red would be an
               artefact of a missing GRANT dressed as a finding about the workload. */
            ["StateUnknown"] = 3,
        };

        var styles = Regex.Matches(pgRegion, "<Style.Triggers>(.*?)</Style.Triggers>", RegexOptions.Singleline);
        Assert.True(styles.Count >= 3,
            $"Only {styles.Count} PostgreSQL row styles found; the scan is not matching the XAML's shape.");

        var problems = new List<string>();
        foreach (Match style in styles)
        {
            var flags = Regex
                .Matches(style.Groups[1].Value, "DataTrigger Binding=\"\\{Binding (\\w+)\\}\"")
                .Select(m => m.Groups[1].Value)
                .ToList();

            foreach (var flag in flags.Where(f => !severity.ContainsKey(f)))
            {
                problems.Add($"'{flag}' has no severity ranking — add one rather than leaving it unordered");
            }

            for (var i = 1; i < flags.Count; i++)
            {
                if (severity.TryGetValue(flags[i - 1], out var previous) &&
                    severity.TryGetValue(flags[i], out var current) &&
                    current < previous)
                {
                    problems.Add($"'{flags[i]}' (severity {current}) is declared after '{flags[i - 1]}' " +
                                 $"(severity {previous}); WPF applies the LAST match, so the milder state wins");
                }
            }
        }

        Assert.True(problems.Count == 0,
            "PostgreSQL row highlight(s) declared in the wrong order:\n  " + string.Join("\n  ", problems));
    }

    // ── Session states: the sentinel, and the two surfaces that must agree about it ──────────────

    /// <summary>
    /// <c>peak_horizon_age</c> of <c>-1</c> reaches the grid as WORDS, never as a number and never as the
    /// em dash the rest of this projection uses.
    ///
    /// <para>This is the one place the class's own sentinel rule is deliberately broken, and the break is
    /// the feature. Everywhere else <c>-1</c> means "not measured" and the dash says so. Here it means the
    /// session held neither a snapshot nor a transaction id in ANY sample — a measured finding, and the
    /// finding that separates a session starving vacuum from one costing it nothing. A dash would file it
    /// under missing data; a <c>-1</c> would read as a small age beside a long idle duration. Both readings
    /// end with somebody terminating a harmless backend.</para>
    /// </summary>
    [Fact]
    public void ASessionThatPinnedNothing_SaysSoInWords_NotWithANumberOrADash()
    {
        var pinnedNothing = PgDisplay.SessionState(SessionRow(peakHorizonAge: -1));

        Assert.Equal(PgDisplay.PinsNothingText, pinnedNothing.PeakHorizonAge);
        Assert.NotEqual(PgDisplay.NotApplicableText, pinnedNothing.PeakHorizonAge);
        Assert.DoesNotContain("-1", pinnedNothing.PeakHorizonAge, StringComparison.Ordinal);

        /* And a real age still renders as one, labelled in the unit it is actually in — transactions, not
           time. A guard that turned every horizon age into prose would be worse than the defect. */
        var pinned = PgDisplay.SessionState(SessionRow(peakHorizonAge: 4_200_000));
        Assert.Contains("4,200,000", pinned.PeakHorizonAge, StringComparison.Ordinal);
        Assert.Contains("transactions", pinned.PeakHorizonAge, StringComparison.Ordinal);
    }

    /// <summary>#8664: a count of one is "1 transaction", not "1 transactions", and zero and many keep the plural.</summary>
    [Theory]
    [InlineData(0L, "0 transactions")]
    [InlineData(1L, "1 transaction")]
    [InlineData(2L, "2 transactions")]
    [InlineData(4_200_000L, "4,200,000 transactions")]
    public void APinnedHorizonAge_AgreesWithItsCountInNumber(long age, string expected)
    {
        Assert.Equal(expected, PgDisplay.SessionState(SessionRow(peakHorizonAge: age)).PeakHorizonAge);
    }

    /// <summary>#8664: the logging audit is shared with the MCP reply, but the Viewer has no tool and no field of those names.</summary>
    [Fact]
    public void TheLoggingAuditRows_NameNoMcpToolAndNoMcpField()
    {
        var names = new[] { "log_min_duration_statement", "log_lock_waits", "log_temp_files", "log_autovacuum_min_duration", "log_checkpoints", "auto_explain.log_min_duration" };
        var audits = new List<DarlingPgLoggingAudit.Result>
        {
            /* A snapshot that holds none of the six settings: every verdict is unknown, which has its own wording. */
            DarlingPgLoggingAudit.Audit([new DarlingPgLoggingAuditReader.PgLoggingSettingRow("work_mem", "4096", "kB", "user", "default", "4096", false, DateTime.UtcNow)]),
        };
        foreach (var (setting, restart) in new[] { ("off", true), ("on", false), ("-1", false), ("0", false), ("1000", false), ("garbled", false) })
        {
            audits.Add(DarlingPgLoggingAudit.Audit(names
                .Select(name => new DarlingPgLoggingAuditReader.PgLoggingSettingRow(name, setting, null, "superuser", "user", "off", restart, DateTime.UtcNow))
                .ToList()));
        }

        foreach (var audit in audits)
        {
            foreach (var row in audit.Facets.Select(PgDisplay.LoggingAudit))
            {
                foreach (var text in new[] { row.Unlocks, row.Recommended, row.CostNote, row.Remedy, row.PendingRestart })
                {
                    Assert.DoesNotMatch("get_pg_|cost_note|pending_restart_settings", text);
                }
            }
        }
    }

    /// <summary>
    /// #8014: the xmin grid's Held In column divides over the captures in the window, not over the source's own rows. The collector
    /// stores nothing on a capture with no holder, so a session seen in 2 captures that won both has 2 rows and 2 wins, and "2 of 2"
    /// read the same as a slot that held the horizon all window.
    /// </summary>
    [Fact]
    public void XminHeldIn_ASourceSeenTwiceThatWonBoth_DoesNotReadAsTwoOfTwo()
    {
        var seenTwice = XminRow(samplesAsWinner: 2, samples: 2);

        var shown = PgDisplay.Xmin(seenTwice, capturesInWindow: 60);

        Assert.Equal("2 of 60 captures", shown.WinnerShare);
        Assert.DoesNotContain("2 of 2", shown.WinnerShare, StringComparison.Ordinal);
    }

    /// <summary>
    /// The column sorts by the same share it shows (#8014): over the window's captures, so a source that won twice sorts below
    /// one that won 58 times even though both won every row of their own.
    /// </summary>
    [Fact]
    public void XminHeldIn_SortsByTheShareOverTheWindow_NotOverTheSourcesOwnRows()
    {
        var transient = PgDisplay.Xmin(XminRow(samplesAsWinner: 2, samples: 2), capturesInWindow: 60);
        var chronic = PgDisplay.Xmin(XminRow(samplesAsWinner: 58, samples: 58), capturesInWindow: 60);

        Assert.Equal("58 of 60 captures", chronic.WinnerShare);
        Assert.Equal(2 / 60.0, transient.WinnerShareSort);
        Assert.Equal(58 / 60.0, chronic.WinnerShareSort);
        Assert.True(transient.WinnerShareSort < chronic.WinnerShareSort);
    }

    /// <summary>A window with no captures has nothing to divide by: the dash and no sort key, as get_pg_xmin_horizon's null.</summary>
    [Fact]
    public void XminHeldIn_AWindowWithNoCaptures_ReadsAsNotApplicable()
    {
        var shown = PgDisplay.Xmin(XminRow(samplesAsWinner: 2, samples: 2), capturesInWindow: 0);

        Assert.Equal(PgDisplay.NotApplicableText, shown.WinnerShare);
        Assert.Null(shown.WinnerShareSort);
    }

    private static DarlingPgXminReader.PgXminRow XminRow(long samplesAsWinner, long samples) =>
        new("session", DateTime.UtcNow, XminAge: 10, Holder: "pid 1", Detail: null, IsWinner: false,
            PeakXminAge: 10, SamplesAsWinner: samplesAsWinner, Samples: samples);

    /// <summary>
    /// The viewer's three row flags agree with the MCP surface's severity band on the same row.
    ///
    /// <para><b>Why this pin has to exist at all.</b> The viewer does not reference the service project, so
    /// <c>PgDisplay</c> cannot call <c>DarlingMcpPgSessionStatesTools.SessionSeverity</c> and holds its own
    /// copy of both thresholds. That is exactly the shape #2542 refused for the bloat estimate — two
    /// matching literals in two projects is how two surfaces come to disagree, silently, about whether a
    /// session is starving somebody's vacuum. <c>Darling.Tests</c> is the one assembly that references
    /// both, so the agreement is asserted here rather than assumed: move either threshold on either side
    /// and this goes red.</para>
    /// </summary>
    [Theory]
    /* A sustained holder: the critical band, and the only one that gets the red. */
    [InlineData(10, 9, 10, 0L, 5_000_000L, false, "Critical")]
    /* #7381: the floor is 2 holder samples, so 2 of 2 is still red. */
    [InlineData(2, 2, 0, 1_000L, 5_000_000L, false, "Critical")]
    /* #7381: 1 of 1 is a sighting, not a hold, and so is the monitor's own sampler (1 of 1, age 0). */
    [InlineData(1, 1, 0, 1_000L, 5_000_000L, false, "Healthy")]
    [InlineData(1, 1, 0, 1_000L, 0L, false, "Healthy")]
    /* #7381: always the oldest, but at age 0 nothing waited behind it. */
    [InlineData(5, 5, 0, 1_000L, 0L, false, "Healthy")]
    /* Idle in transaction, long, pinning NOTHING: the warning band and the amber. The correction this
       whole feature exists to make. */
    [InlineData(10, 0, 10, 600_000L, -1L, false, "Warning")]
    /* The same shape under the attention threshold: Healthy, no paint. */
    [InlineData(10, 0, 10, 30_000L, -1L, false, "Healthy")]
    /* A passing sighting — one capture out of ten — is normal write traffic, and lands on Healthy for that
       reason rather than by accident: every write transaction is briefly the oldest xmin holder, so a band
       of its own would paint the whole instance and teach people to ignore the column. The sample counts
       are on the row for anyone who wants to see the difference between one sighting and ninety-eight.

       Note it reaches the SAME band as the row above it from a completely different direction — one is a
       short idle transaction, the other a brief holder — which is why both cases are here: a bug that
       routed either of them to Warning or Critical would still pass a single-case test. */
    [InlineData(10, 1, 0, 1_000L, 5_000_000L, false, "Healthy")]
    /* THE CASE THAT WAS MISSING, and its absence hid a real cross-surface bug (found in review): a PASSING
       holder — 3 of 10, below the sustained threshold — that is ALSO idle in transaction past the attention
       floor, with a real horizon age because it genuinely pinned. No other row here combines
       holderSamples > 0 with peakHorizonAge >= 0 AND a long idle, so nothing exercised the path where the
       MCP band said Warning and the viewer flag fired not at all.

       Warning is the right answer and the VIEWER was the side that was wrong. is_horizon_holder means
       OLDEST on the instance rather than HOLDS, so several genuinely long idle transactions each take turns
       being oldest, none of them clears the sustained threshold, and gating the amber on "pinned nothing"
       painted every one of them Healthy — the dangerous direction. */
    [InlineData(10, 3, 10, 600_000L, 40_000L, false, "Warning")]
    /* Redacted: its own band above every severity, and neither of the other two flags may fire. */
    [InlineData(10, 9, 10, 600_000L, -1L, true, "Unknown")]
    public void TheViewerFlags_AgreeWithTheMcpSeverityBand(
        int sampleCount, int holderSamples, int idleSamples, long peakStateMs, long peakHorizonAge,
        bool redacted, string expectedBand)
    {
        var row = SessionRow(
            sampleCount: sampleCount, holderSamples: holderSamples, idleSamples: idleSamples,
            peakStateMs: peakStateMs, peakHorizonAge: peakHorizonAge, redacted: redacted);

        Assert.Equal(expectedBand, DarlingMcpPgSessionStatesTools.SessionSeverity(row));

        var display = PgDisplay.SessionState(row);

        Assert.Equal(expectedBand == "Critical", display.IsSustainedHorizonHolder);
        Assert.Equal(expectedBand == "Warning", display.IsLongIdleTransaction);
        Assert.Equal(expectedBand == "Unknown", display.StateUnknown);

        /* At most one flag is ever set, so the trigger ORDER decides nothing about which colour a row
           takes — it only guarantees the outcome if that ever stops being true. */
        var lit = new[] { display.IsSustainedHorizonHolder, display.IsLongIdleTransaction, display.StateUnknown }
            .Count(f => f);
        Assert.True(lit <= 1, $"{lit} row flags fired for band '{expectedBand}'; the bands are exclusive.");
    }

    /// <summary>The idle threshold the viewer copies is the same number the MCP surface decides on.
    /// Asserted directly as well as behaviourally above, because a drift caught at the constant names the
    /// defect, while a drift caught only through a fixture names a row.</summary>
    [Fact]
    public void TheCopiedIdleThreshold_IsTheOneTheReadUses()
    {
        Assert.Equal(
            DarlingMcpPgSessionStatesTools.IdleWithoutHorizonAttentionMs,
            PgDisplay.IdleWithoutHorizonAttentionMs);
    }

    /// <summary>A session-state row with everything but the fields under test held at a harmless
    /// default.</summary>
    private static DarlingPgSessionStatesReader.PgSessionStateRow SessionRow(
        int sampleCount = 10, int holderSamples = 0, int idleSamples = 0, long peakStateMs = 0,
        long peakHorizonAge = -1, bool redacted = false) =>
        new(
            BackendId: 1, Pid: 4242, DatabaseName: "appdb", Username: "app", ApplicationName: "orders-api",
            ClientAddr: "10.0.0.7", BackendType: "client backend", LastState: "idle in transaction",
            LastWaitEventType: "Client", LastWaitEvent: "ClientRead", LastCommandTag: "UPDATE",
            LastQueryId: 987654321, FirstSeenAt: new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified),
            LastSeenAt: new DateTime(2026, 1, 1, 1, 0, 0, DateTimeKind.Unspecified),
            SampleCount: sampleCount, IdleInTransactionSamples: idleSamples,
            HorizonHolderSamples: holderSamples, PeakStateDurationMs: peakStateMs,
            PeakXactDurationMs: peakStateMs, PeakQueryDurationMs: -1,
            PeakBackendDurationMs: peakStateMs + 1_000, PeakHorizonAge: peakHorizonAge,
            PeakXminAge: peakHorizonAge, PeakXidAge: -1, StateWasRedacted: redacted, TotalSessions: 212,
            ActiveSessions: 8, IdleInTransactionSessions: 3, ReportableSessions: 3,
            CaptureWasTruncated: false);

    /// <summary>A percentage of nothing is not 0%. Dividing by a zero denominator has no answer, and "0%"
    /// is a claim about a ratio that was never computable.</summary>
    [Fact]
    public void APercentageOfNothing_IsNotZeroPercent()
    {
        Assert.Equal(PgDisplay.NotApplicableText, PgDisplay.Percent(0, 0));
        Assert.StartsWith("0", PgDisplay.Percent(0, 100), StringComparison.Ordinal);
    }

    /// <summary>
    /// Aurora reports NULL across the whole <c>pg_stat_io</c> write side, because backends there do not
    /// write data files. The read carries that as a flag so the cell can say "not tracked"; a 0 would claim
    /// a measurement nobody took.
    /// </summary>
    [Fact]
    public void AnUntrackedIoCounter_SaysSo_RatherThanReadingZero()
    {
        var aurora = PgDisplay.Io(new PerformanceMonitor.Darling.Storage.DarlingPgIoReader.PgIoRow(
            "client backend", "relation", "normal", Reads: 10, ReadTimeMs: 1.0, Hits: 5, Extends: 0,
            ExtendTimeMs: 0, Evictions: 0, Reuses: 0, Writes: 0, WriteTimeMs: 0, OpBytes: 8192,
            WriteCountersTracked: false, StatsReset: null,
            /* A pre-18 server: op_bytes is the byte answer and the measured columns do not exist. */
            ReadBytes: 0, WriteBytes: 0, ExtendBytes: 0, ByteCountersTracked: false),
            totalReadTimeMs: 1.0);

        Assert.Equal("not tracked", aurora.Writes);
        Assert.Equal("not tracked", aurora.WriteTimeMs);

        var selfManaged = PgDisplay.Io(new PerformanceMonitor.Darling.Storage.DarlingPgIoReader.PgIoRow(
            "client backend", "relation", "normal", Reads: 10, ReadTimeMs: 1.0, Hits: 5, Extends: 0,
            ExtendTimeMs: 0, Evictions: 0, Reuses: 0, Writes: 0, WriteTimeMs: 0, OpBytes: 8192,
            WriteCountersTracked: true, StatsReset: null,
            ReadBytes: 0, WriteBytes: 0, ExtendBytes: 0, ByteCountersTracked: false),
            totalReadTimeMs: 1.0);

        Assert.Equal("0", selfManaged.Writes);
    }

    /// <summary>
    /// #3955: across a window holding a postmaster restart, the checkpoint figures a shutdown checkpoint lands in
    /// are blank (the shared reader nulls them), and each of those rows SAYS the restart is why, rather than leaving
    /// the reader to guess between the major and a reset. The timed and completed counts, which a restart does not
    /// move, keep their figures and their own notes, and the same window without a restart reads as before.
    /// </summary>
    [Fact]
    public void AWriteStatsWindowHoldingARestart_SaysSoOnEveryBlankCheckpointRow()
    {
        var across = PgDisplay.WriteStatsRows(WriteStats(restarted: true));
        var steady = PgDisplay.WriteStatsRows(WriteStats(restarted: false));

        foreach (var metric in new[] { "Requested", "Write Time (ms)", "Sync Time (ms)", "Buffers Written" })
        {
            var blank = Assert.Single(across, r => r.Group == "Checkpoints" && r.Metric == metric);
            Assert.Equal(PgDisplay.NotApplicableText, blank.Value);
            Assert.StartsWith("Blank: PostgreSQL restarted inside this window.", blank.Note, StringComparison.Ordinal);

            var stated = Assert.Single(steady, r => r.Group == "Checkpoints" && r.Metric == metric);
            Assert.NotEqual(PgDisplay.NotApplicableText, stated.Value);
            Assert.DoesNotContain("restart", stated.Note, StringComparison.OrdinalIgnoreCase);
        }

        /* SLRU can be blank for two reasons, so its restart note names both. */
        Assert.Contains("across a restart inside this window", Assert.Single(across, r => r.Metric == "SLRU Written").Note, StringComparison.Ordinal);
        Assert.DoesNotContain("restart", Assert.Single(steady, r => r.Metric == "SLRU Written").Note, StringComparison.OrdinalIgnoreCase);

        foreach (var metric in new[] { "Timed", "Completed" })
        {
            var kept = Assert.Single(across, r => r.Group == "Checkpoints" && r.Metric == metric);
            Assert.Equal(48L.ToString("N0", System.Globalization.CultureInfo.CurrentCulture), kept.Value);
            Assert.DoesNotContain("restart", kept.Note, StringComparison.OrdinalIgnoreCase);
        }
    }

    /// <summary>
    /// #12169: an Aurora server's checkpointer counters tick on a clock and carry no buffers, so the write stats caption carries the same
    /// note the MCP tool serves (the shared member, not retyped words) instead of the stock max_wal_size sentence, and its blank-value sentence
    /// is not the stock one. A stock server and a server whose engine kind is missing or unrecognised keep the stock caption.
    /// </summary>
    [Fact]
    public void TheWriteStatsCaption_OnAurora_CarriesTheSharedCheckpointNote_AndAStockOrUnknownKindKeepsTheStockCaption()
    {
        var aurora = PgDisplay.WriteStatsCaption(MonitoredEngineKind.AuroraPostgres);
        var stock = PgDisplay.WriteStatsCaption(MonitoredEngineKind.Postgres);

        Assert.Contains(PerformanceMonitor.Common.PgWriteStatsText.AuroraCheckpointNote, aurora, StringComparison.Ordinal);
        Assert.DoesNotContain(PerformanceMonitor.Common.PgWriteStatsText.AuroraCheckpointNote, stock, StringComparison.Ordinal);
        Assert.NotEqual(stock, aurora);

        /* The stock caption ends on the sentence about a blank value, cut from the stock text here. The Aurora caption's blank value has another reason, so it ends differently. */
        var stockBlankSentenceStart = stock.LastIndexOf(". ", StringComparison.Ordinal);
        Assert.True(stockBlankSentenceStart > 0, stock);
        Assert.DoesNotContain(stock[(stockBlankSentenceStart + 2)..], aurora, StringComparison.Ordinal);

        Assert.Equal(stock, PgDisplay.WriteStatsCaption(null));
        Assert.Equal(stock, PgDisplay.WriteStatsCaption("an-engine-this-build-does-not-know"));
    }

    /// <summary>
    /// #12469: the Full Page Images row drops its checkpoint_timeout reading when its value is blank (#12451), so the note the panel shows for a stock
    /// row leaves out the full-page images sentence for that row as well. A row that carries a value keeps the sentence, and an Aurora note never has it.
    /// </summary>
    [Fact]
    public void TheWriteStatsCaption_OfAStockServerBelow14_WithNoWalValues_LeavesOutTheFullPageImagesSentence()
    {
        var noWal = WriteStats(restarted: false) with
        {
            WalRecords = null, WalFpi = null, WalBytes = null, WalBuffersFull = null, WalWrite = null, WalSync = null, WalWriteTimeMs = null, WalSyncTimeMs = null,
        };
        var withWal = WriteStats(restarted: false);

        var blankRow = Assert.Single(PgDisplay.WriteStatsRows(noWal, MonitoredEngineKind.Postgres, postgresMajor: 12), r => r.Group == "WAL" && r.Metric == "Full Page Images");
        Assert.Equal(PgDisplay.NotApplicableText, blankRow.Value);

        var blank = PgDisplay.WriteStatsNote(noWal, MonitoredEngineKind.Postgres);
        var stated = PgDisplay.WriteStatsNote(withWal, MonitoredEngineKind.Postgres);

        Assert.DoesNotContain("full-page images", blank, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("full-page images", stated, StringComparison.OrdinalIgnoreCase);

        /* The sentence follows the Full Page Images value alone: other WAL values beside a blank one leave it out, and that value beside blank ones keeps it. */
        Assert.DoesNotContain("full-page images", PgDisplay.WriteStatsNote(withWal with { WalFpi = null }, MonitoredEngineKind.Postgres), StringComparison.OrdinalIgnoreCase);
        Assert.Contains("full-page images", PgDisplay.WriteStatsNote(noWal with { WalFpi = 0 }, MonitoredEngineKind.Postgres), StringComparison.OrdinalIgnoreCase);

        /* The rest of the caption stays: the max_wal_size signal and the sentence about a blank value. */
        Assert.Contains("max_wal_size", blank, StringComparison.Ordinal);
        Assert.Contains("not zero", blank, StringComparison.Ordinal);

        var auroraBlank = PgDisplay.WriteStatsNote(noWal, MonitoredEngineKind.AuroraPostgres);
        Assert.Equal(PgDisplay.WriteStatsNote(withWal, MonitoredEngineKind.AuroraPostgres), auroraBlank);
        Assert.DoesNotContain("full-page images", auroraBlank, StringComparison.OrdinalIgnoreCase);

        /* The reset and restart sentences still compose onto the caption the row selects. */
        Assert.Equal(PgDisplay.WriteStatsResetCaption(MonitoredEngineKind.Postgres), PgDisplay.WriteStatsNote(noWal with { ResetDuringWindow = true }, MonitoredEngineKind.Postgres));
        Assert.Equal(blank + " " + PgDisplay.WriteStatsRestartCaption(MonitoredEngineKind.Postgres), PgDisplay.WriteStatsNote(noWal with { PostmasterRestartedDuringWindow = true }, MonitoredEngineKind.Postgres));
    }

    /// <summary>
    /// #12169: on Aurora the Timed, Requested and Sync Time rows make no write, volume or storage claim, and every WAL row
    /// says that Aurora has no pg_stat_wal, so each says something other than the stock row does. Every other row reads
    /// the same on both engines. A stock server, an unrecognised engine kind and a call that names no engine all get the stock rows.
    /// </summary>
    [Fact]
    public void TheRowsThatReadTheStockWay_OnAurora_DifferFromTheStockRows_AndNoOtherRowChanges()
    {
        var aurora = PgDisplay.WriteStatsRows(WriteStats(restarted: false), MonitoredEngineKind.AuroraPostgres);
        var stock = PgDisplay.WriteStatsRows(WriteStats(restarted: false), MonitoredEngineKind.Postgres);

        var readsTheStockWay = new[]
        {
            "Checkpoints/Timed", "Checkpoints/Requested", "Checkpoints/Sync Time (ms)",
            "WAL/Records", "WAL/Full Page Images", "WAL/Bytes", "WAL/Buffers Full", "WAL/Writes", "WAL/Syncs", "WAL/Write Time (ms)", "WAL/Sync Time (ms)",
        };

        Assert.Equal(stock.Count, aurora.Count);
        for (var i = 0; i < stock.Count; i++)
        {
            var name = stock[i].Group + "/" + stock[i].Metric;
            Assert.Equal(name, aurora[i].Group + "/" + aurora[i].Metric);
            Assert.Equal(stock[i].Value, aurora[i].Value);

            if (readsTheStockWay.Contains(name))
            {
                Assert.NotEqual(stock[i].Note, aurora[i].Note);
            }
            else
            {
                Assert.Equal(stock[i].Note, aurora[i].Note);
            }
        }

        foreach (var kind in new[] { null, "an-engine-this-build-does-not-know" })
        {
            var other = PgDisplay.WriteStatsRows(WriteStats(restarted: false), kind);
            Assert.Equal(stock.Select(r => r.Note), other.Select(r => r.Note));
        }

        Assert.Equal(stock.Select(r => r.Note), PgDisplay.WriteStatsRows(WriteStats(restarted: false)).Select(r => r.Note));
    }

    /// <summary>
    /// #12451: a stock server below PostgreSQL 14 has no pg_stat_wal, so each blank WAL row carries the reason the MCP reply and the web panel give (the shared
    /// clause), and the Full Page Images row drops its checkpoint_timeout reading with its value. A major 16 target with WAL values reads as before, whatever
    /// the major of a target whose row carries WAL values, and an Aurora target keeps its own reason at any major.
    /// </summary>
    [Fact]
    public void AStockServerBelow14_WithNoWalValues_GivesEachWalRowTheBelow14Reason_AndNoFullPageImagesReading()
    {
        var noWal = WriteStats(restarted: false) with
        {
            WalRecords = null, WalFpi = null, WalBytes = null, WalBuffersFull = null, WalWrite = null, WalSync = null, WalWriteTimeMs = null, WalSyncTimeMs = null,
        };
        var clause = PerformanceMonitor.Common.PgWriteStatsText.WalBelowViewClause(12);

        var below14 = PgDisplay.WriteStatsRows(noWal, MonitoredEngineKind.Postgres, postgresMajor: 12);
        var with16 = PgDisplay.WriteStatsRows(WriteStats(restarted: false), MonitoredEngineKind.Postgres, postgresMajor: 16);
        var unknownMajor = PgDisplay.WriteStatsRows(noWal, MonitoredEngineKind.Postgres);

        var walBelow14 = below14.Where(r => r.Group == "WAL").ToList();
        Assert.Equal(8, walBelow14.Count);
        foreach (var wal in walBelow14)
        {
            Assert.Equal(PgDisplay.NotApplicableText, wal.Value);
            Assert.Contains(clause, wal.Note, StringComparison.Ordinal);
        }

        /* The Full Page Images reading is what the 16 row says after its opening sentence; the blank row does not say it. */
        var fullPageImages16 = Assert.Single(with16, r => r.Group == "WAL" && r.Metric == "Full Page Images").Note;
        var readingStart = fullPageImages16.IndexOf(". ", StringComparison.Ordinal);
        Assert.True(readingStart > 0, fullPageImages16);
        Assert.DoesNotContain(fullPageImages16[(readingStart + 2)..], Assert.Single(walBelow14, r => r.Metric == "Full Page Images").Note, StringComparison.Ordinal);

        /* Every row outside the WAL group reads the same on both targets, and no WAL row of the 16 target carries the reason. */
        Assert.Equal(
            with16.Where(r => r.Group != "WAL").Select(r => r.Note),
            below14.Where(r => r.Group != "WAL").Select(r => r.Note));
        Assert.All(with16.Where(r => r.Group == "WAL"), r => Assert.DoesNotContain(PerformanceMonitor.Common.PgWriteStatsText.WalBelowViewClause(16), r.Note, StringComparison.Ordinal));

        /* No registry major, no reason: the rows read as the stock rows do, and the blank Full Page Images row still has no reading. */
        Assert.All(unknownMajor.Where(r => r.Group == "WAL"), r => Assert.DoesNotContain(clause, r.Note, StringComparison.Ordinal));
        Assert.DoesNotContain(fullPageImages16[(readingStart + 2)..], Assert.Single(unknownMajor, r => r.Group == "WAL" && r.Metric == "Full Page Images").Note, StringComparison.Ordinal);

        /* A registry major that lags an upgrade sits beside real WAL values: the rows read as the 16 target's do. */
        var lagging = PgDisplay.WriteStatsRows(WriteStats(restarted: false), MonitoredEngineKind.Postgres, postgresMajor: 12);
        Assert.Equal(with16.Select(r => r.Note), lagging.Select(r => r.Note));

        /* Aurora keeps its own reason on a major below 14, and does not take this one. */
        var aurora12 = PgDisplay.WriteStatsRows(noWal, MonitoredEngineKind.AuroraPostgres, postgresMajor: 12);
        var aurora16 = PgDisplay.WriteStatsRows(noWal, MonitoredEngineKind.AuroraPostgres, postgresMajor: 16);
        Assert.Equal(aurora16.Select(r => r.Note), aurora12.Select(r => r.Note));
        Assert.All(aurora12.Where(r => r.Group == "WAL"), r => Assert.DoesNotContain(clause, r.Note, StringComparison.Ordinal));
    }

    /// <summary>
    /// #12169: a restart inside the window on an Aurora server. The blank checkpoint rows say it without the shutdown checkpoint and without sending
    /// the reader to a later window, the Requested and Sync Time rows keep their Aurora wording, and the caption's restart sentence does not explain
    /// a shutdown checkpoint. The stock text of each (cut from the stock result here) is not said on Aurora, and a stock or unrecognised engine kind gets it.
    /// </summary>
    [Fact]
    public void ARestartInTheWindow_OnAurora_IsWordedWithoutTheShutdownCheckpoint_InTheRowsAndTheCaption()
    {
        var auroraAcross = PgDisplay.WriteStatsRows(WriteStats(restarted: true), MonitoredEngineKind.AuroraPostgres);
        var stockAcross = PgDisplay.WriteStatsRows(WriteStats(restarted: true), MonitoredEngineKind.Postgres);
        foreach (var metric in new[] { "Requested", "Write Time (ms)", "Sync Time (ms)", "Buffers Written" })
        {
            var blankOnAurora = Assert.Single(auroraAcross, r => r.Group == "Checkpoints" && r.Metric == metric);
            var blankOnStock = Assert.Single(stockAcross, r => r.Group == "Checkpoints" && r.Metric == metric);
            Assert.Equal(PgDisplay.NotApplicableText, blankOnAurora.Value);
            Assert.NotEqual(blankOnStock.Note, blankOnAurora.Note);

            /* Both open with the restart. What the stock note says after it (the shutdown checkpoint and the later window) is cut from the stock text, and the Aurora note does not say it. */
            var restartSentenceEnd = blankOnStock.Note.IndexOf(". ", StringComparison.Ordinal);
            Assert.True(restartSentenceEnd > 0, blankOnStock.Note);
            Assert.StartsWith(blankOnStock.Note[..(restartSentenceEnd + 2)], blankOnAurora.Note, StringComparison.Ordinal);
            Assert.DoesNotContain(blankOnStock.Note[(restartSentenceEnd + 2)..], blankOnAurora.Note, StringComparison.Ordinal);
        }

        Assert.Contains(PgDisplay.WriteStatsRequestedNote(MonitoredEngineKind.AuroraPostgres),
            Assert.Single(auroraAcross, r => r.Group == "Checkpoints" && r.Metric == "Requested").Note, StringComparison.Ordinal);
        Assert.Contains(PgDisplay.WriteStatsSyncTimeNote(MonitoredEngineKind.AuroraPostgres),
            Assert.Single(auroraAcross, r => r.Group == "Checkpoints" && r.Metric == "Sync Time (ms)").Note, StringComparison.Ordinal);

        /* The caption's restart sentence: its stock reason is cut from the stock text, and the Aurora sentence does not give it. */
        var auroraRestart = PgDisplay.WriteStatsRestartCaption(MonitoredEngineKind.AuroraPostgres);
        var stockRestart = PgDisplay.WriteStatsRestartCaption(MonitoredEngineKind.Postgres);
        var stockReasonStart = stockRestart.IndexOf(": ", StringComparison.Ordinal);
        Assert.True(stockReasonStart > 0, stockRestart);
        Assert.NotEqual(stockRestart, auroraRestart);
        Assert.DoesNotContain(stockRestart[(stockReasonStart + 2)..], auroraRestart, StringComparison.Ordinal);
        Assert.Equal(stockRestart, PgDisplay.WriteStatsRestartCaption(null));
        Assert.Equal(stockRestart, PgDisplay.WriteStatsRestartCaption("an-engine-this-build-does-not-know"));
    }

    /// <summary>
    /// #12169: a counter reset inside the window replaces the caption with the reset text, and an Aurora server's panel still carries the shared
    /// checkpoint note after it, so it says what the checkpoint figures mean. A stock or unrecognised engine kind gets the reset text alone.
    /// </summary>
    [Fact]
    public void ACounterResetInTheWindow_OnAurora_KeepsTheSharedCheckpointNoteAfterTheResetText()
    {
        var aurora = PgDisplay.WriteStatsResetCaption(MonitoredEngineKind.AuroraPostgres);
        var stock = PgDisplay.WriteStatsResetCaption(MonitoredEngineKind.Postgres);

        Assert.Contains(PerformanceMonitor.Common.PgWriteStatsText.AuroraCheckpointNote, aurora, StringComparison.Ordinal);
        Assert.DoesNotContain(PerformanceMonitor.Common.PgWriteStatsText.AuroraCheckpointNote, stock, StringComparison.Ordinal);
        Assert.StartsWith(stock, aurora, StringComparison.Ordinal);
        Assert.Equal(stock, PgDisplay.WriteStatsResetCaption(null));
        Assert.Equal(stock, PgDisplay.WriteStatsResetCaption("an-engine-this-build-does-not-know"));
    }

    // ── Nothing the reader returns is dropped on the floor ───────────────────────────────────────

    /// <summary>
    /// Every field the shared PostgreSQL readers return reaches a viewer grid column, is FOLDED into one
    /// with a stated reason, or the pin fails naming it.
    ///
    /// <para><b>Why this exists as a category rather than as two fixes.</b> Review found two instances of
    /// the same defect in one PR — the replication grid silently dropped <c>Conflicting</c> (a broken
    /// logical slot, invisible on the desktop while the web showed it) and the I/O grid dropped
    /// <c>ExtendTimeMs</c> plus three derived columns. Two instances, one category: a stored field the
    /// reader goes to the trouble of returning and no screen shows. Fixing the instances would have left
    /// the third one to be found by someone else, so the invariant is asserted instead — a projection is
    /// only allowed to omit a field by SAYING SO here, and the saying-so has to name a real field.</para>
    ///
    /// <para>Derived from the shipped record types by reflection, both directions: a field added to a
    /// reader turns this red until a column or an exemption appears, and an exemption for a field that no
    /// longer exists is deleted the moment the reader stops returning it.</para>
    /// </summary>
    [Fact]
    public void EveryFieldTheSharedReadersReturn_ReachesAColumn_OrIsFoldedWithAReason()
    {
        var missing = new List<string>();

        foreach (var (readerRow, displayRow) in ProjectionPairs())
        {
            var shown = displayRow
                .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Select(p => p.Name)
                .ToHashSet(StringComparer.Ordinal);

            foreach (var field in readerRow.GetProperties(BindingFlags.Public | BindingFlags.Instance))
            {
                var key = $"{readerRow.Name}.{field.Name}";
                if (shown.Contains(field.Name) || FoldedFields.ContainsKey(key))
                {
                    continue;
                }

                missing.Add(key);
            }
        }

        Assert.True(missing.Count == 0,
            "Stored PostgreSQL field(s) the shared reader returns reach no viewer column and are not " +
            "recorded as folded. Add a column, or add an entry to FoldedFields saying which column carries " +
            "the fact and why that is the better shape:\n  " +
            string.Join("\n  ", missing.OrderBy(m => m, StringComparer.Ordinal)));
    }

    /// <summary>The ratchet's other half: an exemption may only name a field that still exists, so a
    /// renamed or removed reader field cannot leave a stale excuse behind that quietly covers its
    /// replacement.</summary>
    [Fact]
    public void EveryFoldedField_StillExists_AndSaysWhy()
    {
        var real = ProjectionPairs()
            .SelectMany(pair => pair.Reader
                .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Select(p => $"{pair.Reader.Name}.{p.Name}"))
            .ToHashSet(StringComparer.Ordinal);

        var stale = FoldedFields.Keys.Where(k => !real.Contains(k)).OrderBy(k => k, StringComparer.Ordinal).ToList();
        Assert.True(stale.Count == 0,
            "FoldedFields names field(s) no shared reader returns any more — delete them: " +
            string.Join(", ", stale));

        var unexplained = FoldedFields
            .Where(kv => string.IsNullOrWhiteSpace(kv.Value))
            .Select(kv => kv.Key)
            .ToList();
        Assert.True(unexplained.Count == 0,
            "FoldedFields entr(y/ies) with no reason: " + string.Join(", ", unexplained));
    }

    /// <summary>
    /// Reader row type -> the display class that renders it. Named explicitly rather than matched by
    /// convention, because a naming rule would silently pass a projection that was never wired up.
    /// </summary>
    private static IReadOnlyList<(Type Reader, Type Display)> ProjectionPairs() => new[]
    {
        (typeof(DarlingPgXminReader.PgXminRow), typeof(PgDisplay.XminRow)),
        (typeof(DarlingPgAutovacuumReader.PgAutovacuumRow), typeof(PgDisplay.AutovacuumRow)),
        (typeof(DarlingPgWraparoundReader.PgWraparoundRow), typeof(PgDisplay.WraparoundRow)),
        (typeof(DarlingPgWaitReader.PgWaitRow), typeof(PgDisplay.WaitRow)),
        (typeof(DarlingPgIoReader.PgIoRow), typeof(PgDisplay.IoRow)),
        (typeof(DarlingPgSlotReader.PgSlotRow), typeof(PgDisplay.SlotRow)),
        (typeof(DarlingPgBlockingReader.PgBlockingChainRow), typeof(PgDisplay.ChainRow)),
        (typeof(DarlingPgBlockingReader.PgBlockingCycleRow), typeof(PgDisplay.CycleRow)),
        (typeof(DarlingPgStatementReader.PgStatementRow), typeof(PgDisplay.StatementRow)),
        (typeof(DarlingPgDatabaseReader.PgDatabaseRow), typeof(PgDisplay.DatabaseRow)),
    };

    /// <summary>
    /// Fields a projection deliberately does not give a column of their own, and the column that carries
    /// the fact instead. Every entry is a fold, never a drop: the fact still reaches the operator, in a
    /// shape that reads better than the raw field would.
    /// </summary>
    private static readonly IReadOnlyDictionary<string, string> FoldedFields =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["PgStatementRow.DatabaseName"] = "DatabaseId (shown as Database) — the cell shows the name, or 'database <id>' for a row stored before the name was collected",
            ["PgStatementRow.JitMeasuredExecTimeMs"] = "not shown: it is only the denominator of the JIT share (the execution time of the intervals whose JIT time could be differenced), and the grid shows the JIT time itself (#12054)",
            ["PgStatementRow.MeanExecTimeMs"] = "not shown: it is only the basis StddevExecTimeMs is read against (the mean of the calls whose deviation could be differenced), and the Avg column already shows the window's mean (#12054)",
            ["PgXminRow.IsWinner"] = "IsWinnerText — rendered as a word rather than True/False",
            ["PgXminRow.SamplesAsWinner"] = "WinnerShare — '58 of 60 captures' says more than either half alone",
            ["PgXminRow.Samples"] = "not shown: it is only the captures in which this source recorded a holder, not the window's capture count that WinnerShare divides by (#8014)",
            ["PgXminRow.IsCurrent"] = "not shown: the Viewer reads with includeCleared true, lists only the IsCurrent rows, and the panel note counts the rest as cleared (ClearedRows)",
            ["PgXminRow.LatestCaptureAt"] = "not shown: it is the newest run's time for every row, which the toolbar's window already says",

            ["PgAutovacuumRow.FirstDeadTuples"] = "DeadTupleTrend — the window's start, as a signed delta",
            ["PgAutovacuumRow.FirstSeenAt"] = "DeadTupleTrend — the delta's other end; the window is the toolbar's",
            ["PgAutovacuumRow.TotalBytes"] = "TotalSize — the same number, formatted",
            ["PgAutovacuumRow.IsCurrent"] = "not shown: the Viewer reads with includeCleared true, lists only the IsCurrent rows, and the panel note counts the rest as cleared (ClearedRows)",
            ["PgAutovacuumRow.LatestCaptureAt"] = "not shown: it is the newest run's time for every row, which the toolbar's window already says",

            ["PgWraparoundRow.AllowsConnections"] = "ConnectionsAllowed — as words, because NOT ALLOWED is the finding",
            ["PgWraparoundRow.AutovacuumFreezeMaxAge"] = "FreezeMaxAge — the same setting, without the column's prefix",
            ["PgWraparoundRow.AutovacuumMultixactFreezeMaxAge"] = "MultixactFreezeMaxAge — same",
            ["PgWraparoundRow.IsCurrent"] = "not shown: the Viewer reads with includeCleared true, lists only the IsCurrent rows, and the panel note counts the rest as cleared (ClearedRows)",
            ["PgWraparoundRow.LatestCaptureAt"] = "not shown: it is the newest run's time for every row, which the toolbar's window already says",

            ["PgIoRow.WriteCountersTracked"] = "Writes / WriteTimeMs — they read 'not tracked' rather than 0",
            ["PgIoRow.OpBytes"] = "OpSize — the same number, formatted",
            ["PgIoRow.ReadBytes"] = "ReadVolume — measured on 18, or the estimate marked '(est.)' below it",
            ["PgIoRow.WriteBytes"] = "WriteVolume — same",
            ["PgIoRow.ExtendBytes"] = "not shown: Extends carries the count, and extend VOLUME has no reading the other two do not already give",
            ["PgIoRow.ByteCountersTracked"] = "ReadVolume / WriteVolume — they read '(est.)' or 'not measured' rather than passing an estimate off as a measurement",

            ["PgSlotRow.FirstRetainedWalBytes"] = "RetainedWalTrend — the window's start, as a signed delta",
            ["PgSlotRow.FirstSeenAt"] = "RetainedWalTrend — the delta's other end; the window is the toolbar's",
            ["PgSlotRow.IsActive"] = "ActiveText, and the inactive row highlight",
            ["PgSlotRow.IsCurrent"] = "not shown: the Viewer reads with includeCleared true, lists only the IsCurrent rows, and the panel note counts the rest as cleared (ClearedRows)",
            ["PgSlotRow.LatestCaptureAt"] = "not shown: it is the newest run's time for every row, which the toolbar's window already says",
            ["PgSlotRow.RetainedWalBytes"] = "RetainedWal — the same number, formatted",
            ["PgSlotRow.SafeWalSizeBytes"] = "SafeWalSize — the same number, formatted",

            ["PgBlockingChainRow.MaxDepth"] = "Depth — carries the '(capped)' marker with the number",
            ["PgBlockingChainRow.ChainMayBeTruncated"] = "Depth's '(capped)' marker, and Caveats",
            ["PgBlockingChainRow.QueryTextMayBeTruncated"] = "Caveats — one column for every qualifier on the row",
            ["PgBlockingChainRow.RootIsIdleInTransaction"] = "RootState — 'idle in transaction' replaces the raw state",
            ["PgBlockingChainRow.WorstVictimWaitMs"] = "WorstVictimWait — the -1 sentinel must not render as a number",
            ["PgBlockingChainRow.RootXactDurationMs"] = "RootXactDuration — same sentinel handling",
            ["PgBlockingChainRow.RootQueryDurationMs"] =
                "RootXactDuration — the TRANSACTION's age is what holds the lock; a root idle in transaction "
                + "has no query duration at all, so showing both invites reading the wrong one",

            ["PgStatementRow.SharedBlocksHit"] = "CacheHitPct — one ratio over both cache tiers and both miss sources",
            ["PgStatementRow.OrcacheBlocksHit"] = "CacheHitPct — Aurora's Optimized Read cache, same ratio; null off Aurora, where the ratio reads not-applicable rather than being computed over shared blocks alone (#2625)",
            ["PgStatementRow.SharedBlocksRead"] = "CacheHitPct — the miss side of that ratio",
            ["PgStatementRow.StorageBlocksRead"] = "CacheHitPct — Aurora's storage-layer miss, same ratio; null off Aurora (#2625)",
            ["PgStatementRow.TempBlocksRead"] = "TempRead — labelled in blocks, not converted to bytes",
            ["PgStatementRow.TempBlocksWritten"] = "TempWritten — labelled in blocks, not converted to bytes",
            ["PgStatementRow.WalBytes"] = "WalWritten — the same number, formatted",
            ["PgStatementRow.MaxPeakMemBytes"] = "PeakMemory — the same number, formatted; null off Aurora, where core PostgreSQL has no per-statement peak-memory figure at all (#2625)",
            ["PgStatementRow.IsServiceStatement"] = "QueryText — a statement the service itself ran reads as a \"[Performance Monitor's own statement] \" prefix on the text, which says it where the operator is looking (#7567)",
            ["PgStatementRow.TotalExecTimeMs"] = "TotalExecTimeMs is shown; AvgExecTimeMs derives from it and Calls",

            ["PgDatabaseRow.BlksHit"] = "CacheHitPct — the hit side of that ratio",
            ["PgDatabaseRow.BlksRead"] = "CacheHitPct — the miss side of that ratio",
            ["PgDatabaseRow.StatsResetCount"] = "Caveats — 'counters reset Nx in window', which is what it qualifies",
            ["PgDatabaseRow.CounterRewindCount"] = "Caveats — the implicit-reset half of the same qualifier",
            ["PgDatabaseRow.FirstSampleAt"] =
                "SampleCount — the window's bounds are the toolbar's own and are shown there, so repeating "
                + "them per row would be the same two timestamps on every line",
            ["PgDatabaseRow.LastSampleAt"] = "SampleCount — the other end of that same window",
        };

    // ── Helpers ──────────────────────────────────────────────────────────────────────────────────

    /// <summary>A four-hour write-stats window as the shared reader returns it, with or without a postmaster
    /// restart inside it: across one, the reader has nulled the checkpoint figures the shutdown checkpoint lands in.</summary>
    private static DarlingPgWriteStatsReader.PgWriteStatsRow WriteStats(bool restarted) => new(
        WindowStartUtc: new DateTime(2026, 9, 22, 16, 0, 0, DateTimeKind.Utc),
        WindowEndUtc: new DateTime(2026, 9, 22, 20, 0, 0, DateTimeKind.Utc),
        CheckpointsTimed: 48,
        CheckpointsRequested: restarted ? null : 1,
        CheckpointsDone: 48,
        RestartpointsTimed: 0,
        RestartpointsRequested: 0,
        RestartpointsDone: 0,
        CheckpointWriteTimeMs: restarted ? null : 2_400.0,
        CheckpointSyncTimeMs: restarted ? null : 1_200.0,
        BuffersWrittenCheckpoint: restarted ? null : 24_000,
        SlruWritten: restarted ? null : 12,
        BuffersClean: 0,
        MaxwrittenClean: 0,
        BuffersAlloc: 0,
        BuffersBackend: null,
        BuffersBackendFsync: null,
        WalRecords: 30_720,
        WalFpi: 0,
        WalBytes: 251_658_240m,
        WalBuffersFull: 0,
        WalWrite: null,
        WalSync: null,
        WalWriteTimeMs: null,
        WalSyncTimeMs: null,
        ResetDuringWindow: false,
        PostmasterRestartedDuringWindow: restarted,
        PostmasterStartTimeUtc: new DateTime(2026, 9, 22, 18, 0, 0, DateTimeKind.Utc));

    private static DarlingServer Server(string? engineKind) =>
        new(1, "alpha-pg-01", "alpha", isEnabled: true, sqlMajorVersion: null, monthlyCostUsd: 0m,
            engineKind: engineKind, engineEdition: CollectorEngineCapability.UnknownEngineEdition);

    private static string Unescape(string xmlAttributeValue) =>
        xmlAttributeValue.Replace("&amp;", "&", StringComparison.Ordinal);

    private static string ViewerFile(string fileName, [CallerFilePath] string thisFile = "")
    {
        var path = Path.Combine(ViewerDir(thisFile), fileName);
        Assert.True(File.Exists(path), $"Expected the viewer source {fileName} at {path}.");
        return File.ReadAllText(path);
    }

    private static IEnumerable<string> ViewerFiles(string filePrefix, [CallerFilePath] string thisFile = "") =>
        Directory
            .EnumerateFiles(ViewerDir(thisFile), "*.cs", SearchOption.TopDirectoryOnly)
            .Where(f => Path.GetFileName(f).StartsWith(filePrefix, StringComparison.OrdinalIgnoreCase));

    private static string ViewerDir(string thisFile) =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, "..", "PerformanceMonitor.Darling.Viewer"));

    /// <summary>
    /// #6836: a statement whose target never reported WAL shows the not-applicable text in the WAL column and sorts as
    /// empty. "0 B" would say the statement wrote no WAL, which a target without WAL counters cannot know.
    /// </summary>
    [Fact]
    public void StatementRow_ShowsNotApplicableForUnreportedWal_AndBytesForReportedWal()
    {
        static DarlingPgStatementReader.PgStatementRow Row(long? wal) => new(
            QueryId: 1, DatabaseId: 2, Calls: 3, TotalExecTimeMs: 4, RowsReturned: 5, MaxExecTimeMs: 6.0,
            SharedBlocksHit: 7, SharedBlocksRead: 8, StorageBlocksRead: null, OrcacheBlocksHit: null,
            TempBlocksRead: 0, TempBlocksWritten: 0, WalBytes: wal, MaxPeakMemBytes: null);

        var unreported = PgDisplay.Statement(Row(null));
        Assert.Equal(PgDisplay.NotApplicableText, unreported.WalWritten);
        Assert.Null(unreported.WalWrittenSort);

        var reported = PgDisplay.Statement(Row(2_048));
        Assert.Equal(PgDisplay.Bytes(2_048), reported.WalWritten);
        Assert.NotEqual(PgDisplay.NotApplicableText, reported.WalWritten);
        Assert.Equal(2_048L, reported.WalWrittenSort);
    }

    /// <summary>
    /// #6836: the WAL column sorts by <c>WalWrittenSort</c>, which is null for a statement whose target never reported WAL.
    /// The grid's own sort (a ListCollectionView, which the DataGrid uses) must take those nulls in either direction
    /// without throwing, with the unreported rows at the low end and the reported ones in order.
    /// </summary>
    [Theory]
    [InlineData(System.ComponentModel.ListSortDirection.Ascending)]
    [InlineData(System.ComponentModel.ListSortDirection.Descending)]
    public void StatementGrid_SortsNullWalWithoutError(System.ComponentModel.ListSortDirection direction)
    {
        static PgDisplay.StatementRow Row(long id, long? wal) => PgDisplay.Statement(new DarlingPgStatementReader.PgStatementRow(
            QueryId: id, DatabaseId: 2, Calls: 3, TotalExecTimeMs: 4, RowsReturned: 5, MaxExecTimeMs: 6.0,
            SharedBlocksHit: 7, SharedBlocksRead: 8, StorageBlocksRead: null, OrcacheBlocksHit: null,
            TempBlocksRead: 0, TempBlocksWritten: 0, WalBytes: wal, MaxPeakMemBytes: null));

        var rows = new List<PgDisplay.StatementRow> { Row(1, 4_096), Row(2, null), Row(3, 0), Row(4, null), Row(5, 2_048) };
        var view = new System.Windows.Data.ListCollectionView(rows);
        view.SortDescriptions.Add(new System.ComponentModel.SortDescription(nameof(PgDisplay.StatementRow.WalWrittenSort), direction));

        var sorted = view.Cast<PgDisplay.StatementRow>().Select(r => r.WalWrittenSort).ToList();

        Assert.Equal(5, sorted.Count);
        var reported = sorted.Where(w => w is not null).ToList();
        Assert.Equal(direction == System.ComponentModel.ListSortDirection.Ascending ? new long?[] { 0, 2_048, 4_096 } : new long?[] { 4_096, 2_048, 0 }, reported);
        /* The unreported rows are together at one end, not mixed in with the measured ones. */
        var firstNull = sorted.IndexOf(null);
        Assert.Contains(firstNull, new[] { 0, 3 });
    }

    /// <summary>
    /// #6836: a sampled wait whose target does not report a query id carries null to the grid, which the Query ID column
    /// shows as a dash. It must stay null, not become the 0 that means the wait belongs to no statement.
    /// </summary>
    [Fact]
    public void WaitSamplingRow_KeepsAnUnreportedQueryIdNull_AndAZeroZero()
    {
        static DarlingPgWaitSamplingReader.PgWaitSamplingRow Wait(long? queryId) => new(
            EventType: "IO", Event: "DataFileRead", QueryId: queryId, SampleCount: 3, EstimatedWaitMs: 30,
            BackendCount: 1, CounterReset: false, CaptureTime: new DateTime(2026, 10, 27, 0, 0, 0, DateTimeKind.Utc));

        Assert.Null(PgDisplay.WaitSampling(Wait(null)).QueryId);
        Assert.Equal(0L, PgDisplay.WaitSampling(Wait(0)).QueryId);
    }
}
