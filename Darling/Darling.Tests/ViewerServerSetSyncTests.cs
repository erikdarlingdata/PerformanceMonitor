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
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The viewer's server list follows servers added or removed OUTSIDE this window — another viewer, the web
/// viewer, the MCP add and remove tools — on the fleet refresh tick, instead of only at the next start.
///
/// <para><b>What was wrong.</b> The sidebar, the status bar's "Servers: N", the Overview's total and the
/// server list Settings hands the database state editor all read the one fleet that
/// <c>LoadServersAsync</c> fills, and nothing filled it again after start except an add, edit or remove made
/// in this window. A server added elsewhere showed in the FinOps picker (which re-reads the registry when its
/// tab opens) and nowhere else until a restart.</para>
///
/// <para><b>Two halves.</b> The source pins hold the wiring in the shell: the tick fires the sync above its
/// tab early-return, the sync compares the config list and never the observed fallback, and every surface
/// that lists servers reads the fleet the reload rebuilds. The behavior tests drive the comparer
/// that decides whether to reload at all, against a real <c>FleetView</c>, and count the reloads.</para>
///
/// <para><b>The pickers keep their servers.</b> The reload also rebuilds the Recommendations and FinOps tabs'
/// own server pickers, and the favorites re-sort rebuilds the sidebar. Neither is the user choosing a server,
/// so each picker keeps its server while that server exists. Only a picker whose server is gone falls back
/// to the sidebar's server, as on a fresh load. Every reload runs this path: a local add, edit or remove, and
/// the sync above, all through <c>LoadServersAsync(preserveSelection: true)</c>.</para>
/// </summary>
[Trait("Stage", "Guard")] // #5798: walks the repo tree, so the guard stage runs it
public sealed class ViewerServerSetSyncTests
{
    // ── Source pins: the wiring in the viewer shell ──────────────────────────────────────────────

    [Fact]
    public void RefreshTick_FiresTheServerSetSync_AboveTheTabEarlyReturn_AndOnlyOnThatTimer()
    {
        var tick = MethodBody("MainWindow.xaml.cs", "OnRefreshTimerTick");
        var sync = Regex.Match(tick, @"\b_\s*=\s*SyncServerSetAsync\s*\(");

        Assert.True(
            sync.Success,
            "OnRefreshTimerTick does not fire SyncServerSetAsync, so a server added or removed outside this " +
            "window never reaches the sidebar, the status bar or the Overview until the viewer restarts");

        /* Below the tab early-return the sync would stop whenever the Overview or a server tab is up, which
           is most of the time: the Overview is the tab that ships selected. */
        var tabReturn = tick.IndexOf("ReferenceEquals(MainTabs.SelectedItem", StringComparison.Ordinal);

        Assert.True(tabReturn > 0, "the tab early-return this pin measures against is gone from OnRefreshTimerTick");
        Assert.True(
            sync.Index < tabReturn,
            $"SyncServerSetAsync is fired at {sync.Index}, below the tab early-return at {tabReturn}");

        /* One timer, not two: the Overview timer firing it as well would read the registry twice a cycle. */
        Assert.DoesNotMatch(@"\bSyncServerSetAsync\b", MethodBody("MainWindow.xaml.cs", "OnOverviewTimerTick"));
    }

    [Fact]
    public void ServerSetSync_ActsOnlyOnTheConfigList_NeverOnTheObservedFallback()
    {
        var sync = MethodBody("MainWindow.ServerManagement.cs", "SyncServerSetAsync");

        /* GetManagedServersAsync answers from the OBSERVED list whenever the seeded check returns false, and
           that check returns false on any error. After a store restart the check can fail on a dead pooled
           connection while the next read succeeds, and the observed list lacks every configured server that
           has never collected: compared as the registry, each one would read as removed and lose its pin. So
           the sync reads the config list or nothing, and hands the comparer what it got. */
        Assert.Matches(@"\bregistered\s*=\s*await\s+_dataService\s*\.\s*GetConfigManagedServersAsync\s*\(", sync);
        Assert.DoesNotMatch(@"\bGetManagedServersAsync\b|\bGetServersAsync\b", sync);
        Assert.Matches(@"\bViewerServerSetSync\s*\.\s*ApplyAsync\s*\(\s*_fleet\s*\.\s*All\s*,\s*registered\s*,", sync);

        /* The config read has nothing (null) unless the seeded check said yes; the load keeps its fallback. */
        var configRead = MethodBody("ViewerDataService.MonitoredServers.cs", "GetConfigManagedServersAsync");
        var nothing = Regex.Match(
            configRead,
            @"if\s*\(\s*!\s*await\s+IsConfigSeededAsync\s*\([^)]*\)\s*\)\s*\{\s*return\s+null\s*;\s*\}");

        Assert.True(nothing.Success, "GetConfigManagedServersAsync no longer returns null when the seeded check says no");
        Assert.True(
            nothing.Index < configRead.IndexOf("ManagedServersSql", StringComparison.Ordinal),
            "GetConfigManagedServersAsync reads the list before it checks the store is seeded");
        Assert.Matches(
            @"await\s+GetConfigManagedServersAsync\s*\([^)]*\)\s*\?\?\s*await\s+GetServersAsync\s*\(",
            MethodBody("ViewerDataService.MonitoredServers.cs", "GetManagedServersAsync"));
    }

    [Fact]
    public void EverySurfaceThatListsServers_ReadsTheFleetTheReloadRebuilds()
    {
        var load = MethodBody("MainWindow.xaml.cs", "LoadServersAsync");

        /* The sidebar and the status bar's "Servers: N". */
        Assert.Matches(@"_fleet\s*\.\s*SetAll\s*\(", load);
        /* The rebind goes through ServerListKeyboard.Rebind (it keeps the keyboard on the list, #5763); what it binds
           is still the fleet's Visible rows. A Rebind that reads anything else does not match. */
        Assert.Matches(@"ServerListKeyboard\s*\.\s*Rebind\s*\(\s*ServerList\s*,\s*_fleet\s*\.\s*Visible\s*\)", load);
        Assert.DoesNotMatch(@"ServerList\s*\.\s*ItemsSource\s*=", load);

        /* Every other path that rebinds the sidebar (add, remove, tags, the search box) reads the same fleet. */
        var viewer = Path.GetDirectoryName(ViewerPath("MainWindow.xaml.cs"))!;
        foreach (var file in Directory.EnumerateFiles(viewer, "MainWindow*.cs"))
        {
            var code = Stripped(Path.GetFileName(file));

            Assert.Equal(
                Regex.Matches(code, @"ServerListKeyboard\s*\.\s*Rebind\s*\(").Count,
                Regex.Matches(code, @"ServerListKeyboard\s*\.\s*Rebind\s*\(\s*ServerList\s*,\s*_fleet\s*\.\s*Visible\s*\)").Count);
        }
        Assert.Matches(@"\bUpdateServerCountText\s*\(\s*\)", load);
        Assert.Matches(
            new Regex(@"\bUpdateServerCountText\s*\(\s*\)\s*=>[^;]*_fleet\s*\.\s*TotalCount\b", RegexOptions.Singleline),
            Stripped("MainWindow.xaml.cs"));

        /* The Overview's total: the fleet's own count, not the cards that happened to load. The Overview takes the
           fleet through OverviewServers, which keeps the enabled servers (#7773: a disabled one gets no card), so the
           total counts the enabled fleet the reload rebuilds; a pass over anything but _fleet.All does not match. */
        var overview = MethodBody("MainWindow.xaml.cs", "LoadOverviewAsync");

        Assert.Matches(@"\bservers\s*=\s*OverviewServers\s*\(\s*_fleet\s*\.\s*All\s*\)", overview);
        Assert.Matches(@"\blist\s*=\s*servers\s*\.\s*ToList\s*\(", overview);
        /* The roll-up goes through OverviewCardView.BuildRollup (the Overview search narrows it, D9): its registered
           count is still list.Count, and the count a search-box change rebuilds the roll-up with (the
           _overviewRegisteredCount field) is stored from that same list.Count. */
        Assert.Matches(new Regex(@"\bBuildRollup\s*\([^;]*,\s*list\s*\.\s*Count\s*,", RegexOptions.Singleline), overview);
        Assert.Matches(@"\b_overviewRegisteredCount\s*=\s*list\s*\.\s*Count\b", overview);

        /* The database state editor lists the servers Settings was handed, and Settings is handed the fleet
           when it opens, so an editor opened after the reload lists the reloaded set. */
        Assert.Matches(
            new Regex(@"new\s+SettingsWindow\s*\([^;]*_fleet\s*\.\s*All\b", RegexOptions.Singleline),
            Stripped("MainWindow.xaml.cs"));

        var settings = Stripped("SettingsWindow.xaml.cs");

        Assert.Matches(@"_servers\s*=\s*servers\b", settings);
        Assert.Matches(@"new\s+DatabaseStateOverridesWindow\s*\(\s*_dataService\s*,\s*_servers\s*\)", settings);
    }

    // ── Behavior: the comparer against a real FleetView, counting the reloads ──────────────────────

    [Fact]
    public async Task UnchangedIdSet_DoesNotReload_InAnyOrder()
    {
        var fleet = FleetOf(Server(1, "SQL01"), Server(2, "SQL02"));
        var tick = new TickRecorder(fleet, selectedId: 2);

        Assert.False(await tick.RunAsync(Server(2, "SQL02"), Server(1, "SQL01")));
        Assert.False(await tick.RunAsync(Server(1, "SQL01"), Server(2, "SQL02")));

        Assert.Equal(0, tick.Reloads);
        Assert.Empty(tick.Forgotten);
        Assert.Equal(2, tick.SelectedId);

        /* An empty fleet against an empty registry is unchanged too, not a reload on every tick. */
        var empty = new TickRecorder(FleetOf(), selectedId: null);

        Assert.False(await empty.RunAsync());
        Assert.Equal(0, empty.Reloads);
    }

    [Fact]
    public async Task ServerAddedElsewhere_ReloadsOnce_AndShowsInTheSidebarTheStatusBarAndTheOverview_KeepingTheSelection()
    {
        var fleet = FleetOf(Server(1, "SQL01"), Server(2, "SQL02"));
        var tick = new TickRecorder(fleet, selectedId: 2);
        var registered = new[] { Server(1, "SQL01"), Server(2, "SQL02"), Server(3, "SQL03") };

        Assert.True(await tick.RunAsync(registered));
        Assert.Equal(1, tick.Reloads);
        Assert.Empty(tick.Forgotten);

        /* The sidebar binds Visible; the status bar's "Servers: N" reads TotalCount; the Overview's total and
           the list Settings hands the database state editor read All. */
        Assert.Contains(fleet.Visible.OfType<FleetServerRow>(), row => row.Server.ServerId == 3);
        Assert.Equal(3, fleet.TotalCount);
        Assert.Equal(new[] { 1, 2, 3 }, fleet.All.Select(server => server.ServerId).OrderBy(id => id));

        /* The selection stays on the server it was on, not the first row. */
        Assert.Equal(2, tick.SelectedId);

        /* The next tick sees the set it just loaded and does not reload again. */
        Assert.False(await tick.RunAsync(registered));
        Assert.Equal(1, tick.Reloads);
    }

    [Fact]
    public async Task ServerRemovedElsewhere_IsForgottenLikeALocalRemove_BeforeTheOneReload()
    {
        var fleet = FleetOf(Server(1, "SQL01"), Server(2, "SQL02"), Server(3, "SQL03"));
        var tick = new TickRecorder(fleet, selectedId: 1);

        Assert.True(await tick.RunAsync(Server(1, "SQL01"), Server(2, "SQL02")));

        /* The local remove's cleanup runs for the removed server only, and before the reload, as it does in
           the context-menu remove. */
        Assert.Equal(new[] { "forget 3", "reload" }, tick.Steps);
        Assert.Equal(new[] { 3 }, tick.Forgotten);

        Assert.Equal(2, fleet.TotalCount);
        Assert.DoesNotContain(fleet.Visible.OfType<FleetServerRow>(), row => row.Server.ServerId == 3);
        Assert.Equal(1, tick.SelectedId);
    }

    [Fact]
    public async Task NoConfigRead_NoForgetAndNoReload_EvenWhenTheObservedListLacksAConfiguredServer()
    {
        /* Server 3 is configured but has never collected, so the observed list is 1 and 2 only. When the
           seeded check fails (a dead pooled connection after a store restart) the config read reports that
           it has nothing, and the pass does nothing: 3 keeps its pin, its alert state, its sidebar row and
           the selection. The next tick with a working check compares again. */
        var fleet = FleetOf(Server(1, "SQL01"), Server(2, "SQL02"), Server(3, "SQL03"));
        var tick = new TickRecorder(fleet, selectedId: 3);

        Assert.False(await tick.RunReadAsync(null));

        Assert.Equal(0, tick.Reloads);
        Assert.Empty(tick.Forgotten);
        Assert.Equal(3, fleet.TotalCount);
        Assert.Equal(3, tick.SelectedId);
    }

    [Fact]
    public async Task OneServerSwappedForAnother_SameCount_StillReloads()
    {
        var fleet = FleetOf(Server(1, "SQL01"), Server(2, "SQL02"));
        var tick = new TickRecorder(fleet, selectedId: 1);

        Assert.True(await tick.RunAsync(Server(1, "SQL01"), Server(3, "SQL03")));

        Assert.Equal(1, tick.Reloads);
        Assert.Equal(new[] { 2 }, tick.Forgotten);
        Assert.Equal(new[] { 1, 3 }, fleet.All.Select(server => server.ServerId).OrderBy(id => id));
        Assert.Equal(1, tick.SelectedId);
    }

    // ── Behavior: the server each picker shows after a rebuild ──────────────────────────────────────

    [Fact]
    public void Picker_KeepsItsServer_WhileItExists_WhereverTheSidebarIs()
    {
        var servers = new[] { Server(1, "SQL01"), Server(2, "SQL02"), Server(3, "SQL03") };

        var picked = ViewerServerSetSync.PickerSelectionAfterReload(servers, previousServerId: 2, sidebarServerId: 1);

        Assert.Equal(2, picked?.ServerId);
    }

    [Fact]
    public void Picker_WhoseServerWasRemoved_FollowsTheSidebar_AsOnAFreshLoad()
    {
        var servers = new[] { Server(1, "SQL01"), Server(3, "SQL03") };

        var picked = ViewerServerSetSync.PickerSelectionAfterReload(servers, previousServerId: 2, sidebarServerId: 3);

        Assert.Equal(3, picked?.ServerId);
    }

    [Fact]
    public void ChangedForOpenTabs_ReturnsTheReloadedServer_ForATabShowingTheOldName()
    {
        var open = new[] { new DarlingServer(1, "SQL01", "Old name", true, 16), new DarlingServer(2, "SQL02", "SQL02", true, 16) };
        var loaded = new[] { new DarlingServer(1, "SQL01", "New name", true, 16), new DarlingServer(2, "SQL02", "SQL02", true, 16) };

        var renamed = ViewerServerSetSync.ChangedForOpenTabs(open, loaded);

        var only = Assert.Single(renamed);
        Assert.Equal(1, only.ServerId);
        Assert.Equal("New name", only.DisplayName);
    }

    [Fact]
    public void ChangedForOpenTabs_LeavesARemovedServersTabAlone_AndIgnoresServersWithNoOpenTab()
    {
        var open = new[] { new DarlingServer(1, "SQL01", "Old name", true, 16) };
        var loaded = new[] { new DarlingServer(2, "SQL02", "Other", true, 16) };

        Assert.Empty(ViewerServerSetSync.ChangedForOpenTabs(open, loaded));
    }

    /// <summary>#13530: a server opened before the service reached it gets its engine later, under the same id.</summary>
    [Fact]
    public async Task AnEngineThatBecomesKnown_ReloadsOnce_AndIsHandedToTheOpenTab()
    {
        var known = new DarlingServer(1, "PG01", "PG01", true, null, engineKind: PerformanceMonitor.Collectors.MonitoredEngineKind.Postgres);
        var tick = new TickRecorder(FleetOf(Server(1, "PG01")), selectedId: 1);

        Assert.True(await tick.RunAsync(known));
        Assert.False(await tick.RunAsync(known));
        Assert.False(await tick.RunAsync(Server(1, "PG01")));

        Assert.Equal(1, tick.Reloads);
        Assert.Same(known, Assert.Single(ViewerServerSetSync.ChangedForOpenTabs([Server(1, "PG01")], [known])));
        Assert.Empty(ViewerServerSetSync.ChangedForOpenTabs([known], [known]));
    }

    [Fact]
    public void FreshLoad_StartsThePicker_OnTheSidebarsServer()
    {
        var servers = new[] { Server(1, "SQL01"), Server(2, "SQL02") };

        var picked = ViewerServerSetSync.PickerSelectionAfterReload(servers, previousServerId: null, sidebarServerId: 2);

        Assert.Equal(2, picked?.ServerId);
    }

    [Fact]
    public void NothingToKeepOrFollow_TakesTheFirstServer_AndAnEmptyListSelectsNothing()
    {
        var servers = new[] { Server(1, "SQL01"), Server(3, "SQL03") };

        Assert.Equal(1, ViewerServerSetSync.PickerSelectionAfterReload(servers, previousServerId: 2, sidebarServerId: null)?.ServerId);
        Assert.Equal(1, ViewerServerSetSync.PickerSelectionAfterReload(servers, previousServerId: 2, sidebarServerId: 9)?.ServerId);
        Assert.Null(ViewerServerSetSync.PickerSelectionAfterReload(Array.Empty<DarlingServer>(), previousServerId: 2, sidebarServerId: 1));
    }

    private static DarlingServer Server(int id, string name) =>
        new(id, name, name, isEnabled: true, sqlMajorVersion: 16);

    private static FleetView FleetOf(params DarlingServer[] servers)
    {
        var fleet = new FleetView();
        fleet.SetAll(servers);
        return fleet;
    }

    /// <summary>
    /// One <c>SyncServerSetAsync</c> pass without the window: the comparer on the fleet's loaded servers,
    /// with a reload that does what <c>LoadServersAsync(preserveSelection: true)</c> does to the fleet — set
    /// the registry's servers, then restore the selection by server id. Counts every reload and forget.
    /// </summary>
    private sealed class TickRecorder(FleetView fleet, int? selectedId)
    {
        public int? SelectedId { get; private set; } = fleet.ResolveSelection(selectedId)?.Server.ServerId;

        public List<string> Steps { get; } = new();

        public List<int> Forgotten { get; } = new();

        public int Reloads => Steps.Count(step => step == "reload");

        public Task<bool> RunAsync(params DarlingServer[] registered) => RunReadAsync(registered);

        /// <summary>A pass over one config read; null is the read that had nothing to report.</summary>
        public Task<bool> RunReadAsync(IReadOnlyList<DarlingServer>? registered) =>
            ViewerServerSetSync.ApplyAsync(
                fleet.All,
                registered,
                server =>
                {
                    Forgotten.Add(server.ServerId);
                    Steps.Add($"forget {server.ServerId}");
                },
                () =>
                {
                    Steps.Add("reload");
                    fleet.SetAll(registered!);
                    SelectedId = fleet.ResolveSelection(SelectedId)?.Server.ServerId;
                    return Task.CompletedTask;
                });
    }

    // ── Source helpers ────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// One named method's brace-balanced body from a viewer source file, cut AFTER
    /// <see cref="CSharpSourceWalker"/> has blanked comments and literals, so prose can neither unbalance
    /// the cut nor read as a call.
    /// </summary>
    private static string MethodBody(string file, string name)
    {
        var code = Stripped(file);
        var signature = Regex.Match(code, @"\b(?:void|Task(?:<[^;{}()=]*?>)?)\s+" + Regex.Escape(name) + @"\s*\(");

        Assert.True(signature.Success, $"{name} is not declared in {file}");

        /* Past the parameter list before looking for the body brace: a parameter default can carry one. */
        var paramsEnd = ClosingParen(code, signature.Index + signature.Length - 1);
        var open = code.IndexOf('{', paramsEnd);

        Assert.True(open >= 0, $"{name} has no body in {file}");

        return CSharpSourceWalker.BraceBalanced(code, open);
    }

    /// <summary>The index of the parenthesis that closes the one at <paramref name="open"/>.</summary>
    private static int ClosingParen(string code, int open)
    {
        var depth = 0;

        for (var i = open; i < code.Length; i++)
        {
            if (code[i] == '(')
            {
                depth++;
            }
            else if (code[i] == ')' && --depth == 0)
            {
                return i;
            }
        }

        return code.Length;
    }

    private static string Stripped(string file) =>
        CSharpSourceWalker.StripCommentsAndStrings(File.ReadAllText(ViewerPath(file)));

    private static string ViewerPath(string file)
    {
        var path = Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Viewer", file);

        Assert.True(File.Exists(path), $"the viewer source is not where this pin looks: {path}");

        return path;
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;

        while (dir is not null
               && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln"))
               && !Directory.Exists(Path.Combine(dir, ".git")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);

        return dir!;
    }
}
