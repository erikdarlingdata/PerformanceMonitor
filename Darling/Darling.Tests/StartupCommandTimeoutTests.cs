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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Every store command on the once-per-process STARTUP / BOOTSTRAP path must carry an explicit command
/// deadline (#2874) — the managed-Postgres bootstrap and network reconcile, the in-place major-upgrade
/// path, least-privilege role provisioning, the delta-baseline re-seed, and the config store's first-run
/// seed — and so must the commands the collection loop's own SERIAL thread runs ahead of every launch,
/// which share eight of their call sites with that path and cannot share its number.
///
/// <para><b>Three constants, because the failure modes differ rather than the magnitudes.</b>
/// <see cref="ServiceCommandDeadlines.BootstrapSeconds"/> covers the un-retried bootstrap sites
/// (<see cref="ExpectedBootstrapSites"/> of them); <see cref="ServiceCommandDeadlines.BootstrapConnectProbeSeconds"/>
/// the one inside the bootstrap's six-attempt first-connection retry, where the deadline MULTIPLIES; and
/// <see cref="ServiceCommandDeadlines.SerialLoopSeconds"/> the twelve on the collection loop's serial
/// thread, where twelve sequential commands have to fit inside one watchdog window.</para>
///
/// <para><b>This is the regime whose value goes UP, and the pin has to defend that as much as the
/// number.</b> Two of the four failure handlers on this path are <c>LogCritical</c> followed by
/// <c>return</c> — a managed bootstrap throw exits the service, a migrate-path throw ends collection for
/// the life of the process — so a deadline that fires during a slow-but-healthy start converts a
/// recoverable delay into a dead service. Every other regime in this sweep was bounded from above by
/// something scarce it was holding; this one is bounded from above by nothing, and errs long on purpose.
/// The derivation, both bounds and every measurement, is on
/// <see cref="ServiceCommandDeadlines.BootstrapSeconds"/> and
/// <see cref="ServiceCommandDeadlines.BootstrapConnectProbeSeconds"/>.</para>
///
/// <para><b>Scoped by MEMBER, and by member only — no directory glob anywhere in this file.</b>
/// <c>.Service</c> is roughly fifteen budget regimes across five groups, and three of the files below
/// hold sites belonging to other regimes: <c>StoreConfigProvider</c> carries the 15 s reload beacon and
/// <c>LoadViewAsync</c>'s five control-plane reads next to the seven seeding sites here;
/// <c>DarlingManagedPostgres</c> carries the retried connect probe next to the un-retried network
/// reconcile; <c>DarlingManagedRoles</c> carries the reload-path re-assert next to startup provisioning.
/// A directory-scoped guard would either fail on sites this group deliberately left alone or be relaxed
/// until it guarded nothing. The reliable test — and it is the one #2928 arrived at from two directions —
/// is <i>which cancellation token does this call site actually receive, and what re-runs it?</i></para>
///
/// <para><b>Why this pin checks the construction's OWN text rather than a two-statement window.</b> Every
/// landed pin in this sweep asks <c>StatementSpanFrom(..., statements: 2)</c> whether a deadline appears
/// near a construction, because the <c>CreateCommand</c> shape cannot take an object initializer and its
/// deadline is therefore the statement AFTER it. That window can be satisfied by a NEIGHBOUR: when a
/// command is built in a <c>using (...) { ...; }</c> block, the two statements are consumed by the block
/// body plus the statement following the block, so a timed construction there marks an untimed site
/// clean. That was not hypothetical here — it was the exact shape of
/// <c>DarlingStoreUpgrade.BridgeTimescaleAsync</c> until #3908, where the bridge's <c>ALTER EXTENSION UPDATE</c>
/// sat in such a block immediately ahead of the extension-verify read. <see cref="ConstructionSpan"/> instead
/// walks the argument list and its optional trailing object initializer and stops, so what it reads is
/// exactly one command's own deadline and a neighbour cannot be borrowed in either direction. Every one
/// of this group's twenty-eight edits uses the object-initializer form, which is what makes that
/// possible — and it also makes the deadline unrelocatable, closing the count-invariant MOVE that a
/// separate statement would allow.
/// </para>
/// </summary>
public sealed class StartupCommandTimeoutTests
{
    /// <summary>
    /// The bootstrap path's store-touching members, as (file, member) pairs with the exact number of
    /// command sites each holds and which deadline each site is expected to carry.
    ///
    /// <para><c>Other</c> counts sites carrying a deadline this group deliberately did NOT change:
    /// the <c>ALTER EXTENSION UPDATE</c> bounded by <c>DarlingStoreUpgrade.s_bridgeTimeout</c> (1 h), which
    /// is right for a data-rewriting extension update and wrong for the catalog reads beside it. There were
    /// two, in the bridge and after start, until #3908 moved both into
    /// <c>UpdateTimescaleAsFirstStatementAsync</c>. Counting them rather than ignoring them is what
    /// keeps this pin honest about the two files it only partly owns.</para>
    ///
    /// <para><b>What is deliberately absent, and why each is a different budget — the token test, member
    /// by member.</b></para>
    ///
    /// <para><c>StoreConfigProvider.ReadConfigVersionAsync</c> (1 site) and <c>LoadViewAsync</c>'s six
    /// reads (<c>ReadServiceRowAsync</c>, <c>ReadAlertSettingsAsync</c>, <c>ReadNotificationAsync</c>,
    /// <c>ReadNotificationRoutesAsync</c>, <c>ReadMonitoredServersAsync</c>, and
    /// <c>ReadScheduleOverridesAsync</c>, whose two commands are <c>ReadScheduleRowsAsync</c> and
    /// <c>ReadRunTimesAsync</c> — seven commands in all),
    /// <c>DarlingObservability.SyncServerEnabledStatesAsync</c>'s two, and
    /// <c>DarlingManagedRoles.ReassertComposeStatementTimeoutAsync</c>'s one are the CONTROL-PLANE
    /// regime: eleven sites awaited inline on the serial collection-loop thread, ahead of every per-server
    /// launch, on the 15 s <c>s_sweepInterval</c> tick. Their blast radius is the whole fleet while their
    /// floor is a single-row lookup, they fail OPEN (the live config stands), and their ceiling is the
    /// tick — a strictly TIGHTER bound on both sides than this group's. Nine of them also run once on
    /// the bootstrap path, where <c>DarlingWorker</c> awaits them during startup, and that is exactly why they
    /// are excluded rather than claimed: a deadline is a property of the command, so the tighter of a
    /// dual-caller site's two bounds has to win, and it is not this one.</para>
    ///
    /// <para><c>DarlingWorker.ReadStoreSizeBytesAsync</c> runs on the same serial loop thread on the
    /// 5-minute <c>s_diskCheckInterval</c> and fails to null at Debug. Its statement is the newest-row
    /// <c>collect.store_metrics</c> lookup and NOT <c>pg_database_size</c> — asserted by
    /// <see cref="SerialLoopStoreSizeSourceTests"/>, because this census counts deadlines and would pass
    /// unchanged if the statement went back to walking the store (#3199). <c>ReadLatestCpuAsync</c> belongs
    /// to #2882's alert pass (10 s), a site that pin's file-scoped list missed.
    /// <c>DarlingObservability.LogRetentionRunAsync</c> WAS the last unowned site in these two files —
    /// group E's audit listed it as residue — and the token test puts it in the serial-loop regime rather
    /// than leaving it for a sixth group, so it is in the table above rather than here.
    /// <c>RunTestHypotheticalIndexAsync</c> / <c>RunExecuteActualPlanAsync</c> and
    /// <c>DarlingCommandExecutor</c> are the command plane, with a 5-minute claim lease and no
    /// heartbeat.</para>
    /// </summary>
    private static readonly (string File, string Member, int Bootstrap, int ConnectProbe, int SerialLoop, int Other)[] s_startupMembers =
    {
        /* #4352: the probe retries with the connect; CREATE DATABASE runs once, after it, un-retried. */
        ("DarlingManagedPostgres.cs", "OpenProbedMaintenanceConnectionAsync", 0, 1, 0, 0),
        ("DarlingManagedPostgres.cs", "EnsureDatabaseAsync", 1, 0, 0, 0),
        ("DarlingManagedPostgres.cs", "VerifyPgHbaAsync", 3, 0, 0, 0),
        ("DarlingManagedPostgres.cs", "GuardAdoptedListenAsync", 1, 0, 0, 0),
        ("DarlingStoreUpgrade.cs", "ReadClusterIdentityAsync", 1, 0, 0, 0),
        ("DarlingStoreUpgrade.cs", "BridgeTimescaleAsync", 1, 0, 0, 0),
        ("DarlingStoreUpgrade.cs", "CompleteAfterStartAsync", 2, 0, 0, 0),
        /* #3908: the store's TimescaleDB update moved out of the two members above into its own. Its two reads
           take the bootstrap deadline; the ALTER keeps the 1 h bridge bound it always had. */
        ("DarlingStoreUpgrade.cs", "UpdateTimescaleAsFirstStatementAsync", 0, 0, 0, 1),
        ("DarlingStoreUpgrade.cs", "ReadExtversionAsync", 1, 0, 0, 0),
        ("DarlingStoreUpgrade.cs", "ListConnectableDatabasesAsync", 1, 0, 0, 0),
        ("DarlingStoreUpgrade.cs", "VerifySentinelReadAsync", 2, 0, 0, 0),
        /* #3914: the provisioning batch moved out of EnsureProvisionedAsync into the core it now shares with
           the compose store's provisioning; same single command, same deadline. */
        ("DarlingManagedRoles.cs", "ProvisionRolesAsync", 1, 0, 0, 0),
        /* #3914: the compose store's one pre-read (the login's bootstrap-superuser status and the three role
           names' markers), run once at startup before anything is written. */
        ("DarlingManagedRoles.cs", "ReadComposeStoreFactsAsync", 1, 0, 0, 0),
        /* #3910: the stored-verifier read that decides which role passwords are re-asserted. */
        ("DarlingManagedRoles.cs", "ReadStoredRoleSecretsAsync", 1, 0, 0, 0),
        ("DarlingManagedRoles.cs", "ReadComposeStatementTimeoutAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedWaitStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedFileIoStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedPerfmonStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedMemoryGrantStatsAsync", 1, 0, 0, 0),
        /* #3540 A4: the six families the restart seed gained, one bounded read each, same regime — run once,
           awaited, ahead of the collection loop. */
        ("DarlingDeltaCalculator.cs", "SeedLatchStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedSpinlockStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedProcedureStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedQueryStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedPgWaitStatsAsync", 1, 0, 0, 0),
        ("DarlingDeltaCalculator.cs", "SeedPgStatementStatsAsync", 1, 0, 0, 0),
        ("StoreConfigProvider.cs", "WarnAboutFileOnlyServersAsync", 1, 0, 0, 0),
        ("StoreConfigProvider.cs", "ReadRegisteredServersForComparisonAsync", 1, 0, 0, 0),
        ("StoreConfigProvider.cs", "CountAsync", 1, 0, 0, 0),
        ("StoreConfigProvider.cs", "SeedServiceRowAsync", 1, 0, 0, 0),
        ("StoreConfigProvider.cs", "SeedAlertSettingsAsync", 1, 0, 0, 0),
        ("StoreConfigProvider.cs", "SeedNotificationAsync", 1, 0, 0, 0),
        /* #5240: the seed's INSERT loop runs in one transaction behind the identity lock, so the member gained two
           more bootstrap commands: the lock itself and the read of the addresses already held, both un-retried,
           both on this deadline. The INSERT is the third. */
        ("StoreConfigProvider.cs", "SeedMonitoredServersAsync", 3, 0, 0, 0),

        /* The serial collection-loop thread: the control-plane reload body plus the disk-check store-size
           read. Nine of these twelve ALSO run once on the bootstrap path above (LoadViewAsync's seven
           commands and SyncServerEnabledStatesAsync's two), and take this constant rather than
           BootstrapSeconds because a dual-caller site has to take the tighter of its two bounds. */
        ("StoreConfigProvider.cs", "ReadServiceRowAsync", 0, 0, 1, 0),
        ("StoreConfigProvider.cs", "ReadAlertSettingsAsync", 0, 0, 1, 0),
        ("StoreConfigProvider.cs", "ReadNotificationAsync", 0, 0, 1, 0),
        /* The notification routes LoadViewAsync reads between the notification settings and the monitored
           servers: one command on this constant, and it runs once on the bootstrap path too. */
        ("StoreConfigProvider.cs", "ReadNotificationRoutesAsync", 0, 0, 1, 0),
        ("StoreConfigProvider.cs", "ReadMonitoredServersAsync", 0, 0, 1, 0),
        /* #4938: the schedule read is two commands, the sparse schedule rows and the run times from their own table,
           each on this constant. ReadScheduleOverridesAsync only layers one onto the other and builds no command. */
        ("StoreConfigProvider.cs", "ReadScheduleRowsAsync", 0, 0, 1, 0),
        ("StoreConfigProvider.cs", "ReadRunTimesAsync", 0, 0, 1, 0),
        ("DarlingObservability.cs", "SyncServerEnabledStatesAsync", 0, 0, 2, 0),
        ("DarlingManagedRoles.cs", "ReassertComposeStatementTimeoutAsync", 0, 0, 1, 0),
        ("DarlingWorker.cs", "ReadStoreSizeBytesAsync", 0, 0, 1, 0),

        /* The daily retention sweep's own run-record. Same thread, same token, same fail-open posture:
           DarlingRetention.PurgeAsync is AWAITED inline in the collection loop's body on the plain stopping
           token, so the purge holds the serial loop for its whole duration and the audit row rides that
           hold. It is a single-row INSERT into the same collect.collection_log #2928 bounded from the
           sweep body, and it belongs to THIS regime rather than that one because it holds no sweep
           permit — the per-server bodies are already fired-and-tracked by the time the purge runs. What a
           blown deadline costs is one day's audit row, silently (Debug, no-op), retried on the next 24 h
           tick. */
        ("DarlingObservability.cs", "LogRetentionRunAsync", 0, 0, 1, 0),
    };



    internal const int ExpectedSerialLoopSites = 12;

    /// <summary>
    /// The serial-loop regime's members, projected out of the census above so a second pin over the same
    /// population cannot freeze a stale copy of it.
    ///
    /// <para>Read by <see cref="SerialLoopStoreSizeSourceTests"/>, which asserts a property of what these
    /// members RUN rather than of the deadline they set. Exposed as a projection rather than as a second
    /// list because a hand-copied enumeration of eleven members is a counted claim with a numeral welded on:
    /// it would keep passing over nine of them after the tenth moved, and the pin's message would name the
    /// wrong population. The per-member SITE COUNT travels with it for the same reason: eleven members
    /// hold the regime's twelve commands (<c>SyncServerEnabledStatesAsync</c> builds two), so a consumer
    /// counting members would silently disagree with <see cref="ExpectedSerialLoopSites"/> and could
    /// not tell a dropped member from that arithmetic.</para>
    /// </summary>
    internal static IEnumerable<(string File, string Member, int Sites)> SerialLoopMembers =>
        s_startupMembers.Where(m => m.SerialLoop > 0).Select(m => (m.File, m.Member, m.SerialLoop));

    /// <summary>
    /// One serial-loop member's body as written, resolved and brace-matched through the SAME helpers the
    /// census uses — so a sibling pin cannot disagree with this file about where a member begins and ends,
    /// and inherits the loud failure when a member is renamed or overloaded.
    /// </summary>
    internal static string SerialLoopMemberBody(string file, string member)
    {
        var path = SourcePath(file);
        return MemberBody(RepoFile.ReadRepoFile(path), member, path);
    }

    /// <summary>
    /// Members whose command sites must NOT carry either bootstrap deadline — the exclusions above,
    /// asserted rather than merely documented so a later pass cannot sweep them in by adjacency. This is
    /// a NEGATIVE, so <see cref="TheExclusionScan_CanSeeABootstrapStamp"/> positive-controls it through
    /// the identical scan: a negative that passes by matching nothing is not a guard.
    /// </summary>
    private static readonly (string File, string Member)[] s_excludedMembers =
    {
        ("StoreConfigProvider.cs", "ReadConfigVersionAsync"),
        /* #3854 split the latest-CPU read: ReadLatestCpuAsync is now an expression-bodied forwarder over the
           retry seam — which MemberBody deliberately does not read as a declaration, and which creates no
           command anyway — and ReadLatestCpuCoreAsync is the sibling holding the NpgsqlCommand on the
           alert-pass deadline. The guard follows the command. */
        ("DarlingWorker.cs", "ReadLatestCpuCoreAsync"),
        ("DarlingWorker.cs", "RunTestHypotheticalIndexAsync"),
        ("DarlingWorker.cs", "RunExecuteActualPlanAsync"),
    };

    /// <summary>
    /// All FIVE construction shapes this sweep now knows about, including the qualified type name
    /// <c>new Npgsql.NpgsqlCommand(</c> that #2931 found because a red-first variant came back green.
    /// The bare method group is kept even though every census has found zero of it in this project,
    /// because "absent today" is not a guard.
    /// </summary>
    private static readonly Regex s_commandCtor = new(
        @"new\s+(?:Npgsql\.)?NpgsqlCommand\s*\(|\.CreateCommand\s*\(|\.CreateCommand\s*[,);]",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex s_bootstrapDeadline = new(
        @"CommandTimeout\s*=\s*ServiceCommandDeadlines\.BootstrapSeconds\b",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);






    /// <summary>
    /// <see cref="ExcludedMembers_DoNotCarryAStartupDeadline"/> is a negative, so its scan is proven able
    /// to FIRE through the identical code path. <c>DoesNotContain</c>-shaped assertions that can only pass
    /// are the failure mode this control exists for.
    /// </summary>
    [Fact]
    public void TheExclusionScan_CanSeeABootstrapStamp()
    {
        const string Fixture =
            "void M()\n"
            + "{\n"
            + "    using var command = new NpgsqlCommand(Sql, connection) "
            + "{ CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };\n"
            + "}\n";

        var code = CSharpSourceWalker.StripCommentsAndStrings(Fixture);
        var ctor = s_commandCtor.Match(code);
        Assert.True(ctor.Success, "the control fixture did not contain a command construction");

        var span = ConstructionSpan(code, ctor.Index);
        Assert.True(
            s_bootstrapDeadline.IsMatch(span),
            "the exclusion scan cannot see a bootstrap stamp it is supposed to reject, so its negative "
            + "would pass on any input");
    }



    /// <summary>
    /// The retried bound, and the assertion that makes it a bound rather than a preference: whatever it
    /// is, <c>FirstConnectionAttempts</c> multiplies it, and the product plus the retry pauses is the
    /// worst-case startup delay before <c>LogCritical</c>-and-exit. Pinned RELATIONALLY against the retry
    /// policy so raising the attempt count cannot silently push that product past the window an operator
    /// is waiting through.
    /// </summary>
    [Fact]
    public void TheConnectProbeDeadline_SurvivesItsOwnRetryMultiplier()
    {
        var seconds = ServiceCommandDeadlines.BootstrapConnectProbeSeconds;
        var attempts = DarlingManagedPostgres.FirstConnectionAttempts;
        var pauses = (attempts - 1) * DarlingManagedPostgres.s_firstConnectionRetryDelay.TotalSeconds;
        var worstCase = (attempts * seconds) + pauses;

        Assert.True(
            seconds >= 5,
            $"connect-probe deadline {seconds}s leaves too little over the measured worst case — a 12-14 ms "
            + "pg_database probe, on a Windows box whose store is at its least warm just after start");

        Assert.True(
            seconds < ServiceCommandDeadlines.BootstrapSeconds,
            $"connect-probe deadline {seconds}s is not tighter than the un-retried "
            + $"{ServiceCommandDeadlines.BootstrapSeconds}s, but it is the only site set with a retry "
            + "above it, so it is the only one whose deadline multiplies");

        Assert.True(
            worstCase <= 120,
            $"{attempts} attempts at {seconds}s plus {pauses}s of pauses is {worstCase}s of startup delay "
            + "before the bootstrap gives up and exits the service — past the installers' 2-minute "
            + "WaitForStatus('Running'), i.e. past the window an operator is already waiting through");
    }

    /// <summary>
    /// The serial-loop bound — see <see cref="ServiceCommandDeadlines.SerialLoopSeconds"/>. Every
    /// assertion here is PER-COMMAND, because nothing in the service bounds the chain as a whole (#3204).
    ///
    /// <para><b>What replaced the chain assertion, and why it had to go.</b> This test used to enforce
    /// <c>ExpectedSerialLoopSites * N &lt; DarlingWorker.SweepWatchdogSeconds</c> — 10 x 5 s inside 60 s —
    /// and both operands were wrong. <c>SweepWatchdogSeconds</c> is fed
    /// <c>(now - server.SweepStartedUtc)</c> and <c>(now - server.RunStartedTicks)</c>, both stamped when a
    /// per-server body launches, and its verdict selects between <c>LogWarning</c> and
    /// <c>LogInformation</c> — it never observes this loop and it cancels nothing, so there is no 60 s
    /// event to stay inside. Nor could a slow chain "report as a hang": the bodies it delays have not
    /// launched, so they carry no <c>SweepStartedUtc</c> and are never classified. And
    /// <see cref="ExpectedSerialLoopSites"/> is a census of the commands carrying THIS constant, not of the
    /// chain: the same thread awaits <c>ReadCollectorWatermarksAsync</c> under
    /// <see cref="ServiceCommandDeadlines.CollectionSweepSeconds"/> once per server that gains a collector
    /// entry, the mute-rule load and the disk-pressure alert writes under
    /// <c>DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds</c>, the retention deletes under
    /// <c>DarlingRetention</c>'s own 300 s, and the hourly self-metrics sweep under
    /// <c>StoreSelfMetrics.SweepTimeoutSeconds</c>. So the product understated the chain even on the
    /// reading where the watchdog had clocked it.</para>
    ///
    /// <para><b>The tightest relationship that does hold is the tick.</b> The loop body's last statement is
    /// <c>await Task.Delay(s_sweepInterval, ...)</c>, so the period is finish-to-start: every second a
    /// serial command spends is a second the NEXT tick's launches are pushed out, one for one, on a loop
    /// whose delivered cadence already runs behind its schedule at fleet scale. A deadline at or above the
    /// 15 s interval lets one stalled command more than double the delivered period on its own.</para>
    ///
    /// <para><b>What this no longer claims.</b> The old product forbade 6; nothing in the service does.
    /// The answer to "why 5, and what would justify 6" is that 5 is a measured floor with three ceilings
    /// over it — the tick, Npgsql's default, and the bootstrap's number for the eight dual-caller sites —
    /// and 6 clears all three as well. Raising it costs delivered cadence in proportion, which is a trade
    /// to argue rather than an inequality to lose.</para>
    /// </summary>
    [Fact]
    public void TheSerialLoopDeadline_StaysUnderTheTickItDelays()
    {
        var seconds = ServiceCommandDeadlines.SerialLoopSeconds;

        Assert.True(
            seconds >= 2,
            $"serial-loop deadline {seconds}s leaves too little over the measured cold worst case — "
            + "LoadViewAsync's five commands at 16.1 ms together, SyncServerEnabledStatesAsync's two at "
            + "3.8 ms, and the disk check's newest-row store_metrics lookup — on a thread whose reload "
            + "body silently LOSES an "
            + "operator's config change if it fires, because the beacon advances _lastConfigVersion "
            + "before the reload runs");

        Assert.True(
            seconds < 30,
            $"serial-loop deadline {seconds}s is at or above Npgsql's inherited 30s default, so it buys "
            + "nothing on a thread that blocks the whole fleet's cycle while it runs");

        /* The tick, read out of DarlingWorker rather than restated here, because the defect this replaces
           was an inequality against a number that did not measure what its name said. */
        var tick = CommandPlaneCommandTimeoutTests.SecondsOfPrivateTimeSpan("DarlingWorker.cs", "s_sweepInterval");

        Assert.Equal(15, tick);

        Assert.True(
            seconds < tick,
            $"serial-loop deadline {seconds}s is at or above the loop's own {tick}s tick interval. The tick "
            + "delay is the loop body's LAST statement, so the period is finish-to-start and one stalled "
            + "command adds its whole duration to the next tick's launches — at or above the interval, a "
            + "single command more than doubles the delivered cadence");

        /* The census is not the chain, and that is what made the old product wrong rather than merely
           mis-named. Each of these governs a command awaited on this SAME thread and every one is looser
           than this deadline, so ExpectedSerialLoopSites x SerialLoopSeconds is a strict under-estimate of
           the worst tick and cannot be re-derived as its sum. */
        foreach (var (name, value) in new[]
        {
            (nameof(ServiceCommandDeadlines.CollectionSweepSeconds), ServiceCommandDeadlines.CollectionSweepSeconds),
            ("DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds", DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
            ("StoreSelfMetrics.SweepTimeoutSeconds", StoreSelfMetrics.SweepTimeoutSeconds),
            ("DarlingAnalysisService.AnalysisCommandTimeoutSeconds", DarlingAnalysisService.AnalysisCommandTimeoutSeconds),
        })
        {
            Assert.True(
                value > seconds,
                $"{name} is {value}s, no longer looser than this regime's {seconds}s. It governs a command "
                + "awaited on the same serial thread, and the point of naming it here is that this regime's "
                + "site count is not a census of the chain — if the chain's deadlines have converged, a "
                + "chain bound may now be derivable and this test should say so");
        }

        Assert.True(
            seconds < ServiceCommandDeadlines.BootstrapSeconds,
            $"serial-loop deadline {seconds}s is not tighter than the bootstrap's "
            + $"{ServiceCommandDeadlines.BootstrapSeconds}s. Nine of these twelve sites ALSO run once on "
            + "the bootstrap path, and a dual-caller site must take the tighter of its two bounds — if "
            + "this is not the tighter one, those nine are on the wrong constant");
    }

    /// <summary>
    /// <see cref="ConstructionSpan"/> is what forty-eight sites' correctness is asserted through, so its
    /// own edges are pinned. The fixtures are shapes that OCCUR in the members above, and the fourth is
    /// the one that matters: the <c>using (...) { ...; }</c> block whose neighbour a two-statement window
    /// would borrow, which is the real shape of <c>BridgeTimescaleAsync</c>. The last fixture covers the
    /// other direction — a deadline written in a COMMENT inside the initializer, which every landed pin
    /// in this sweep counts as set because it matches its value pattern over raw source (#2940).
    /// </summary>
    [Theory]
    [InlineData(
        "using var command = new NpgsqlCommand(Sql, connection) { CommandTimeout = D.BootstrapSeconds };\n",
        true)]
    [InlineData(
        "using (var exists = new NpgsqlCommand(Sql, connection) { CommandTimeout = D.BootstrapSeconds })\n"
        + "{\n"
        + "    await exists.ExecuteScalarAsync(ct);\n"
        + "}\n",
        true)]
    [InlineData(
        "using var command = new NpgsqlCommand(Sql, connection);\n"
        + "command.Parameters.AddWithValue(x);\n",
        false)]
    [InlineData(
        "using (var update = new NpgsqlCommand(Sql, connection)\n"
        + "{\n"
        + "    CommandTimeout = 3600,\n"
        + "})\n"
        + "{\n"
        + "    await update.ExecuteNonQueryAsync(ct);\n"
        + "}\n"
        + "using var verify = new NpgsqlCommand(Other, connection) { CommandTimeout = D.BootstrapSeconds };\n",
        false)]
    [InlineData(
        "/* CommandTimeout = D.BootstrapSeconds is what this one is MISSING. */\n"
        + "using var command = new NpgsqlCommand(Sql, connection);\n",
        false)]
    [InlineData(
        "using var command = new NpgsqlCommand(Sql, connection)\n"
        + "{\n"
        + "    /* CommandTimeout = D.BootstrapSeconds -- a deadline described, not set. */\n"
        + "    Parameters = { p },\n"
        + "};\n",
        false)]
    public void TheConstructionScanner_ReadsOnlyItsOwnCommandsDeadline(string source, bool expectedStamped)
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(source);
        var ctor = s_commandCtor.Match(code);
        Assert.True(ctor.Success, "the fixture did not contain a command construction");

        var span = ConstructionSpan(code, ctor.Index);
        var stamped = new Regex(@"CommandTimeout\s*=\s*D\.BootstrapSeconds\b").IsMatch(span);

        Assert.Equal(expectedStamped, stamped);
    }

    /// <summary>
    /// The member extractor, pinned separately for the reason #2928 records: a body that resolves to the
    /// WRONG span, or to an empty one, would report clean on whatever it failed to read.
    /// </summary>
    [Fact]
    public void TheMemberExtractor_ReturnsOnlyTheNamedMembersBody()
    {
        const string Source =
            "class C\n"
            + "{\n"
            + "    void Before() { var a = new NpgsqlCommand(X); }\n"
            + "    async Task TargetAsync(int id)\n"
            + "    {\n"
            + "        var command = new NpgsqlCommand(Y);\n"
            + "    }\n"
            + "    void After() { var b = new NpgsqlCommand(Z); }\n"
            + "}\n";

        var body = MemberBody(Source, "TargetAsync", "fixture");

        Assert.Contains("new NpgsqlCommand(Y)", body);
        Assert.DoesNotContain("new NpgsqlCommand(X)", body);
        Assert.DoesNotContain("new NpgsqlCommand(Z)", body);
        Assert.Single(s_commandCtor.Matches(body));
    }


    /// <summary>
    /// From a construction's match index through the end of its argument list AND its optional trailing
    /// object initializer — this command's OWN text and nothing after it.
    ///
    /// <para>Both walked over and RETURNED FROM <see cref="CSharpSourceWalker.StripCommentsAndStrings"/>'s
    /// output, which is the third of this sweep's pin defects and the reason the value regexes below cannot
    /// be fooled: every landed pin matches its value pattern over the RAW span, so a <c>CommandTimeout</c>
    /// written in a comment inside the construction makes an untimed site read clean (#2940 measured that
    /// gap and it survives #2938's span fix). Returning the stripped slice closes it, and it is safe
    /// because the stripper is character-ALIGNED with its input — newlines and offsets survive, so the
    /// offender line numbers computed against the raw body still match.</para>
    ///
    /// <para>Walking the stripped text is separately load-bearing rather than defensive: these members
    /// embed verbatim and raw-string SQL carrying braces, parentheses and quote characters, so a brace in
    /// a literal is exactly what would unbalance the walk. The pin strips before EVERY scan in this file,
    /// including the construction scan, which the landed pins do not: a <c>.CreateCommand(</c> in running
    /// prose would otherwise be reported as an offender at a line no edit could fix.</para>
    /// </summary>
    private static string ConstructionSpan(string code, int start)
    {
        var open = code.IndexOf('(', start);

        if (open < 0)
        {
            return code[start..];
        }

        var depth = 0;
        var close = open;

        for (; close < code.Length; close++)
        {
            if (code[close] == '(')
            {
                depth++;
            }
            else if (code[close] == ')' && --depth == 0)
            {
                break;
            }
        }

        var next = close + 1;

        while (next < code.Length && char.IsWhiteSpace(code[next]))
        {
            next++;
        }

        /* No object initializer: the span is the construction expression alone. A deadline set as a
           SEPARATE statement afterwards is therefore not accepted by this pin, deliberately — every one
           of this group's sites uses the initializer form, which is what makes the deadline
           unrelocatable and the span unborrowable. */
        if (next >= code.Length || code[next] != '{')
        {
            return code[start..Math.Min(close + 1, code.Length)];
        }

        depth = 0;

        for (var i = next; i < code.Length; i++)
        {
            if (code[i] == '{')
            {
                depth++;
            }
            else if (code[i] == '}' && --depth == 0)
            {
                return code[start..(i + 1)];
            }
        }

        return code[start..];
    }


    /// <summary>
    /// The text of one member's body, from its signature to the matching close brace — brace-matched over
    /// the stripped text with the offsets applied to the original, for the reason in
    /// <see cref="ConstructionSpan"/>.
    /// </summary>
    private static string MemberBody(string text, string member, string path)
    {
        var code = CSharpSourceWalker.StripCommentsAndStrings(text);

        var signature = new Regex(
            @"\b" + Regex.Escape(member) + @"\s*(?:<[^<>()]*>)?\s*\(",
            RegexOptions.CultureInvariant);

        var declarations = signature.Matches(code)
            .Where(m => BodyStart(code, m.Index) >= 0)
            .ToArray();

        Assert.True(
            declarations.Length == 1,
            $"expected exactly one declaration of {member} in {path}, found {declarations.Length} — "
            + "an overload or a rename has moved this member out from under the guard");

        var open = BodyStart(code, declarations[0].Index);
        var body = CSharpSourceWalker.BraceBalanced(code, open);

        Assert.EndsWith("}", body);

        return text[declarations[0].Index..(open + body.Length)];
    }

    /// <summary>
    /// Index of the <c>{</c> opening the body of the declaration at <paramref name="at"/>, or -1 when
    /// what follows the parameter list is not a block — which is how a CALL to the member, or an
    /// expression-bodied delegation, is told apart from its declaration.
    /// </summary>
    private static int BodyStart(string code, int at)
    {
        var depth = 0;

        for (var i = code.IndexOf('(', at); i >= 0 && i < code.Length; i++)
        {
            if (code[i] == '(')
            {
                depth++;
            }
            else if (code[i] == ')' && --depth == 0)
            {
                for (var j = i + 1; j < code.Length; j++)
                {
                    if (char.IsWhiteSpace(code[j]))
                    {
                        continue;
                    }

                    return code[j] == '{' ? j : -1;
                }

                return -1;
            }
        }

        return -1;
    }


    private static string SourcePath(string relative)
    {
        var path = Path.Combine(
            RepoRoot(),
            "Darling",
            "PerformanceMonitor.Darling.Service",
            relative.Replace('/', Path.DirectorySeparatorChar));

        /* A moved or renamed startup source must fail loudly rather than silently shrinking the scan to
           the files that still resolve — an empty sweep is how a guard starts reporting clean. */
        Assert.True(File.Exists(path), $"startup source not found: {path}");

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
