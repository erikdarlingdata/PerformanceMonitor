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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /// <summary>
    /// The derived managed-mode connection string: <c>127.0.0.1</c> + port + darling/darling + the generated password, carrying the
    /// <see cref="SearchPath"/>. It uses the IPv4 loopback rather than "localhost" (darling-network-endpoints): listen_addresses binds IPv4
    /// only, so a host that resolves "localhost" to IPv6 first could miss the listener.
    /// </summary>
    public static string BuildConnectionString(int port, string password)
        => BuildRoleConnectionString(port, UserName, password);

    /// <summary>
    /// Builds a non-pooled connection string for the #4215 migration's <c>pg_file_settings</c> snapshot, which must land on the server this
    /// start just launched, never on a pooled socket left from an earlier server lifetime in the same process (#4397).
    /// </summary>
    private static string MigrationSnapshotConnectionString(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        builder.Pooling = false;
        return builder.ConnectionString;
    }

    /// <summary>
    /// Builds a managed loopback connection string for a login role, shared by <see cref="BuildConnectionString"/> and
    /// <see cref="TryBuildMcpConnectionStringFromStoredCredential"/>. <paramref name="applicationName"/> is null for the owner and set for
    /// the other roles (#4442) so the connection names itself in <c>pg_stat_activity</c>.
    /// </summary>
    private static string BuildRoleConnectionString(int port, string username, string password, string? applicationName = null, int maxPoolSize = DefaultMaxPoolSize)
    {
        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = "127.0.0.1",
            Port = port,
            Username = username,
            Password = password,
            Database = DatabaseName,
            SearchPath = SearchPath,
            ApplicationName = applicationName,
            /* #1559: bound the service's backend count. Every pooled Npgsql connection is a live
               postgres.exe PROCESS on Windows, and each spawn must re-reserve the shared memory
               region (the 487 surface) — a field box showed 43 backends during a 24-server sweep.
               24 comfortably covers the 4-wide sweep + command/beacon/alert/analysis seams; Npgsql's
               default idle pruning shrinks the pool between bursts.

               #2819 re-derived this rather than raising it, and 24 is still right — but the arithmetic
               above was only ever true by accident. Each swept server holds ONE store connection for its
               whole body, so the sweep's demand is MaxConcurrentSweeps, not 24. Until #2819 the Query Store
               plan and text fetches each opened another connection per database on top of it.

               Two different multipliers, and only one of them is what this bound governs. Per database the
               fetches ACQUIRED three connections (body + plan + text), which is the ~228-per-cycle figure
               #2819 measured the 673-893ms floor against. But they acquire SEQUENTIALLY — readItem awaits
               the plan fetch to completion, disposing its connection, before the text fetch starts — so
               peak CONCURRENT holds per swept server were body + one in-flight fetch = 2. MaxPoolSize
               bounds concurrency, so 2x the sweep width is the number that had to fit: fine at the 4-wide
               default (8), over this bound at the 16-wide ClampConcurrentSweeps limit (32). Borrowing puts
               peak concurrent demand back at the sweep width itself, so even a 16-wide sweep now fits inside
               24 with the seams — which it demonstrably did not before.

               Raising this number would have been the wrong fix for the same reason it is bounded at all:
               every pooled connection is a postgres.exe PROCESS, and this store logged 8 "could not reserve
               shared memory region" retries on 2026-09-03. Fewer acquisitions, not a bigger pool. */
            MaxPoolSize = maxPoolSize,
        };
        return builder.ConnectionString;
    }

    /// <summary>
    /// Derives the managed connection string from the stored credential WITHOUT touching the server, for consumers (the MCP host) that must
    /// never bootstrap. Null until the worker's first initdb has written the credential.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static string? TryBuildConnectionStringFromStoredCredential(PostgresConfig config)
    {
        return TryBuildRoleConnectionStringFromStoredCredential(config, CredentialPathFor, UserName, null);
    }

    /// <summary>
    /// Derives the MCP store connection string from the stored <c>mcp</c>-role credential WITHOUT touching the server
    /// (darling-network-endpoints). Null until <see cref="DarlingManagedRoles.EnsureProvisionedAsync"/> has written the credential, which
    /// happens AFTER migration, so the MCP host's first-boot poll budget must tolerate the delay.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static string? TryBuildMcpConnectionStringFromStoredCredential(PostgresConfig config)
    {
        return TryBuildRoleConnectionStringFromStoredCredential(config, McpCredentialPathFor, McpRoleName, McpApplicationName);
    }

    /// <summary>
    /// Derives the read-only store connection string for the web dashboard host from the stored <c>viewer</c>-role credential WITHOUT touching
    /// the server (#1562). Null until <see cref="DarlingManagedRoles.EnsureProvisionedAsync"/> has written the credential (AFTER migration),
    /// so the web host's first-boot poll must tolerate the delay.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static string? TryBuildViewerConnectionStringFromStoredCredential(PostgresConfig config)
    {
        return TryBuildRoleConnectionStringFromStoredCredential(config, ViewerCredentialPathFor, ViewerRoleName, WebApplicationName);
    }

    /// <summary>
    /// Derives the web dashboard host's WRITE-capable connection string from the stored <c>web</c>-role credential WITHOUT touching the server.
    /// Null until <see cref="DarlingManagedRoles.EnsureProvisionedAsync"/> has written the credential. Never derived from the viewer credential.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static string? TryBuildWebConnectionStringFromStoredCredential(PostgresConfig config)
    {
        return TryBuildRoleConnectionStringFromStoredCredential(config, WebCredentialPathFor, WebRoleName, WebApplicationName);
    }

    /// <summary>
    /// Derives the web dashboard's ADMIN-writes connection string from the stored <c>admin</c>-role credential WITHOUT touching the server
    /// (#6600), on a pool of at most <see cref="WebAdminMaxPoolSize"/> connections named <see cref="WebAdminApplicationName"/>.
    /// Null until <see cref="DarlingManagedRoles.EnsureProvisionedAsync"/> has written the credential.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public static string? TryBuildWebAdminConnectionStringFromStoredCredential(PostgresConfig config)
    {
        return TryBuildRoleConnectionStringFromStoredCredential(config, AdminCredentialPathFor, AdminRoleName, WebAdminApplicationName, WebAdminMaxPoolSize);
    }

    /// <summary>
    /// The body behind every <c>TryBuild*ConnectionStringFromStoredCredential</c>: null when the role's credential file is not written yet,
    /// otherwise unprotect it and build the connection string.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private static string? TryBuildRoleConnectionStringFromStoredCredential(
        PostgresConfig config, Func<string, string> credentialPathFor, string role, string? applicationName, int maxPoolSize = DefaultMaxPoolSize)
    {
        var credentialPath = credentialPathFor(ResolveDataDirectory(config));
        if (!File.Exists(credentialPath))
        {
            return null;
        }

        return BuildRoleConnectionString(config.Port, role, DarlingSecrets.Unprotect(File.ReadAllText(credentialPath).Trim()), applicationName, maxPoolSize);
    }

    /// <summary>#4280: the real-start fallback runs only for a "trial-passed" carry, and never for a requested
    /// cancellation. A service stop during the first real start after an upgrade must not drop settings that passed
    /// their trial.</summary>
    [SupportedOSPlatform("windows")]
    internal static bool ShouldFallBackToHeaderOnly(DarlingStoreUpgrade.AutoConfCarryMarker? marker, CancellationToken cancellationToken) =>
        marker is { State: DarlingStoreUpgrade.AutoConfCarryStateTrialPassed } && !cancellationToken.IsCancellationRequested;


    /// <summary>
    /// The idempotent first run: unpack the runtime, initdb if there is no cluster, self-heal the conf append, start the server if nothing is
    /// listening on the data directory, create the darling database and return the connection string. Throws actionably on any failure.
    /// </summary>
    [SupportedOSPlatform("windows")]
    public async Task<string> EnsureRunningAsync(CancellationToken cancellationToken)
    {
        var stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        var binDirectory = await EnsureRuntimeAsync(cancellationToken);
        var runtimeCheckMs = ElapsedMs(ref stepStart);

        /* Create the directory that holds the data dir + the DPAPI credential files, then LOCK it
           down (V8 hardening): strip the inherited world-readable ACLs %ProgramData% would otherwise
           give it, leaving SYSTEM + Administrators + the service account, plus operator-group traverse so
           the operator's Viewer can reach the admin/viewer credential files beside the data directory.
           Checked every start (self-healing, like the conf append) so an existing loose install is
           tightened too: the folder's ACL is read first and written, with the push to every file below it, only
           when it differs from the hardened one (#11674). Done BEFORE initdb so the data-dir subtree inherits the
           locked-down ACL. */
        var storeLink = ParentOf(_dataDirectory);
        Directory.CreateDirectory(storeLink);

        /* A store folder that is a link is used only when the link, the folder it sits in and the folder it points to
           are trusted (an earlier release started on one). From here on the real folder is the one that is judged and
           locked, through a handle opened on it without following a further link. */
        if (ResolveStoreFolder(storeLink, _logger, out var storeFolder) is { } linkProblem)
        {
            throw new InvalidOperationException(
                $"Refusing to initialize or start the managed store under {storeLink}: {linkProblem}. A store folder that is " +
                "a junction or symbolic link is used only when the link points straight at a folder, the link and that " +
                "folder are owned by SYSTEM, Administrators or this service, and the folder the link sits in cannot be " +
                "changed by Users, Everyone or Authenticated Users. Set the data directory in darling.json to the real " +
                $"folder, or from an ELEVATED prompt remove the link (rmdir \"{storeLink}\" removes the link and leaves the " +
                "folder it points to as it is).");
        }

        /* #7363: a store folder that is a drive root (a data directory at D:\pg) is never locked. The lock protects the
           folder's ACL and writes entries that every file and folder below it inherits, and on a drive root that is
           every file and folder on the drive. */
        var viaLink = !string.Equals(storeFolder, storeLink, StringComparison.Ordinal);
        _storeFolderLockWrote = false;
        stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        var storeFolderLocked = LockStoreFolder(storeFolder, viaLink, _dataDirectory, _logger, TryHardenDirectory);
        var storeLockMs = ElapsedMs(ref stepStart);
        var storeLockOutcome = !storeFolderLocked ? StoreLockNotLocked : _storeFolderLockWrote ? StoreLockWritten : StoreLockAlreadyHardened;

        /* The data directory, pg.log, server.key and the log folder are the names the service writes into and opens
           again on every start: refuse ones another user made first, before initdb or the server touches them. */
        stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        RefuseUntrustedStoreContents(storeLink);
        var contentsCheckMs = ElapsedMs(ref stepStart);

        /* Age out any pre-upgrade rollback copy BEFORE this start's own upgrade can create a new one.
           Running it afterwards would bump the brand-new copy's counter on the very start that produced
           it, costing it one of the two starts it is supposed to survive. Once per instance, for the same
           reason: a re-entry after a retryable failure is the same start, not another one. */
        long retainedSweepMs = 0;
        if (!_retainedSweepDone)
        {
            stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
            _storeUpgrade.SweepRetainedDataDirectories(_dataDirectory);
            _retainedSweepDone = true;
            retainedSweepMs = ElapsedMs(ref stepStart);
        }

        /* The install directory's own housekeeping report, beside the store's. Deliberately adjacent: the
           two answer the same operator question about two different parents, and a field instance proved
           that reporting only the data directory's siblings leaves directories under the install directory
           completely unmentioned. Never throws, never deletes. */
        stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        DarlingInstallDirectoryReport.Report(AppContext.BaseDirectory, _logger);
        var installReportMs = ElapsedMs(ref stepStart);

        LogStartSteps(_logger, runtimeCheckMs, storeLockMs, storeLockOutcome, contentsCheckMs, retainedSweepMs, installReportMs);

        /* Declared before the upgrade branch (#4280 round-2 part 2, item 2), not called eagerly: cert
           generation only needs to run once BuildServerRuntimeOptions or the auto.conf carry trial actually
           needs the SSL options, and BuildNetworkPlan itself never throws, so deferring it costs nothing.
           NetworkPlan/NetworkMode stay private to this class — every consumer outside it (UpgradeContext's own
           delegate included) sees only the Func<string> built from networkPlan.Value below. */
        var networkPlan = new Lazy<NetworkPlan>(BuildNetworkPlan);

        DiscardInterruptedInitdb(_dataDirectory, _logger);

        /* #3908: whether this start found a cluster, captured before initdb can create one. A new cluster has no
           extension for the quiesced update to move. */
        var existingCluster = File.Exists(Path.Combine(_dataDirectory, "PG_VERSION"));
        if (!existingCluster)
        {
            /* No cluster at the data directory, but one beside it under a name the upgrade's directory swap
               gives a moved-aside store: the store is that sibling, not a fresh install. Initializing here
               would write a new superuser credential over the store's own, and the retention sweep would
               later delete the store as an expired rollback copy. Refused for good, not retried: nothing
               changes between attempts but an operator's hand. The credential file alone is not evidence
               either way, because it is written before initdb (see InitializeClusterAsync). */
            var displaced = DarlingStoreUpgrade.FindDisplacedStoreCopies(_dataDirectory);
            if (displaced.Count > 0)
            {
                throw new InvalidOperationException(DarlingStoreUpgrade.DescribeDisplacedStore(_dataDirectory, displaced));
            }

            RefuseInitdbOnUnlockedStoreFolder(storeFolder, storeFolderLocked, _dataDirectory);
            await InitializeClusterAsync(binDirectory, cancellationToken);

            /* Read here too, so this first start records the new store's TimescaleDB state under this runtime and
               the second start has nothing to read (#3908). */
            _bundledTimescaleVersion = ReadBundledTimescaleVersion(binDirectory);
        }
        else
        {
            /* #1706: an EXISTING data directory may have been created by an older PostgreSQL than the one
               the package now ships. This is the only window in which an in-place major upgrade can run —
               nothing is connected, and both runtimes are on disk. It either upgrades, does nothing, or
               reverts and leaves the store exactly as it was. */
            /* #3909: before ANYTHING can start this cluster on PostgreSQL 17 binaries (the upgrade's old-cluster
               start just below, a reverted upgrade's restart, or a plain start of a store still on 17), make
               sure its conf is one 17 will open. Legacy conf only (#4215): once the conf has migrated,
               maintenance_work_mem's value lives in darling-managed.conf, which this heal never touches — a
               migrated store's cap is the render's own job, not this append. */
            if (ManagedConfMigrationState.Classify(_dataDirectory) == ManagedConfMigrationState.Kind.Legacy)
            {
                HealLegacyMaintenanceWorkMem(_dataDirectory);
            }

            await EnsureDataDirectoryMajorAsync(binDirectory, networkPlan, cancellationToken);
        }

        /* #4280: a server CarryAutoConfAsync's auto.conf trial left on a private port (the confirmed stop in
           its own try/finally failed) must be stopped before IsRunningAsync below, which cannot tell it apart
           from the store's own postmaster — pg_ctl status answers "running" for a postmaster on ANY port.
           Unconditional: an absent marker (the overwhelmingly common case — the trial confirms its own stop)
           is a no-op read, same as the existing post-Timescale-update call further down. */
        if (!await _storeUpgrade.StopQuiescedUpdateOrphanAsync(binDirectory, _dataDirectory))
        {
            throw new InvalidOperationException(QuiescedOrphanMessage(binDirectory));
        }

        /* #4280 item 4: a "carrying" marker here means a PREVIOUS start's carry never reached trial-passed —
           crash, power loss, or an SCM kill between the marker write and the trial. Read once and kept for the
           real-start fallback below too: nothing between here and there touches this marker, and a
           "trial-passed" marker is this same call's own carry (or a previous one that got as far as a verified
           trial), which item 4 leaves alone — only item 2's fallback, at the real start, consumes that one. */
        var autoConfCarryMarker = _storeUpgrade.TryReadAutoConfCarryMarker(_dataDirectory);
        if (autoConfCarryMarker is { State: DarlingStoreUpgrade.AutoConfCarryStateCarrying })
        {
            /* #4280 item 2: a failed reset (the header-only write itself threw) never blocks the start — the
               unverified settings ride into the real start either way, same as before this recovery existed.
               Only clear the marker when the reset actually ran, so a write failure leaves it for the next
               start to retry rather than losing track of the stuck carry. */
            if (await _storeUpgrade.ResetAutoConfCarryAsync(
                _dataDirectory, autoConfCarryMarker.Value,
                "a previous start's postgresql.auto.conf carry never finished"))
            {
                autoConfCarryMarker = null;
            }
        }

        /* #4215: the classifier reads the conf's own state ONCE, before the
           legacy appenders can run. Only a Legacy conf (a v-marker present, or the include missing) may
           append — a PendingVerify/Verified/MigratedUnstamped conf already carries the migrated file, and
           EnsureConfAppended appends at the END of postgresql.conf, which would override both the managed
           file's values AND any operator line this migration moved below the include. */
        var confState = ManagedConfMigrationState.Classify(_dataDirectory);
        if (confState == ManagedConfMigrationState.Kind.Legacy)
        {
            EnsureConfAppended(_dataDirectory);
        }

        var password = ReadStoredPassword();

        /* #3908: move the store's TimescaleDB extension to this runtime's version BEFORE the store opens, on a
           private port with TimescaleDB's background workers off, so the only sessions are the update's own. After
           the conf append, so the cluster starts on the conf it will run with; before the network plan and the
           start, so the configured port is unbound and no web, MCP or Viewer session can reach it. Gated on the
           data directory's record (DarlingStoreUpgrade.NeedsQuiescedTimescaleUpdate): a store already on the
           runtime's version costs nothing, and one not read yet (a new store's second start included) costs one
           extra start and stop. Never on a server
           this service did not start, which cannot be quiesced; the post-start read reports that one. It never
           reverts the runtime: every store this service has shipped is on a TimescaleDB whose libraries the
           runtime carries, so a store whose update failed opens on its own version, and the alert says so. */
        var alreadyRunning = await IsRunningAsync(binDirectory, cancellationToken);

        /* A re-entry (the worker's bootstrap retry) finds the server this process already started. The quiesced
           step cannot run under it, and the attempt that did run it holds the outcome to report. */
        if (!(alreadyRunning && _startedByThisProcess))
        {
            LastTimescaleOutcome = DarlingStoreUpgrade.TimescaleUpdateOutcome.None;
        }

        /* The data directory's major must be the runtime's: after an upgrade whose runtime revert could not run
           (#3927), a start here would put the new binaries on the old cluster. */
        if (existingCluster
            && !alreadyRunning
            && _bundledMajor > 0
            && DarlingStoreUpgrade.TryReadDataDirectoryMajor(_dataDirectory) == _bundledMajor
            && DarlingStoreUpgrade.NeedsQuiescedTimescaleUpdate(DarlingStoreUpgrade.ReadTimescaleRecord(_dataDirectory), _bundledTimescaleVersion))
        {
            LastTimescaleOutcome = await _storeUpgrade.UpdateTimescaleQuiescedAsync(
                binDirectory, _dataDirectory, password, _bundledTimescaleVersion!, cancellationToken);

            /* It confirms its own stop. When it could not, one more attempt, and then a refusal rather than
               adopting the private-port server as the store. */
            if (!await _storeUpgrade.StopQuiescedUpdateOrphanAsync(binDirectory, _dataDirectory))
            {
                throw new InvalidOperationException(QuiescedOrphanMessage(binDirectory));
            }
        }

        /* Resolve the opt-in network exposure (darling-network-endpoints) BEFORE start so listen_addresses
           and the ssl trio can ride the -o runtime override. Fail-closed: an invalid/incomplete exposure
           config (or a cert-gen failure) returns a LOOPBACK plan carrying the degrade reason, logged
           critical here; the reconcile below then runs the FULL disable-reconcile (loopback listen + pg_hba
           block removed + reload + verify), so a previously-exposed cluster actually closes. The whole
           network path is caught internally (BuildNetworkPlan swallows cert-gen failure into a degrade;
           ReconcileNetworkAsync never throws) because EnsureRunningAsync's contract is throw => service-exit,
           and a typo in an optional, default-off endpoint must NEVER take collection down (Round 4 #3). */
        if (networkPlan.Value.DegradeReason is not null)
        {
            _logger.LogCritical(
                "Store network exposure DISABLED (degraded to loopback-only): {Reason}. Fix postgres.network and restart to expose the store.",
                networkPlan.Value.DegradeReason);
        }

        if (alreadyRunning)
        {
            /* Already running — a previous service crash's surviving postmaster, or an operator
               started it by hand. Use it. _startedByThisProcess stays false (it also says whether the listen and ssl
               options applied to this server). Whether this service stops it at shutdown is the separate
               _stopsAdoptedServer, set only for the postmaster this service itself recorded starting, whose starter
               is gone (#12009). A re-entry on an instance that already owns the server decides nothing again. */
            if (!_startedByThisProcess && !_stopsAdoptedServer)
            {
                ResolveAdoptedOwnership();
            }
        }
        else
        {
            /* #4215: the one service-owned settings file, rendered and validated right before the start it
               takes effect on — never for the adopted-listener branch above, which does not start anything
               this file could take effect on until the next service-owned start anyway. Skipped
               on Legacy (no managed file exists yet — the old blocks are still what's in force) and on
               PendingVerify (a crash left the migrated files exactly where the last attempt wrote them; Step A
               must not re-derive before the stamp exists, or ResumePending's before/after comparison below
               would be comparing against a snapshot the render itself just changed). */
            if (confState == ManagedConfMigrationState.Kind.Verified || confState == ManagedConfMigrationState.Kind.MigratedUnstamped)
            {
                await EnsureManagedConfReadyAsync(binDirectory, _dataDirectory, cancellationToken);
            }

            try
            {
                await StartServerAsync(binDirectory, networkPlan.Value, cancellationToken);
            }
            catch (Exception) when (ShouldFallBackToHeaderOnly(autoConfCarryMarker, cancellationToken))
            {
                /* #4280 item 2: the trial proved these names alone, on a private port with its own SSL
                   options — the real start can still fail for a reason outside that scope (the configured
                   port, the actual network exposure, timing). One retry on an empty postgresql.auto.conf,
                   the same recovery the trial's own combined check uses; a second failure throws as-is,
                   unwrapped, same as before this fallback existed. */
                /* autoConfCarryMarker! — ShouldFallBackToHeaderOnly above already proved this non-null (its
                   whole first clause is a null-checking pattern match on it); the compiler cannot see that
                   through the opaque method call the way it narrows an inline `is {...}` pattern. If the
                   reset itself could not write header-only, retrying against the same unwritable file cannot
                   help — rethrow the original start failure rather than mask it behind a doomed retry. */
                if (!await _storeUpgrade.ResetAutoConfCarryAsync(
                    _dataDirectory, autoConfCarryMarker!.Value,
                    "the real start failed even though these settings passed an isolated trial"))
                {
                    throw;
                }

                await StartServerAsync(binDirectory, networkPlan.Value, cancellationToken);
            }

            _startedByThisProcess = true;
            RecordOwnedPostmaster();

            /* Guarded — Legacy and PendingVerify never ran EnsureManagedConfReadyAsync above, so
               darling-managed.conf may not exist yet on this start. Copying a missing file would throw and take
               the whole start down over what SaveLastGoodManagedConf's own doc comment already treats as a
               no-op-worthy failure. On a Verified confState this start's server started on a FRESH render
               that Step B (MigrateManagedConfAsync, below) has not verified yet (#4336) — saving here would
               let a render Step B goes on to reject become the fallback a future rejected render restores
               to. That save happens only once Step B verifies, further down. Every other confState (Legacy,
               PendingVerify, MigratedUnstamped) has no Step B to wait on, so the save still belongs here. */
            if (confState != ManagedConfMigrationState.Kind.Verified
                && File.Exists(Path.Combine(_dataDirectory, ManagedConfFile.FileName)))
            {
                SaveLastGoodManagedConf(_dataDirectory);
            }
        }

        /* Covers all three ways this point is reached with nothing left pending: already running (no start
           attempted here), the real start succeeding outright, or the fallback's retry succeeding (which
           already deleted the marker as part of ResetAutoConfCarryAsync above — a harmless no-op here). */
        if (autoConfCarryMarker is not null)
        {
            DarlingStoreUpgrade.TryDeleteAutoConfCarryMarker(_dataDirectory);
        }

        var connectionString = BuildConnectionString(_config.Port, password);
        await EnsureDatabaseAsync(connectionString, cancellationToken);

        /* #1706: everything a major upgrade needs from a LIVE server — verify it landed and run the post-upgrade
           analyze staging. Deliberately AFTER the start above rather than inside the upgrade, so the server this
           process started stays one this process will stop. The TimescaleDB update this used to include runs
           before the start now (#3908). */
        if (_bundledMajor > 0)
        {
            LastUpgradeOutcome = await _storeUpgrade.CompleteAfterStartAsync(
                LastUpgradeOutcome,
                connectionString,
                binDirectory,
                _config.Port,
                UserName,
                password,
                _bundledMajor,
                cancellationToken);
        }

        /* #3908: read back where the store's TimescaleDB ended up, record it, and settle what this start reports. */
        if (!string.IsNullOrEmpty(_bundledTimescaleVersion))
        {
            var (timescale, installed) = await _storeUpgrade.VerifyTimescaleAfterStartAsync(
                connectionString, _dataDirectory, _bundledTimescaleVersion, LastTimescaleOutcome, cancellationToken);
            LastTimescaleOutcome = timescale;

            /* A major upgrade's own alert names the TimescaleDB versions too. pg_upgrade restored the store's
               version and the quiesced update moved it, or did not: report where it ended up, and leave the
               extension out of that alert when it did not move, so the two alerts cannot disagree. */
            if (LastUpgradeOutcome.Status == DarlingStoreUpgrade.StoreUpgradeStatus.Succeeded && installed is not null)
            {
                LastUpgradeOutcome = LastUpgradeOutcome with
                {
                    ToTimescale = string.Equals(installed, LastUpgradeOutcome.FromTimescale, StringComparison.Ordinal) ? null : installed,
                };
            }
        }

        /* Reconcile pg_hba + reload + verify, the adopted-listener guard, and the firewall against the LIVE
           server — symmetric (present when exposed, absent when loopback/degraded). Never throws (Round 4 #3):
           a network reconcile failure logs + degrades, it does not abort the bootstrap. */
        await ReconcileNetworkAsync(binDirectory, networkPlan.Value, connectionString, cancellationToken);

        /* Only when THIS process started the server — an adopted listener's conf takes effect
           on the next service-owned start, same rule EnsureManagedConfReadyAsync above already follows, and
           the migration's own re-snapshot needs a server that is actually up on the files this start wrote. */
        if (_startedByThisProcess)
        {
            var migrationOutcome = await MigrateManagedConfAsync(confState, connectionString, cancellationToken);

            /* #4336: a bootstrap retry can land here on a Verified confState with no write result (Step B's
               own null-return case, above) — nothing new to report, not a fact that the earlier attempt's
               outcome is now unknown. Keep the prior non-null outcome rather than erasing it with null. */
            if (migrationOutcome is not null || LastManagedConfVerification is null)
            {
                LastManagedConfVerification = migrationOutcome;
            }

            /* #7446: a store whose conf was still the legacy blocks (every new store, and each one upgrading from a
               build before the managed file) was started on those blocks, and the migration above has just written
               darling-managed.conf, which carries the telemetry level. Have the server read it now so the level is
               off on this first start, not only on the next. Only on a Legacy start whose migration verified: a Verified
               outcome means the file equals the one in force apart from added keys (ManagedOnlyKeys), so the reload
               changes nothing else. A Failed or Unknown outcome leaves the files unverified, and before this change
               such a start could not alter the running server, so it still does not. Every other confState started
               on the migrated files already (PendingVerify, MigratedUnstamped) or on a file Step B owns (Verified),
               so a reload would add nothing and could apply a hand edit. */
            if (confState == ManagedConfMigrationState.Kind.Legacy
                && migrationOutcome is { Status: ManagedConfVerificationStatus.Verified })
            {
                await ReloadConfAndWaitAsync(connectionString, cancellationToken);
            }
        }

        /* #7446: the extension's telemetry job follows the telemetry level in force. Never fails the start. */
        await ReconcileTelemetryJobAsync(connectionString, cancellationToken);

        return connectionString;
    }

    /// <summary>
    /// Runs Step A, resumes a pending Step A, or re-verifies a hand-edited migrated conf, whichever <paramref name="confState"/> calls for.
    /// <see cref="ManagedConfMigrationState.Kind.Verified"/> does nothing here (Step B runs separately). Everything is caught, since the
    /// store this start already brought up must not go down over a verification step.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task<ManagedConfMigrationOutcome?> MigrateManagedConfAsync(
        ManagedConfMigrationState.Kind confState, string connectionString, CancellationToken cancellationToken)
    {
        Func<CancellationToken, Task<IReadOnlyList<FileSettingRow>>> snapshot = async ct =>
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(MigrationSnapshotConnectionString(connectionString)));
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand(ManagedConfFileSettings.SnapshotSql, connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = new List<FileSettingRow>();
            while (await reader.ReadAsync(ct))
            {
                rows.Add(new FileSettingRow(
                    SourceFile: reader.IsDBNull(0) ? null : reader.GetString(0),
                    SourceLine: reader.IsDBNull(1) ? null : reader.GetInt32(1),
                    Name: reader.IsDBNull(2) ? null : reader.GetString(2),
                    Setting: reader.IsDBNull(3) ? null : reader.GetString(3),
                    Applied: !reader.IsDBNull(4) && reader.GetBoolean(4),
                    Error: reader.IsDBNull(5) ? null : reader.GetString(5)));
            }

            return rows;
        };

        try
        {
            ManagedConfMigrationOutcome outcome;
            switch (confState)
            {
                case ManagedConfMigrationState.Kind.Legacy:
                {
                    var postgresMajor = DarlingStoreUpgrade.TryReadDataDirectoryMajor(_dataDirectory) ?? 0;
                    var inputs = GatherManagedConfRenderInputs(_dataDirectory, postgresMajor);
                    var derived = new Dictionary<string, string>(StringComparer.Ordinal);
                    foreach (var (_, name, value) in ParseConfText(ManagedConfFile.RenderBody(inputs)))
                    {
                        derived[name] = value;
                    }

                    outcome = await ManagedConfMigrationRunner.RunStepA(
                        _dataDirectory, snapshot, derived, inputs, _config.Port, DateTime.UtcNow, _logger, cancellationToken);
                    break;
                }

                case ManagedConfMigrationState.Kind.PendingVerify:
                {
                    var backupPath = Directory.GetFiles(_dataDirectory, "postgresql.conf.pre-4215.*.bak");
                    if (backupPath.Length == 0)
                    {
                        /* #4336: a PendingVerify conf with no backup has nothing this method can restore
                           to — the migrated files stay exactly where the last attempt left them, unverified.
                           Reporting Failed (not Unknown) so the store-settings alert actually fires; Unknown
                           never fires it alone, and a stuck PendingVerify must not go silent forever. */
                        _logger.LogWarning(
                            "{DataDirectory} has a pending #4215 migration but no backup file — cannot resume; reporting Failed.",
                            _dataDirectory);
                        return new ManagedConfMigrationOutcome(
                            ManagedConfVerificationStatus.Failed, Array.Empty<string>(), null, ManagedConfMigrationStep.A,
                            "resume: no backup file found for a PendingVerify conf");
                    }

                    /* The NEWEST backup. An attempt that finds postgresql.conf edited since the last
                       snapshot takes another one (ManagedConfMigrationSteps.BackupOriginal), and a restore
                       from an older backup would put the file back as it was before those edits. */
                    Array.Sort(backupPath, StringComparer.Ordinal);
                    outcome = await ManagedConfMigrationRunner.ResumePending(_dataDirectory, snapshot, backupPath[^1], cancellationToken, _logger);
                    break;
                }

                case ManagedConfMigrationState.Kind.MigratedUnstamped:
                {
                    /* A hand edit of darling-managed.conf, or a crash inside Step B — those two cases look the
                       same here: migrated, no pending file, stale stamp.
                       Re-verify against what is on disk NOW: no new error row may come from darling-managed.conf
                       relative to the file's own current bytes — the file itself is the ground truth once no
                       pending snapshot survives to compare against. Except DarlingStoreHostProfile.CommandLineOnlyKeys
                       (port, listen_addresses): an exposed store always starts PostgreSQL with both forced onto
                       the pg_ctl command line, which outranks the file unconditionally, so the rendered
                       (always loopback-only) listen_addresses line reports an error row here on every start of
                       an exposed store even though nothing is actually wrong — same trap and same fix as
                       ManagedConfMigrationRunner.VerifyStepB below. */
                    var rows = await snapshot(cancellationToken);
                    var managedConfPath = Path.Combine(_dataDirectory, ManagedConfFile.FileName);
                    var (newErrorFromManagedFile, mismatchedKeys) = ManagedConfMigrationRunner.FindUnstampedManagedFileErrors(rows);

                    if (newErrorFromManagedFile)
                    {
                        outcome = new ManagedConfMigrationOutcome(
                            ManagedConfVerificationStatus.Failed, mismatchedKeys, null, ManagedConfMigrationStep.A);
                        break;
                    }

                    var managedConfText = File.Exists(managedConfPath) ? File.ReadAllText(managedConfPath) : string.Empty;
                    ManagedConfMigrationSteps.WriteVerifiedStamp(_dataDirectory, managedConfText);
                    _logger.LogWarning(
                        "{Path} was changed outside the service; operator settings belong below the include in postgresql.conf, or in ALTER SYSTEM; the service re-renders this file.",
                        managedConfPath);
                    outcome = new ManagedConfMigrationOutcome(
                        ManagedConfVerificationStatus.Verified, Array.Empty<string>(), null, ManagedConfMigrationStep.A);
                    break;
                }

                case ManagedConfMigrationState.Kind.Verified:
                {
                    /* Step B: only when this start's own WriteManagedConfFile call actually
                       wrote a new darling-managed.conf does it have a previous text and the RenderInputs to
                       verify against; a start that found the same bytes already in force has nothing to do. */
                    if (LastManagedConfWriteResult is not { Written: true, PreviousText: var previousText, Inputs: { } inputs })
                    {
                        return null;
                    }

                    var renderedText = LastManagedConfWriteResult.Value.RenderedText;
                    var rows = await snapshot(cancellationToken);
                    outcome = ManagedConfMigrationRunner.VerifyStepB(_dataDirectory, rows, renderedText, previousText);

                    var changes = ManagedConfMigrationRunner.DiffStepBChanges(previousText, renderedText);
                    var managedConfPathB = Path.Combine(_dataDirectory, ManagedConfFile.FileName);
                    if (outcome.Status == ManagedConfVerificationStatus.Verified)
                    {
                        _logger.LogInformation(
                            "{Path} verified against pg_file_settings:\n{Changes}",
                            managedConfPathB, ManagedConfMigrationRunner.FormatStepBChangeLog(changes, inputs));
                    }
                    else
                    {
                        _logger.LogWarning(
                            "{Path} failed verification against pg_file_settings for {Keys}; the previous verified file was restored.",
                            managedConfPathB, string.Join(", ", outcome.MismatchedKeys));
                    }

                    break;
                }

                default:
                    return null;
            }

            LogMigrationOutcome(outcome);

            if (outcome.Status == ManagedConfVerificationStatus.Verified)
            {
                if (File.Exists(Path.Combine(_dataDirectory, ManagedConfFile.FileName)))
                {
                    SaveLastGoodManagedConf(_dataDirectory);
                }
            }

            return outcome;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var detail = FormattableString.Invariant($"outer: {ex.GetType().Name}: {ex.Message}");
            _logger.LogWarning(ex, "The #4215 conf migration failed for {DataDirectory}; the store keeps running on its current conf. {Detail}", _dataDirectory, detail);
            var failedStep = confState == ManagedConfMigrationState.Kind.Verified
                ? ManagedConfMigrationStep.B
                : ManagedConfMigrationStep.A;
            return new ManagedConfMigrationOutcome(
                ManagedConfVerificationStatus.Unknown, Array.Empty<string>(), null, failedStep, detail);
        }
    }

    /// <summary>Logs a <see cref="MigrateManagedConfAsync"/> outcome once: Information for a
    /// clean Verified, Warning for Failed or Unknown — naming the backup path and the mismatched keys so an
    /// operator has somewhere to look.</summary>
    [SupportedOSPlatform("windows")]
    private void LogMigrationOutcome(ManagedConfMigrationOutcome outcome)
    {
        if (outcome.Status == ManagedConfVerificationStatus.Verified)
        {
            _logger.LogInformation(
                "#4215 conf migration verified for {DataDirectory} (step {Step}).", _dataDirectory, outcome.Step);
            return;
        }

        _logger.LogWarning(
            "#4215 conf migration {Status} for {DataDirectory} (step {Step}); backup {BackupPath}; mismatched keys: {MismatchedKeys}; detail: {Detail}.",
            outcome.Status, _dataDirectory, outcome.Step, outcome.BackupPath ?? "(none)", string.Join(", ", outcome.MismatchedKeys), outcome.Detail ?? "(none)");
    }

    /// <summary>
    /// pg_ctl stop -m fast, ONLY when this process started the server. Never throws (a failed stop at shutdown is a warning) and never takes
    /// the already-cancelled stopping token.
    /// </summary>
    public async Task StopIfStartedByThisProcessAsync()
    {
        /* #12009: also the server this service took over from an earlier run of itself (_stopsAdoptedServer). */
        if (!_startedByThisProcess && !_stopsAdoptedServer)
        {
            return;
        }

        _startedByThisProcess = false;
        _stopsAdoptedServer = false;
        try
        {
            var binDirectory = Path.Combine(_runtimeRoot, "pgsql", "bin");
            var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
            var (exitCode, output) = await RunToolAsync(
                pgCtl,
                $"stop -D \"{_dataDirectory}\" -m fast -w -t {PgCtlWaitSeconds}",
                s_pgCtlTimeout,
                CancellationToken.None);

            if (exitCode == 0)
            {
                _logger.LogInformation("Managed Postgres stopped (fast shutdown)");

                /* The record names a postmaster that is gone: nothing is left for a later start to take over. */
                try
                {
                    File.Delete(DarlingPostmasterOwnership.RecordPathFor(_dataDirectory));
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    _logger.LogDebug("The postmaster owner record could not be removed: {Message}", ex.Message);
                }
            }
            else
            {
                /* {ExitCode} stays the raw int so structured sinks keep a numeric field to filter on;
                   the decoded meaning rides its own field. */
                _logger.LogWarning(
                    "Managed Postgres stop reported exit code {ExitCode} ({ExitCodeMeaning}): {Output}",
                    exitCode,
                    DarlingToolExitCode.Describe(exitCode),
                    DarlingToolExitCode.FormatOutput(output, exitCode));
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Managed Postgres stop failed: {Message}", ex.Message);
        }
    }

    /// <summary>
    /// Locates pg-runtime\pgsql\bin beside the service, self-healing by extracting pg-runtime.zip when only the zip is present. Neither
    /// present is a packaging problem, not a retry loop.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task<string> EnsureRuntimeAsync(CancellationToken cancellationToken)
    {
        var pgsqlDirectory = Path.Combine(_runtimeRoot, "pgsql");
        var binDirectory = Path.Combine(pgsqlDirectory, "bin");
        var pgCtl = Path.Combine(binDirectory, "pg_ctl.exe");

        /* #4934: a runtime update that died between the rescue and a good extract leaves no pg_ctl.exe here
           and the store's own runtime in pg-runtime-prev. Put it back first, so the branch below takes the
           normal path (and retries the update) instead of the first-run extract. */
        await _storeUpgrade.TryRestoreRescuedRuntimeAsync(_runtimeRoot, _runtimeZipPath, _dataDirectory, cancellationToken);

        if (File.Exists(pgCtl))
        {
            /* #1706: an extracted runtime is NOT refreshed by a deploy — this early return is exactly why a
               field store ran its original PostgreSQL and TimescaleDB forever. Compare the shipped zip
               against the stamp recorded at extraction time; a difference means the package carries a new
               runtime, and the rescued previous one becomes pg_upgrade's --old-bindir. */
            /* #3908: a server the quiesced TimescaleDB update left on its private port is stopped first. Adopted,
               it would defer the runtime update below and every one after it, and the normal start could not
               reach it on the configured port. */
            if (!await _storeUpgrade.StopQuiescedUpdateOrphanAsync(binDirectory, _dataDirectory))
            {
                throw new InvalidOperationException(QuiescedOrphanMessage(binDirectory));
            }

            if (File.Exists(_runtimeZipPath))
            {
                _runtimeAdvance = await _storeUpgrade.TryAdvanceRuntimeAsync(
                    _runtimeRoot, _runtimeZipPath, _dataDirectory, TryIsRunningAsync, cancellationToken);
            }

            DarlingStoreUpgrade.PinLegacyRuntimeStamp(_runtimeRoot, _logger);
            return binDirectory;
        }

        if (File.Exists(_runtimeZipPath))
        {
            /* #3908: an existing store whose runtime folder is gone (a clean reinstall of this release over a
               later one) must not get a runtime that cannot open its TimescaleDB. The swap path already refuses
               that; this is the same check for the path that extracts with nothing to swap. */
            if (DarlingStoreUpgrade.MissingTimescaleLibraries(_dataDirectory, _runtimeZipPath) is { Count: > 0 } missing)
            {
                throw new InvalidOperationException(
                    $"The store at {_dataDirectory} is on TimescaleDB {string.Join(" or ", missing)} (recorded in {Path.Combine(_dataDirectory, DarlingStoreUpgrade.TimescaleRecordFileName)}), " +
                    $"and {_runtimeZipPath} carries no libraries for it, so the runtime it would extract could not open the store. " +
                    "Install a release whose runtime carries that TimescaleDB version, or restore the pg-runtime folder that last opened this store. Nothing has been extracted or changed.");
            }

            _logger.LogInformation("Extracting the bundled Postgres runtime from {Zip} (first run)", _runtimeZipPath);
            await Task.Run(
                () => ZipFile.ExtractToDirectory(_runtimeZipPath, _runtimeRoot, overwriteFiles: true),
                cancellationToken);

            if (File.Exists(pgCtl))
            {
                /* Stamp the extraction so a later package that ships a different runtime is detectable. */
                File.WriteAllText(
                    Path.Combine(_runtimeRoot, DarlingStoreUpgrade.RuntimeStampFileName),
                    DarlingStoreUpgrade.ComputeFileHash(_runtimeZipPath));
                /* #3908: a fresh install needs the pin too. Its store is created on this runtime's TimescaleDB,
                   which a rolled-back 3.3-3.8 runtime cannot load. */
                DarlingStoreUpgrade.PinLegacyRuntimeStamp(_runtimeRoot, _logger);
                return binDirectory;
            }

            throw new InvalidOperationException(
                $"Extracted {_runtimeZipPath} but {pgCtl} is still missing — the archive does not contain pgsql\\bin. " +
                "Rebuild it with Darling\\tools\\fetch-pg-runtime.ps1 and redeploy.");
        }

        throw new InvalidOperationException(
            $"Managed Postgres runtime not found: neither {pgsqlDirectory} nor {_runtimeZipPath} exists. " +
            "Packaging builds pg-runtime.zip with Darling\\tools\\fetch-pg-runtime.ps1 and ships it beside the service binary; " +
            "put it there, or set postgres.managed = false and point postgres.connectionString at your own PostgreSQL.");
    }

    /// <summary>
    /// First-run initdb. The credential is generated and DPAPI-persisted BEFORE initdb runs: reversed, a crash after a successful initdb would
    /// leave a cluster whose password nobody knows. initdb does not clean up its partial directory when killed, which
    /// <see cref="RunInitdbWithMarkerAsync"/> and <see cref="DiscardInterruptedInitdb"/> cover (#7191).
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task InitializeClusterAsync(string binDirectory, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Initializing managed Postgres cluster in {DataDirectory} (first run)", _dataDirectory);

        var password = GeneratePassword();
        /* The SUPERUSER credential — locked to SYSTEM + Administrators + the service account, NEVER an
           interactive user (post-split the Viewer connects as admin/viewer, never darling). Created with that
           ACL, so it never carries the folder's for the moment before a harden. */
        WriteHardenedText(_credentialPath, DarlingSecrets.Protect(password));
        TryHardenCredentialFile(_credentialPath, allowInteractiveRead: false);

        /* --pwfile is the non-interactive way to hand initdb the superuser password; the file
           lives next to the (equally sensitive, DPAPI-protected) credential for its few seconds
           of life and is deleted in finally. Alphanumeric-only password, UTF8 no BOM — a BOM
           would corrupt the first (and only) line initdb reads. Same restrictive ACL: it briefly
           holds the superuser password in the clear. */
        var passwordFile = Path.Combine(ParentOf(_dataDirectory), "pg-pwfile.tmp");
        WriteHardenedText(passwordFile, password + "\n");
        TryHardenCredentialFile(passwordFile, allowInteractiveRead: false);
        try
        {
            var initDb = Path.Combine(binDirectory, "initdb.exe");
            var (exitCode, output) = await RunInitdbWithMarkerAsync(
                _dataDirectory,
                () => RunToolAsync(
                    initDb,
                    $"-D \"{_dataDirectory}\" -U {UserName} -A scram-sha-256 --pwfile=\"{passwordFile}\" -E UTF8 --locale=C --data-checksums",
                    s_initDbTimeout,
                    cancellationToken));

            if (exitCode != 0)
            {
                /* #2185: on a LOADER status, gather the evidence ourselves rather than asking the operator
                   to run two commands and report back. That thread took four exchanges and the decisive fact
                   — `initdb --version` working while the bootstrap died — only ever existed in the reporter's
                   shell. Two extra process launches on a path that has already failed fatally is free. */
                var runtimeProbe = DarlingToolExitCode.IsLoaderStatus(exitCode)
                    ? await ProbeRuntimeBinariesAsync(binDirectory, cancellationToken)
                    : string.Empty;

                throw new InvalidOperationException(
                    BuildInitDbFailureMessage(exitCode, initDb, _dataDirectory, output, runtimeProbe));
            }
        }
        finally
        {
            try
            {
                File.Delete(passwordFile);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger.LogWarning("Could not delete the temporary password file {Path} — delete it by hand", passwordFile);
            }
        }

        _logger.LogInformation("Managed Postgres cluster initialized (scram-sha-256, data checksums, UTF8/C locale)");
    }

    /// <summary>
    /// The file beside the data directory that exists while a first-run initdb is in flight, or after one was stopped. It holds the full
    /// path of its data directory (#7191), because the file name is fixed and the parent folder can be shared by other data directories.
    /// </summary>
    internal const string InitdbIncompleteMarkerFileName = "pg-initdb-incomplete.marker";

    internal static string InitdbIncompleteMarkerPath(string dataDirectory)
        => Path.Combine(ParentOf(dataDirectory), InitdbIncompleteMarkerFileName);

    /// <summary>The suffix <see cref="DiscardInterruptedInitdb"/> adds to the name of a half-made data directory it moves aside.</summary>
    internal const string InterruptedInitdbDirectorySuffix = ".interrupted-";

    /// <summary>Appended to the moved folder's name for the copy of <c>pg-credential.dpapi</c> kept beside it (#7191).</summary>
    internal const string InterruptedInitdbCredentialSuffix = ".pg-credential.dpapi";

    private static string FullDataDirectoryPath(string dataDirectory)
        => Path.TrimEndingDirectorySeparator(Path.GetFullPath(dataDirectory));

    /// <summary>
    /// Runs the first-run initdb between writing and removing <see cref="InitdbIncompleteMarkerFileName"/> (#7191). initdb writes
    /// <c>PG_VERSION</c> long before the cluster is usable and a killed initdb cannot clean up, so without the marker the next start would take
    /// the existing-cluster branch and fail on a half-made cluster for good.
    ///
    /// <para>The marker is removed only on exit code 0, so it stays on any non-zero exit and when <paramref name="runInitdb"/> throws. It is
    /// written only when the data directory is absent or empty, so a mistyped <c>postgres.dataDirectory</c> never gets one. It records the
    /// full path so <see cref="DiscardInterruptedInitdb"/> acts only on the directory this initdb was started for.</para>
    /// </summary>
    internal static async Task<(int ExitCode, string Output)> RunInitdbWithMarkerAsync(
        string dataDirectory, Func<Task<(int ExitCode, string Output)>> runInitdb)
    {
        if (Directory.Exists(dataDirectory) && Directory.EnumerateFileSystemEntries(dataDirectory).Any())
        {
            return await runInitdb();
        }

        var marker = InitdbIncompleteMarkerPath(dataDirectory);
        File.WriteAllText(marker, FullDataDirectoryPath(dataDirectory) + Environment.NewLine);
        var result = await runInitdb();

        /* Only a clean exit removes the marker. A throw skips this line, and a non-zero exit (an initdb killed from
           outside the service) keeps it so the next start sets the half-made folder aside. */
        if (result.ExitCode == 0)
        {
            File.Delete(marker);
        }

        return result;
    }

    /// <summary>
    /// A first-run initdb that never finished left <see cref="InitdbIncompleteMarkerFileName"/> naming a half-made cluster (#7191). Moves
    /// that folder aside to <c>&lt;dataDirectory&gt;.interrupted-yyyyMMddHHmmss</c> (an empty one is removed) and removes the marker so the
    /// start initializes again. A shared <c>pg-credential.dpapi</c> is copied beside it first, because the next initdb overwrites it.
    ///
    /// <para>It never deletes a non-empty folder: the marker survives every non-zero exit, so it can outlive an operator pointing
    /// <c>postgres.dataDirectory</c> at a sibling store or restoring a backup. A folder holding <c>postmaster.opts</c> or
    /// <c>backup_label</c> is a real store and is left alone, with the stale marker deleted.</para>
    ///
    /// <para>Acts only when the marker names exactly this directory (full paths, case-insensitive on Windows only). Another directory or an
    /// unreadable path leaves the marker with one warning. When the move throws, the marker stays and the start fails with the reason.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static void DiscardInterruptedInitdb(string dataDirectory, ILogger logger)
    {
        var marker = InitdbIncompleteMarkerPath(dataDirectory);
        if (!File.Exists(marker))
        {
            return;
        }

        var full = FullDataDirectoryPath(dataDirectory);
        string? named = null;
        try
        {
            var text = File.ReadLines(marker).FirstOrDefault()?.Trim();
            if (!string.IsNullOrEmpty(text) && Path.IsPathFullyQualified(text))
            {
                named = FullDataDirectoryPath(text);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            named = null;
        }

        var comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        if (named is null || !string.Equals(named, full, comparison))
        {
            logger.LogWarning(
                "The first-run initdb marker {Marker} {Names}, not {DataDirectory}, so it was left in place and nothing was touched. Delete the marker file once you have checked it is stale",
                marker,
                named is null ? "does not name a readable data directory" : "names " + named,
                dataDirectory);
            return;
        }

        if (Directory.Exists(full))
        {
            if (Directory.EnumerateFileSystemEntries(full).Any())
            {
                /* The marker alone does not prove the folder is half-made: an operator can restore a store backup
                   into it after the failed run. initdb's bootstrap and single-user steps never write
                   postmaster.opts (the postmaster does, on its first start), and a pg_basebackup copy leaves that
                   file out but carries backup_label. Either file means a real store, so it is kept as it is. */
                var keepFile = InterruptedInitdbStoreEvidenceFiles.FirstOrDefault(name => File.Exists(Path.Combine(full, name)));
                if (keepFile is not null)
                {
                    logger.LogWarning(
                        "The first-run initdb marker {Marker} named {DataDirectory}, but that folder holds {EvidenceFile}, which a half-made initdb folder never has, so it is a real store. The marker was stale: it was deleted and the folder was left as it is",
                        marker, dataDirectory, keepFile);
                    File.Delete(marker);
                    return;
                }

                var aside = full + InterruptedInitdbDirectorySuffix + DateTime.Now.ToString("yyyyMMddHHmmss", System.Globalization.CultureInfo.InvariantCulture);

                /* InitializeClusterAsync writes a new superuser credential over pg-credential.dpapi in the shared
                   parent before initdb runs, so the moved folder would lose the password that opens it. Copy the
                   file beside the moved folder first: a failed copy throws here with the marker kept and nothing
                   moved. */
                string? credentialCopy = null;
                var credential = CredentialPathFor(full);
                if (File.Exists(credential))
                {
                    credentialCopy = aside + InterruptedInitdbCredentialSuffix;
                    /* Written through the hardened create (#7363): File.Copy gives the copy the access of the folder it
                       lands in, which under a drive root the service does not lock is the drive's, and this is the superuser
                       credential. The create refuses an existing file, like the copy it replaces (overwrite: false). */
                    var credentialBytes = File.ReadAllBytes(credential);
                    using var copy = DarlingFileSecurity.CreateHardenedFile(credentialCopy, allowInteractiveRead: false);
                    copy.Write(credentialBytes);
                }

                logger.LogWarning(
                    "A previous first-run initdb for {DataDirectory} did not finish (it was stopped or timed out). Moving the half-made data directory to {MovedTo} and initializing again. The moved folder can be deleted once you have checked it. If it is actually a store you restored, it holds no postmaster.opts or backup_label; its superuser credential was copied to {CredentialCopy}, so to use it again, stop the service, put the folder back and copy that file over {Credential}",
                    dataDirectory, aside, credentialCopy ?? "(none: there was no credential file)", credential);
                Directory.Move(full, aside);
            }
            else
            {
                Directory.Delete(full);
            }
        }

        File.Delete(marker);
    }

    /// <summary>
    /// The first-run initdb failure as an operator reads it (#2186). The leading clause stays fixed so field reports stay searchable. After
    /// it come the decoded exit code, the loader diagnosis when Windows set that code, and an <c>Output:</c> field that says it is empty
    /// BECAUSE the process was killed.
    /// </summary>
    internal static string BuildInitDbFailureMessage(
        int exitCode, string exePath, string dataDirectory, string output, string runtimeProbe = "")
        => $"initdb failed (exit code {DarlingToolExitCode.Describe(exitCode)}) for {dataDirectory}." +
           DarlingToolExitCode.Diagnose(exitCode, exePath) +
           runtimeProbe +
           $"\nOutput:\n{DarlingToolExitCode.FormatOutput(output, exitCode)}";

    /// <summary>
    /// Asks each of the two binaries for its version and reports which one could not load (#2185). Never throws and never blocks
    /// meaningfully, since it runs on a path that has already failed fatally and must not replace the precise initdb failure: every fault
    /// resolves to the empty string. <c>--version</c> loads the binary and its dependency chain without touching the data directory or port.
    /// </summary>
    private static async Task<string> ProbeRuntimeBinariesAsync(string binDirectory, CancellationToken cancellationToken)
    {
        try
        {
            /* The order matters for the reader, not the logic: initdb is what failed, postgres is the
               hypothesis. Both are probed even when the first one loads, because "both loaded" is itself a
               finding — it rules out a permanently missing dependency and redirects to the event log. */
            var (initDbCode, _) = await RunToolAsync(
                Path.Combine(binDirectory, "initdb.exe"), "--version", s_versionProbeTimeout, cancellationToken);
            var (postgresCode, _) = await RunToolAsync(
                Path.Combine(binDirectory, "postgres.exe"), "--version", s_versionProbeTimeout, cancellationToken);

            return DarlingToolExitCode.DescribeRuntimeProbe(initDbCode, postgresCode);
        }
        catch (Exception)
        {
            /* Deliberately unfiltered. See the summary: the caller is composing a fatal message and there is
               no fault here worth surfacing over the failure that is already being reported. */
            return string.Empty;
        }
    }
}
