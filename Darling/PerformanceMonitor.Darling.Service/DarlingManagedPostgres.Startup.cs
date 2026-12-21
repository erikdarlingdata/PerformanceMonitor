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
