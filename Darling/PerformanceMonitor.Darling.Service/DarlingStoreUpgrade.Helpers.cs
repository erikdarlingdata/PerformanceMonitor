/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

internal sealed partial class DarlingStoreUpgrade
{
    /* ============================ pure helpers (unit-tested) ============================ */

    /// <summary>
    /// Parses the major from a tool's <c>--version</c> line ("pg_ctl (PostgreSQL) 18.4" =&gt; 18), including "18beta1" and
    /// a bare "18". Null when nothing parses: guessing a major points 18 binaries at a 17 data directory.
    /// </summary>
    internal static int? ParsePostgresMajor(string? versionOutput)
    {
        if (string.IsNullOrWhiteSpace(versionOutput))
        {
            return null;
        }

        /* Walk to the LAST parenthesised group's tail — the version always trails the product name — then
           take the leading digit run of the first token that starts with a digit. */
        foreach (var token in versionOutput.Split(new[] { ' ', '\t', '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            if (token.Length == 0 || !char.IsDigit(token[0]))
            {
                continue;
            }

            var digits = 0;
            while (digits < token.Length && char.IsDigit(token[digits]))
            {
                digits++;
            }

            if (int.TryParse(token[..digits], NumberStyles.None, CultureInfo.InvariantCulture, out var major) && major > 0)
            {
                return major;
            }
        }

        return null;
    }

    /// <summary>
    /// Parses major.minor from a <c>--version</c> line or a bare "17.10". A beta/rc or bare major yields null. The result is
    /// always two parts so "18.6" and "18.6.0" compare equal.
    /// </summary>
    internal static Version? ParsePostgresVersion(string? versionOutput)
    {
        if (string.IsNullOrWhiteSpace(versionOutput))
        {
            return null;
        }

        foreach (var token in versionOutput.Split(new[] { ' ', '\t', '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
        {
            if (!char.IsDigit(token[0]))
            {
                continue;
            }

            var length = 0;
            while (length < token.Length && (char.IsDigit(token[length]) || token[length] == '.'))
            {
                length++;
            }

            return Version.TryParse(token[..length].TrimEnd('.'), out var version) && version.Major > 0
                ? new Version(version.Major, version.Minor)
                : null;
        }

        return null;
    }

    /// <summary>
    /// Whether an extracted runtime with no stamp IS the shipped package. When either PostgreSQL minor cannot be read,
    /// only TimescaleDB is compared (#3906).
    /// </summary>
    internal static bool ExtractedRuntimeMatchesPackage(
        Version? installedPostgres, Version? packagePostgres, string? installedTimescale, string? packageTimescale)
        => (installedPostgres is null || packagePostgres is null || installedPostgres == packagePostgres)
           && string.Equals(installedTimescale, packageTimescale, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The major recorded in a data directory's <c>PG_VERSION</c> (a bare "17"). Same refuse-on-garbage
    /// posture as <see cref="ParsePostgresMajor"/>.
    /// </summary>
    internal static int? ParseDataDirectoryMajor(string? pgVersionFileContent)
        => ParsePostgresMajor(pgVersionFileContent?.Trim());

    /// <summary>
    /// The <c>default_version</c> in a runtime's <c>share\extension\timescaledb.control</c>: the version the bundled
    /// library is named for, and the version the old cluster's extension must be bridged TO.
    /// </summary>
    internal static string? ParseTimescaleDefaultVersion(string? controlFileText)
    {
        if (string.IsNullOrWhiteSpace(controlFileText))
        {
            return null;
        }

        foreach (var rawLine in controlFileText.Split('\n'))
        {
            var line = rawLine.Trim();
            if (line.StartsWith('#')
                || !line.StartsWith("default_version", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var equals = line.IndexOf('=');
            if (equals < 0)
            {
                continue;
            }

            var value = line[(equals + 1)..].Trim().Trim('\'', '"').Trim();
            return value.Length == 0 ? null : value;
        }

        return null;
    }

    /// <summary>How pg_upgrade should move the data files, and why.</summary>
    internal enum FileTransferMode
    {
        /// <summary>The safe default: the old cluster survives the upgrade completely intact.</summary>
        Copy,

        /// <summary>Hard links — fast and nearly free on space, but the old cluster is unusable once the
        /// new one starts, so there is no rollback but a restore from backup.</summary>
        Link,

        /// <summary>Neither is safe on this volume — do not upgrade, keep running the old major.</summary>
        Abort,
    }

    internal sealed record TransferDecision(FileTransferMode Mode, string Reason);

    /// <summary>
    /// Chooses the pg_upgrade transfer mode from measured space: copy, else hard links (a loud downgrade, no rollback), else
    /// abort. <paramref name="dataDirectoryMeasured"/> false makes <paramref name="dataDirectoryBytes"/> a floor, so copy is off.
    /// </summary>
    internal static TransferDecision DecideTransferMode(long dataDirectoryBytes, long freeBytes, bool hardLinksSupported, bool dataDirectoryMeasured)
    {
        var copyNeeds = dataDirectoryBytes + dataDirectoryBytes + CopyHeadroomSlackBytes;
        if (dataDirectoryMeasured && freeBytes >= copyNeeds)
        {
            return new TransferDecision(
                FileTransferMode.Copy,
                $"{FormatBytes(freeBytes)} free covers the {FormatBytes(copyNeeds)} a copy needs (data {FormatBytes(dataDirectoryBytes)} x2 + 1 GB slack)");
        }

        var shortfall = dataDirectoryMeasured
            ? $"only {FormatBytes(freeBytes)} free (a copy needs {FormatBytes(copyNeeds)})"
            : $"the data directory could not be fully measured (at least {FormatBytes(dataDirectoryBytes)}), so the room a copy needs is unknown";

        /* Link mode still writes a fresh cluster's catalogs and the copied non-relation files; a tenth of
           the data directory plus the slack is a deliberately conservative floor for that. */
        var linkNeeds = (dataDirectoryBytes / 10) + CopyHeadroomSlackBytes;
        if (!hardLinksSupported)
        {
            return new TransferDecision(
                FileTransferMode.Abort,
                $"{shortfall} and this volume does not support hard links, so link mode is unavailable");
        }

        if (freeBytes >= linkNeeds)
        {
            return new TransferDecision(
                FileTransferMode.Link,
                $"{shortfall} — falling back to hard-link mode, which does NOT leave a rollback copy");
        }

        return new TransferDecision(
            FileTransferMode.Abort,
            $"only {FormatBytes(freeBytes)} free — not even hard-link mode's {FormatBytes(linkNeeds)} is available");
    }

    internal static string FormatBytes(long bytes)
    {
        if (bytes >= 1024L * 1024 * 1024)
        {
            return string.Create(CultureInfo.InvariantCulture, $"{bytes / (1024.0 * 1024 * 1024):0.#} GB");
        }

        return string.Create(CultureInfo.InvariantCulture, $"{bytes / (1024.0 * 1024):0.#} MB");
    }

    /// <summary>The locale/encoding/checksum identity of an existing cluster, read from it rather than assumed.</summary>
    internal sealed record ClusterIdentity(
        string Encoding,
        string Collate,
        string Ctype,
        string? LocaleProvider,
        string? Locale,
        bool DataChecksums);

    /// <summary>
    /// Builds the <c>initdb</c> arguments that reproduce <paramref name="identity"/>. Every knob is explicit because defaults
    /// move: PostgreSQL 18 enables data checksums and pg_upgrade refuses a mismatch.
    /// </summary>
    internal static string BuildInitDbArguments(
        string newDataDirectory, string userName, string passwordFilePath, ClusterIdentity identity, int newMajor)
    {
        var builder = new StringBuilder();
        builder.Append("-D \"").Append(newDataDirectory).Append('"');
        builder.Append(" -U ").Append(userName);
        builder.Append(" -A scram-sha-256");
        builder.Append(" --pwfile=\"").Append(passwordFilePath).Append('"');
        builder.Append(" -E ").Append(identity.Encoding);

        switch (identity.LocaleProvider)
        {
            case "i":
                builder.Append(" --locale-provider=icu");
                if (!string.IsNullOrWhiteSpace(identity.Locale))
                {
                    builder.Append(" --icu-locale=").Append(identity.Locale);
                }

                break;

            case "b":
                builder.Append(" --locale-provider=builtin");
                if (!string.IsNullOrWhiteSpace(identity.Locale))
                {
                    builder.Append(" --builtin-locale=").Append(identity.Locale);
                }

                break;

            case "c":
                builder.Append(" --locale-provider=libc");
                break;

            default:
                /* Unknown/absent provider column (a cluster older than the provider split): let the
                   lc-collate/lc-ctype pair below carry the locale, which is what those clusters used. */
                break;
        }

        /* Always explicit, for every provider: even ICU and builtin clusters carry an LC_COLLATE/LC_CTYPE
           pair that pg_upgrade compares. */
        builder.Append(" --lc-collate=").Append(identity.Collate);
        builder.Append(" --lc-ctype=").Append(identity.Ctype);

        if (identity.DataChecksums)
        {
            builder.Append(" --data-checksums");
        }
        else if (newMajor >= 18)
        {
            /* --no-data-checksums exists only from 18, which is also the first major whose default is ON,
               so an older new-cluster needs no flag to land checksum-less. */
            builder.Append(" --no-data-checksums");
        }

        return builder.ToString();
    }

    /// <summary>
    /// Server options pg_upgrade passes to BOTH clusters. <c>-c</c> outranks the store's postgresql.conf.
    /// <c>max_background_workers=0</c> avoids a scheduler/restore deadlock on <c>template0</c> (timescale/timescaledb#1593).
    /// <c>listen_addresses=localhost</c>: pg_upgrade connects by name, which resolves to <c>::1</c> first, while the managed
    /// conf binds only <c>127.0.0.1</c>. Autoprewarm off (#13984): a short start has no use for the store's cached pages.
    /// </summary>
    internal const string QuiesceTimescaleServerOptions =
        "-c timescaledb.max_background_workers=0 -c listen_addresses=localhost -c pg_prewarm.autoprewarm=off";

    /// <summary>
    /// The ports pg_upgrade's throwaway old/new postmasters run on. They differ from each other and from the store's port so
    /// a leftover postmaster cannot answer for the wrong cluster.
    /// </summary>
    internal const int UpgradeOldClusterPort = 55432;
    internal const int UpgradeNewClusterPort = 55433;

    /// <summary>
    /// Which of <paramref name="ports"/> already have a listener among <paramref name="activeListeners"/>.
    /// PURE, so the decision is pinned by tests rather than by whatever happens to be bound on a dev box.
    /// </summary>
    internal static IReadOnlyList<int> FindOccupiedPorts(IEnumerable<IPEndPoint> activeListeners, params int[] ports)
    {
        var occupied = new List<int>();
        var listening = new HashSet<int>();
        foreach (var endpoint in activeListeners)
        {
            listening.Add(endpoint.Port);
        }

        foreach (var port in ports)
        {
            if (listening.Contains(port))
            {
                occupied.Add(port);
            }
        }

        return occupied;
    }

    /// <summary>
    /// Refuses to start pg_upgrade when either private port has a listener, most likely a postmaster left by a timed-out
    /// run (<see cref="s_pgUpgradeTimeout"/>, and <see cref="TryStopAsync"/> stops only the store's cluster).
    /// </summary>
    private void AssertUpgradePortsFree()
    {
        IPEndPoint[] listeners;
        try
        {
            listeners = System.Net.NetworkInformation.IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners();
        }
        catch (Exception ex) when (ex is NetworkInformationException or PlatformNotSupportedException)
        {
            /* Cannot enumerate listeners — do not block the upgrade on a diagnostic we could not run. */
            _logger.LogWarning("Could not check whether the upgrade ports are free ({Message}); continuing.", ex.Message);
            return;
        }

        var occupied = FindOccupiedPorts(listeners, UpgradeOldClusterPort, UpgradeNewClusterPort);
        if (occupied.Count == 0)
        {
            return;
        }

        throw new InvalidOperationException(
            $"port {string.Join(" and ", occupied)} already has a listener, and pg_upgrade needs " +
            $"{UpgradeOldClusterPort} and {UpgradeNewClusterPort} to itself for the clusters it starts. " +
            "Something else is bound there — most likely a postmaster left behind by an interrupted upgrade. " +
            "Stop it (or reboot) and restart the service; the store keeps running on its current major meanwhile. " +
            "Continuing would let pg_upgrade inspect that process's cluster instead of this store's, which it " +
            "cannot detect and which would produce a wrong answer with no error to act on.");
    }

    /// <summary>
    /// The pg_upgrade command line. <c>--check</c> is a dry run. <c>-o</c>/<c>-O</c> carry <paramref name="serverOptions"/>
    /// to the old and new clusters.
    /// </summary>
    internal static string BuildPgUpgradeArguments(
        string oldBinDirectory,
        string newBinDirectory,
        string oldDataDirectory,
        string newDataDirectory,
        string userName,
        FileTransferMode mode,
        bool checkOnly,
        int jobs,
        /* REQUIRED, no default. Omitting it silently reproduces the loopback hang and the compiler would not
           say a word — a third call site that forgets is exactly how this regresses. Callers that genuinely
           want no server options pass null explicitly, which is a decision a reviewer can see. */
        string? serverOptions)
    {
        var builder = new StringBuilder();
        builder.Append("--old-bindir \"").Append(oldBinDirectory).Append('"');
        builder.Append(" --new-bindir \"").Append(newBinDirectory).Append('"');
        builder.Append(" --old-datadir \"").Append(oldDataDirectory).Append('"');
        builder.Append(" --new-datadir \"").Append(newDataDirectory).Append('"');
        builder.Append(" --username ").Append(userName);

        /* Never the default 50432 — see UpgradeOldClusterPort. */
        builder.Append(" --old-port ").Append(UpgradeOldClusterPort.ToString(CultureInfo.InvariantCulture));
        builder.Append(" --new-port ").Append(UpgradeNewClusterPort.ToString(CultureInfo.InvariantCulture));

        if (mode == FileTransferMode.Link)
        {
            builder.Append(" --link");
        }

        if (checkOnly)
        {
            builder.Append(" --check");
        }
        else if (jobs > 1)
        {
            /* Jobs only help the real pass; --check does no file work. */
            builder.Append(" --jobs ").Append(jobs.ToString(CultureInfo.InvariantCulture));
        }

        if (!string.IsNullOrWhiteSpace(serverOptions))
        {
            /* -o = the OLD cluster's postmaster, -O = the NEW one. Both, because pg_upgrade starts both
               and the setting has to hold on whichever side is being connected to. Quoted as one argument;
               the value itself must contain no interior double quotes (the builders here never emit any). */
            builder.Append(" -o \"").Append(serverOptions).Append('"');
            builder.Append(" -O \"").Append(serverOptions).Append('"');
        }

        return builder.ToString();
    }

    /* ============================ runtime stamp + swap ============================ */

    /// <summary>SHA256 of a file as lowercase hex — the runtime zip's identity.</summary>
    internal static string ComputeFileHash(string path)
    {
        using var stream = File.OpenRead(path);
        using var sha = System.Security.Cryptography.SHA256.Create();
        return Convert.ToHexString(sha.ComputeHash(stream)).ToLowerInvariant();
    }

    internal static string PreviousRuntimeRootFor(string runtimeRoot)
        => Path.TrimEndingDirectorySeparator(Path.GetFullPath(runtimeRoot)) + PreviousRuntimeSuffix;

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool CreateHardLinkW(string lpFileName, string lpExistingFileName, IntPtr lpSecurityAttributes);

    /// <summary>
    /// Whether <paramref name="directory"/>'s volume supports hard links, answered by making one: ReFS and some
    /// network volumes report plausibly and then refuse. Never throws, an unanswerable probe is a "no".
    /// </summary>
    internal static bool SupportsHardLinks(string directory)
    {
        var source = Path.Combine(directory, $"pm-hardlink-probe-{Guid.NewGuid():N}.tmp");
        var link = source + ".link";
        try
        {
            File.WriteAllText(source, "probe");
            var created = CreateHardLinkW(link, source, IntPtr.Zero);
            return created && File.Exists(link);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or NotSupportedException)
        {
            return false;
        }
        finally
        {
            TryDeleteFile(link);
            TryDeleteFile(source);
        }
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* A probe leftover is harmless. */
        }
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GetDiskFreeSpaceExW(
        string lpDirectoryName, out ulong lpFreeBytesAvailableToCaller, out ulong lpTotalNumberOfBytes, out ulong lpTotalNumberOfFreeBytes);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool GetVolumePathNameW(
        string lpszFileName, [Out] char[] lpszVolumePathName, uint cchBufferLength);

    /// <summary>MAX_PATH: the least room <see cref="ResolveVolumeMountPoint"/> gives <c>GetVolumePathNameW</c> for its answer.</summary>
    private const int VolumePathBufferFloor = 260;

    /// <summary>ERROR_ACCESS_DENIED: what <c>GetDiskFreeSpaceExW</c> answers for a folder the caller holds no right on.</summary>
    private const int ErrorAccessDenied = 5;

    /// <summary>
    /// The bytes this process may still write on the volume holding <paramref name="directory"/> (a quota counts). Not
    /// <see cref="DriveInfo"/>, which is wrong for a folder-mounted volume. Throws when the volume cannot be read.
    /// </summary>
    internal static long ReadAvailableFreeBytes(string directory)
        => ReadVolumeSpace(directory).AvailableFreeBytes;

    /// <summary>
    /// Free and total bytes of the volume holding <paramref name="directory"/>, from ONE <c>GetDiskFreeSpaceExW</c> call.
    /// Only "access denied" falls back to the mount point (<see cref="ResolveVolumeMountPoint"/>). Any other failure throws
    /// <see cref="IOException"/>. Windows only.
    /// </summary>
    internal static (long AvailableFreeBytes, long TotalBytes) ReadVolumeSpace(string directory)
        => ReadVolumeSpaceVia(directory, ReadDirectorySpace, ResolveVolumeMountPoint, ReadMountPointSpace);

    /// <summary><see cref="ReadVolumeSpace"/> with replaceable steps for tests. Only a <c>null</c> directory answer goes on to the mount point.</summary>
    internal static (long AvailableFreeBytes, long TotalBytes) ReadVolumeSpaceVia(
        string directory,
        Func<string, (long AvailableFreeBytes, long TotalBytes)?> readDirectorySpace,
        Func<string, string> resolveMountPoint,
        Func<string, (long AvailableFreeBytes, long TotalBytes)> readMountPointSpace)
        => readDirectorySpace(directory) ?? readMountPointSpace(resolveMountPoint(directory));

    /// <summary>
    /// The root of the volume holding <paramref name="directory"/>. <c>GetVolumePathNameW</c> answers without opening the
    /// directory. A missing directory is refused, since the API would name the nearest existing folder's volume.
    /// </summary>
    internal static string ResolveVolumeMountPoint(string directory)
    {
        var path = Path.GetFullPath(directory);

        try
        {
            _ = File.GetAttributes(path);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            throw new IOException(
                $"Could not read the free space of the volume that holds {path}: the directory is not there.", ex);
        }
        catch (UnauthorizedAccessException)
        {
            /* Closed to this caller, but it is there, and which volume it is on does not depend on the caller's access. */
        }

        var buffer = new char[Math.Max(path.Length, VolumePathBufferFloor) + 1];
        if (!GetVolumePathNameW(path, buffer, (uint)buffer.Length))
        {
            throw new IOException(
                $"Could not find the volume that holds {path} (Win32 error {Marshal.GetLastPInvokeError()}).");
        }

        var length = Array.IndexOf(buffer, '\0');
        return length < 0 ? new string(buffer) : new string(buffer, 0, length);
    }

    /// <summary>
    /// The volume space asked of the directory itself, or <c>null</c> on "access denied", the one answer
    /// <see cref="ReadVolumeSpaceVia"/> goes on from. Any other failure throws <see cref="IOException"/>.
    /// </summary>
    private static (long AvailableFreeBytes, long TotalBytes)? ReadDirectorySpace(string directory)
    {
        var path = WithTrailingSeparator(Path.GetFullPath(directory));

        if (TryQueryVolumeSpace(path, out var space, out var win32Error))
        {
            return space;
        }

        if (win32Error == ErrorAccessDenied)
        {
            return null;
        }

        throw new IOException(
            $"Could not read the free space of the volume that holds {path} (Win32 error {win32Error}).");
    }

    private static (long AvailableFreeBytes, long TotalBytes) ReadMountPointSpace(string mountPoint)
    {
        var path = WithTrailingSeparator(mountPoint);

        if (!TryQueryVolumeSpace(path, out var space, out var win32Error))
        {
            throw new IOException(
                $"Could not read the free space of the volume mounted at {path} (Win32 error {win32Error}).");
        }

        return space;
    }

    /// <summary>A trailing separator is what the Win32 call wants for a UNC path and harmless for a local one.</summary>
    private static string WithTrailingSeparator(string path)
        => Path.EndsInDirectorySeparator(path) ? path : path + Path.DirectorySeparatorChar;

    /// <summary>The one <c>GetDiskFreeSpaceExW</c> call, with the Win32 error read straight after it.</summary>
    private static bool TryQueryVolumeSpace(
        string path, out (long AvailableFreeBytes, long TotalBytes) space, out int win32Error)
    {
        if (GetDiskFreeSpaceExW(path, out var availableToCaller, out var totalBytes, out _))
        {
            space = (ClampToLong(availableToCaller), ClampToLong(totalBytes));
            win32Error = 0;
            return true;
        }

        space = default;
        win32Error = Marshal.GetLastPInvokeError();
        return false;
    }

    private static long ClampToLong(ulong value) => value > long.MaxValue ? long.MaxValue : (long)value;

    /// <summary>
    /// Total bytes of every file under <paramref name="directory"/>; unreadable entries are skipped. Walks
    /// <see cref="DirectoryInfo"/> because its entries carry the size, where <c>new FileInfo(path).Length</c> costs a call per file (#1770).
    /// </summary>
    internal static long MeasureDirectoryBytes(string directory)
        => MeasureDirectoryBytes(directory, deadline: null, out _);

    /// <summary>
    /// <see cref="MeasureDirectoryBytes(string)"/> with a wall-clock ceiling. <paramref name="complete"/> is false when
    /// <paramref name="deadline"/> or an error ended the walk, so a caller can say "at least".
    /// </summary>
    internal static long MeasureDirectoryBytes(string directory, DateTime? deadline, out bool complete)
    {
        var measurement = MeasureWalk(directory, deadline, diagnose: false);
        complete = measurement.Complete;
        return measurement.Bytes;
    }

    /// <summary>
    /// What a size walk established. A deadline stop is not <see cref="Complete"/> and has no error, so "at least" differs from
    /// "could not be read" (#11675).
    /// </summary>
    /// <param name="Bytes">Total up to where the walk ended, a floor unless <paramref name="Complete"/>.</param>
    /// <param name="Complete">True when the walk reached the end of the directory.</param>
    /// <param name="ErrorType">Exception type name that ended the walk, or null.</param>
    /// <param name="ErrorDirectory">Directory being enumerated when the error struck, or null if unknown.</param>
    internal sealed record DirectoryMeasurement(long Bytes, bool Complete, string? ErrorType, string? ErrorDirectory)
    {
        /// <summary>True when an error, not the deadline, ended the walk.</summary>
        internal bool EndedOnError => ErrorType is not null;
    }

    /// <summary>
    /// <see cref="MeasureDirectoryBytes(string, DateTime?, out bool)"/> that also says why an incomplete walk stopped. On an
    /// error a second walk shares <paramref name="deadline"/> to find the failing directory (#11679).
    /// </summary>
    internal static DirectoryMeasurement MeasureDirectory(string directory, DateTime? deadline)
        => MeasureWalk(directory, deadline, diagnose: true);

    /// <summary>The most directories the error-location probe opens before it gives up and names none. The probe
    /// also gives up at the walk's deadline (#11679).</summary>
    private const int MaxProbedDirectories = 10_000;

    private static DirectoryMeasurement MeasureWalk(string directory, DateTime? deadline, bool diagnose)
    {
        long total = 0;
        var complete = true;
        string? errorType = null;
        string? errorDirectory = null;
        var checkedFiles = 0;
        try
        {
            foreach (var file in new DirectoryInfo(directory).EnumerateFiles("*", SearchOption.AllDirectories))
            {
                /* DateTime.UtcNow per file would itself be a cost on a walk this size; every 512 entries is
                   often enough to bound the overrun to a fraction of the budget. */
                if (deadline is not null && ++checkedFiles % 512 == 0 && DateTime.UtcNow > deadline.Value)
                {
                    complete = false;
                    break;
                }

                try
                {
                    total += file.Length;
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    /* A file that vanished mid-walk does not change the order of magnitude. */
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* An error ends the enumeration, so what was added up is a floor, not the size: reported as
               incomplete, the same as a walk the deadline cut short. A caller that wants an order of
               magnitude can still use the total; the upgrade's headroom check must not, because a floor
               that passes its slack is how a copy fills the disk. */
            complete = false;
            errorType = ex.GetType().Name;
            errorDirectory = diagnose ? FindUnreadableDirectory(directory, deadline) : null;
        }

        return new DirectoryMeasurement(total, complete, errorType, errorDirectory);
    }

    /// <summary>
    /// The first directory under <paramref name="root"/> that cannot be enumerated, found breadth first, or null past
    /// <see cref="MaxProbedDirectories"/> or <paramref name="deadline"/> (#11679). A reparse point is opened, not descended, so a junction loop cannot hold it.
    /// </summary>
    private static string? FindUnreadableDirectory(string root, DateTime? deadline)
    {
        var pending = new Queue<(string Path, bool Descend)>();
        pending.Enqueue((root, true));
        var opened = 0;

        while (pending.Count > 0 && opened++ < MaxProbedDirectories)
        {
            if (deadline is not null && DateTime.UtcNow > deadline.Value)
            {
                return null;
            }

            var (current, descend) = pending.Dequeue();
            try
            {
                var info = new DirectoryInfo(current);
                if (!descend)
                {
                    _ = info.EnumerateFileSystemInfos().FirstOrDefault();
                    continue;
                }

                foreach (var sub in info.EnumerateDirectories())
                {
                    pending.Enqueue((sub.FullName, (sub.Attributes & FileAttributes.ReparsePoint) == 0));
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return current;
            }
        }

        return null;
    }

    /// <summary>
    /// The fragment naming an error-ended walk, such as <c>UnauthorizedAccessException at C:\x</c>. When the probe found no
    /// directory, the walk's root stands in with "under".
    /// </summary>
    internal static string DescribeWalkError(DirectoryMeasurement measurement, string measuredDirectory)
        => measurement.ErrorDirectory is { } place
            ? $"{measurement.ErrorType} at {place}"
            : $"{measurement.ErrorType} under {measuredDirectory}";

    /// <summary>
    /// The phrase after "holding" in a summary over measured directories: the total, "at least" when the budget cut a walk
    /// short, or "could not be read" naming the first error. All walks failing is never "at least 0" (#11679).
    /// </summary>
    internal static string DescribeTotalSize(IEnumerable<(string Path, DirectoryMeasurement Walk)> measurements)
    {
        long total = 0;
        var allMeasured = true;
        var unreadable = 0;
        string? firstError = null;
        foreach (var (path, walk) in measurements)
        {
            total += walk.Bytes;
            allMeasured &= walk.Complete;
            if (walk.EndedOnError)
            {
                unreadable++;
                firstError ??= DescribeWalkError(walk, path);
            }
        }

        if (unreadable == 0)
        {
            return (allMeasured ? string.Empty : "at least ") + FormatBytes(total);
        }

        var size = total == 0 ? "an unknown amount" : "at least " + FormatBytes(total);
        return $"{size} (counting only what could be read: the size of {unreadable} of them could not be read, {firstError})";
    }
}
