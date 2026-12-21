/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Amazon;
using Amazon.RDS;
using Amazon.RDS.Model;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Fetches PostgreSQL server-log text from the RDS API, for targets with no filesystem to read (#2538).
/// <c>auto_explain</c> writes plans only to the server log. Aurora and RDS have no <c>pg_read_server_files</c>, so the log is
/// reachable only through <c>DownloadDBLogFilePortion</c>. It holds no credentials: the SDK's default chain finds the
/// instance profile the service runs under.
///
/// <para>RDS returns a position to resume from. It is held in memory per process and the ingestors save it to
/// <c>collect.collector_state</c> (<see cref="RdsResumeStore"/>, #4704) after each chunk's rows are stored, and restore it
/// before a server's first read. A position that cannot be resumed falls back to the last <see cref="FirstReadLines"/> lines of
/// the newest file (<see cref="LogChunk.ResumeFileMissing"/>). Re-reading is harmless: plan rows dedup on (queryid, plan_hash),
/// deadlocks on <c>deadlock_hash</c> and log events on <c>raw_line_hash</c>.</para>
///
/// <para>The position names ONE file, and RDS rotates the log (hourly by default). When the newest file is not the marked
/// one, the read finishes the marked file first (<see cref="LogChunk.ReadAgain"/>), then moves to the start of the newest
/// (<see cref="ResumeMarker.NextKey"/>). Files that rotated in between are counted, not read (<see cref="LogChunk.FilesSkipped"/>).</para>
///
/// <para>The marker moves only when the caller says so (<see cref="CommitResume"/>). The transport is consume-once, so a marker
/// advanced inside the fetch would turn any later failure into data loss, while one advanced after the write can at worst
/// re-store a window the store tolerates. The saved position follows the same order.</para>
/// </summary>
public sealed class RdsLogSource
{
    /// <summary>
    /// How much of a log file to take on the FIRST read of a target, before any marker exists. Bounded because #2565
    /// measured 772 MB of log in twenty seconds at capture-everything.
    /// </summary>
    internal const int FirstReadLines = 10_000;

    /// <summary>
    /// #4708: the most reads one ingest cycle makes while <see cref="LogChunk.ReadAgain"/> is set. Bounded so a large old
    /// file cannot hold a cycle: the position stays where the last committed pass left it.
    /// </summary>
    public const int MaxPassesPerCycle = 4;

    /// <summary>
    /// #4708: the most pages of <c>DescribeDBLogFiles</c> one listing reads. Bounded so an instance with an unreasonable
    /// number of files, or a service that never stops handing out Markers, cannot hold a cycle: the read goes on with the
    /// files it has and logs a Warning that the listing was cut short.
    /// </summary>
    internal const int MaxLogListingPages = 20;

    /// <summary>
    /// #4708: runs <paramref name="pass"/> (one fetch, store and commit) again while it reports
    /// <see cref="LogChunk.ReadAgain"/>, at most <see cref="MaxPassesPerCycle"/> times, adding the outcomes. A pass
    /// that throws ends the cycle with the earlier passes stored and committed.
    /// </summary>
    public static async Task<RdsIngestOutcome> RunPassesAsync(Func<Task<(RdsIngestOutcome Outcome, bool ReadAgain)>> pass)
    {
        ArgumentNullException.ThrowIfNull(pass);

        var total = RdsIngestOutcome.NotReached;

        for (var attempt = 1; attempt <= MaxPassesPerCycle; attempt++)
        {
            var (outcome, readAgain) = await pass();
            total = attempt == 1 ? outcome : total.Plus(outcome);

            if (!readAgain)
            {
                break;
            }
        }

        return total;
    }

    /// <summary>
    /// How much newer (ms since epoch, the SDK's unit) the newest stderr file's <c>LastWritten</c> must be than the newest
    /// <c>.csv</c>'s before the csvlog route treats the <c>.csv</c> listing as stale and throws
    /// <see cref="PgNoCsvlogFileException"/>.
    /// </summary>
    private const long StaleCsvThresholdMs = 5 * 60 * 1000;

    /// <summary>
    /// Which of an instance's PostgreSQL log files a read is for (#4053 part c1). RDS writes <c>csvlog</c> output as the
    /// stderr file's name with <c>.csv</c> appended, so both share one <c>DescribeDBLogFiles</c> listing. The resume
    /// marker is keyed by (instance, file name), so the csv file gets its own.
    /// </summary>
    public enum LogFileKind
    {
        /// <summary>The default stderr-format file — today's only caller, and every caller but the
        /// csvlog-aware log-event ingestor.</summary>
        Stderr,

        /// <summary>The <c>.csv</c> sibling <c>csvlog</c> writes beside the stderr file, read only when
        /// the caller already knows the target's <c>log_destination</c> includes it.</summary>
        Csv,
    }

    /// <summary>
    /// #5003: guards <see cref="_markers"/> and <see cref="_staleSinceUtc"/>. One source serves every RDS target of a
    /// collector and their runs overlap: concurrent walks threw "Collection was modified" out of a position commit, and a
    /// race with no walk tears a table silently. Every access takes the lock, and each read-then-write sequence holds it
    /// throughout. Nothing awaits or calls out while it is held.
    /// </summary>
    private readonly object _stateLock = new();

    private readonly Dictionary<string, string> _markers = new(StringComparer.Ordinal);

    /// <summary>Test-only visibility into which marker keys survive a commit (#4053 review round 2, item 3):
    /// whether <paramref name="key"/> (an "instance|file" pair) still holds a marker.</summary>
    internal bool HasMarkerForKey(string key)
    {
        lock (_stateLock)
        {
            return _markers.ContainsKey(key);
        }
    }

    private readonly Func<string, AwsRoleKey?, IAmazonRDS> _clientFactory;

    private readonly Func<DateTime> _clock;

    private readonly ILogger? _logger;

    /// <summary>Per instance, when the stale-csv condition (stderr more than <see cref="StaleCsvThresholdMs"/> newer than
    /// the newest .csv) was first seen. Cleared when the condition is gone, so a transient gap between two files rolled by
    /// the same syslogger cannot throw. Only a gap that holds for <see cref="StaleCsvDebounce"/> does.</summary>
    private readonly Dictionary<string, DateTime> _staleSinceUtc = new(StringComparer.Ordinal);

    /// <summary>How long the stale-csv condition has to hold, continuously, before
    /// <see cref="LogFilesNewestFirstAsync"/> throws <see cref="PgNoCsvlogFileException"/> — the same 5 minutes as
    /// <see cref="StaleCsvThresholdMs"/> itself, but measured in wall-clock cycles rather than the two files'
    /// own timestamps.</summary>
    private static readonly TimeSpan StaleCsvDebounce = TimeSpan.FromMinutes(5);

    /// <summary>#4708: per instance, when the Warning that a listing hit <see cref="MaxLogListingPages"/> last went out, so
    /// an instance over the cap says so once an hour. One table per logger, not per source: the plan, deadlock and log-event
    /// ingestors each own a source and share the runner's logger, so a per-source table would report up to three times an hour.</summary>
    private static readonly ConditionalWeakTable<ILogger, Dictionary<string, DateTime>> ListingCapWarnedUtc = new();

    private static readonly TimeSpan ListingCapWarnInterval = TimeSpan.FromHours(1);

    private readonly RdsEndpointVerifier _verifier;

    /// <summary>
    /// #9522: the writer, log file listing and downloaded portions this source shares with the other RDS readers of its
    /// runner, or null to ask AWS on every read. The positions are not in it: each source keeps its own in <see cref="_markers"/>.
    /// </summary>
    private readonly RdsLookupCache? _lookups;

    public RdsLogSource(
        Func<string, IAmazonRDS>? clientFactory = null,
        Func<DateTime>? clock = null,
        ILogger? logger = null,
        RdsEndpointVerifier? verifier = null,
        AwsRoleCredentialCache? roles = null,
        Func<string, AwsRoleKey?, IAmazonRDS>? roleClientFactory = null,
        RdsLookupCache? lookups = null)
    {
        _lookups = lookups;
        _verifier = verifier ?? new RdsEndpointVerifier(clock);
        _clientFactory = roleClientFactory ?? AwsRoleClients.Rds(clientFactory, roles);
        _clock = clock ?? (() => DateTime.UtcNow);
        _logger = logger;
    }

    /// <param name="Text">Raw log text, to be handed to <c>PgPlanLogParser.Extract</c> unchanged.</param>
    /// <param name="MoreAvailable">RDS had more than one call's worth. This type does not loop, so one cycle cannot spend
    /// unbounded time on one target.</param>
    /// <param name="Resume">Where the NEXT read should start, once <see cref="Text"/> has reached the store. See
    /// <see cref="CommitResume"/>.</param>
    /// <param name="StartsAtFileStart">#4053: true when this read was requested from offset 0 of a NEW file (a rotation with
    /// no marker for this key but one under an older csvlog file name). <see cref="Text"/> begins at the file's first byte.</param>
    /// <param name="ReadAgain">#4708: true when this chunk came from a file that is not the newest, so the caller
    /// commits it and reads again in the same cycle: the rest of that file first, then the newest from its first line.</param>
    /// <param name="FilesSkipped">#4708: log files that rotated between the marked file and the newest and that no read
    /// opened. Set on the chunk that finishes the marked file. The self-hosted tail's <c>log_files_skipped_by_rotation</c>.</param>
    /// <param name="ResumeFileMissing">#4708: true when a position was held but its file is gone from the RDS listing, so
    /// this read fell back to the newest file's last <see cref="FirstReadLines"/> lines. The self-hosted tail's
    /// <c>log_resume_file_missing</c>.</param>
    public readonly record struct LogChunk(
        string Text, bool MoreAvailable, ResumeMarker Resume, bool StartsAtFileStart = false,
        bool ReadAgain = false, int FilesSkipped = 0, bool ResumeFileMissing = false);

    /// <summary>
    /// A position this source can resume from, and the file it belongs to. Opaque: a service token, not an offset, so a
    /// caller's only move is to hand it back once the chunk it came with is durable.
    /// </summary>
    /// <param name="Key">The (instance, file) this marker belongs to.</param>
    /// <param name="Marker">RDS's own resume token, or null when the response carried none.</param>
    /// <param name="NextKey">#4708: set on the chunk that reached the end of a file that is no longer the newest.
    /// Committing it moves the position to the start of the newer file, and only then is the old key dropped, so a failed
    /// store write leaves the old position in place.</param>
    public readonly record struct ResumeMarker(string? Key, string? Marker, string? NextKey = null);

    /// <summary>
    /// Advance this source past a chunk whose rows are in the store. Separate from the read on purpose: the transport is
    /// consume-once (<c>DownloadDBLogFilePortion</c> does not hand the same bytes out twice), so a marker recorded inside the
    /// read made every failure between the fetch and a committed COPY a permanent loss. An unset marker is a no-op so a caller
    /// can commit unconditionally on its success path, next to the write it depends on.
    /// </summary>
    public void CommitResume(ResumeMarker resume)
    {
        if (!string.IsNullOrEmpty(resume.Key) && !string.IsNullOrEmpty(resume.Marker))
        {
            CommitKey(resume.Key, resume.Marker);
        }

        /* #4708: the chunk finished a file that is no longer the newest, so the position moves to the start of
           the newer file. This runs AFTER the store write like the marker above, and it is what drops the old
           file's key: CommitKey prunes every other key of the same kind for the instance. */
        if (!string.IsNullOrEmpty(resume.NextKey))
        {
            CommitKey(resume.NextKey, StartOfFileMarker);
        }
    }

    /// <summary>The RDS marker that asks for a file from its first byte (<c>Marker "0"</c>).</summary>
    internal const string StartOfFileMarker = "0";

    /// <summary>
    /// #4708: seeds a position a previous process saved for <paramref name="instanceId"/>'s <paramref name="kind"/> file
    /// <paramref name="file"/> at <paramref name="marker"/>. Returns false, and changes nothing, when this source already holds
    /// a position for that instance and kind (the in-process one is newer) or the file name is not of <paramref name="kind"/>.
    /// </summary>
    public bool RestorePosition(LogFileKind kind, string instanceId, string file, string marker)
    {
        if (string.IsNullOrEmpty(instanceId) || string.IsNullOrEmpty(file) || string.IsNullOrEmpty(marker)
            || IsCsvFileName(file) != (kind == LogFileKind.Csv))
        {
            return false;
        }

        /* #5003: finding a held position and seeding one are one step. Two restores for the same instance cannot both
           pass the check, and a commit cannot land between the check and the write. */
        lock (_stateLock)
        {
            if (FindHeldPosition(instanceId, kind) is not null)
            {
                return false;
            }

            _markers[instanceId + "|" + file] = marker;
            return true;
        }
    }

    /// <summary>
    /// #4708: the position <see cref="CommitResume"/> leaves this source at for <paramref name="resume"/>: the start of the
    /// newer file when the chunk finished an older one, else the chunk's own file and marker, or null when it carries none.
    /// </summary>
    public static (string Instance, string File, string Marker)? CommittedPosition(ResumeMarker resume)
    {
        var moved = !string.IsNullOrEmpty(resume.NextKey);
        var key = moved ? resume.NextKey : resume.Key;
        var marker = moved ? StartOfFileMarker : resume.Marker;

        var instance = RdsCsvlogCarryBook.InstanceKey(key);
        var file = RdsCsvlogCarryBook.ResumeFileName(key);

        return string.IsNullOrEmpty(instance) || string.IsNullOrEmpty(file) || string.IsNullOrEmpty(marker)
            ? null
            : (instance, file, marker);
    }

    private void CommitKey(string key, string marker)
    {
        /* #5003: the write, the walk that finds the instance's other files, and the removals are one step. */
        lock (_stateLock)
        {
            CommitKeyLocked(key, marker);
        }
    }

    private void CommitKeyLocked(string key, string marker)
    {
        /* Keyed by FILE as well as instance, so a log rotation starts a fresh marker instead of resuming a
           new file at an old file's offset. */
        _markers[key] = marker;

        /* Once THIS file's position has committed, every other key this same instance holds under the same
           KIND (csv vs non-csv, going by the file name's own ".csv" suffix) is dead weight — a rotation never
           resumes the old file, so its entry would otherwise sit in this dictionary forever. The old file's
           key is therefore dropped only when the position moves to the newer file (the chunk's NextKey), which
           happens after the old file's remainder has been stored (#4708), and not when the newer file is first
           SEEN: pruning at detection would forget the position the drain read needs.

           A csv → stderr → csv switch (csvlog toggled off and back on) is the one case this still leaves
           imperfect: the middle stderr commit prunes only the instance's other STDERR keys, so the original
           csv key survives it. The csv route then finds that old key, finishes that file if RDS still lists
           it, and moves on to the newest csv file from its first line; events the stderr route already stored
           for the same window can be stored again, and the identity hashes keep them from duplicating. */
        var instanceId = RdsCsvlogCarryBook.InstanceKey(key);
        var isCsv = IsCsvFileName(RdsCsvlogCarryBook.ResumeFileName(key));

        if (instanceId is null)
        {
            return;
        }

        var prefix = instanceId + "|";
        List<string>? toRemove = null;

        foreach (var existingKey in _markers.Keys)
        {
            if (string.Equals(existingKey, key, StringComparison.Ordinal)
                || !existingKey.StartsWith(prefix, StringComparison.Ordinal))
            {
                continue;
            }

            if (IsCsvFileName(existingKey[prefix.Length..]) == isCsv)
            {
                (toRemove ??= new List<string>()).Add(existingKey);
            }
        }

        if (toRemove is not null)
        {
            foreach (var stale in toRemove)
            {
                _markers.Remove(stale);
            }
        }
    }

    /// <summary>Whether a log file name is the <c>.csv</c> kind rather than the stderr kind —
    /// <see cref="CommitResume"/>'s own marker-pruning check (#4053 review round 2, item 3).</summary>
    private static bool IsCsvFileName(string? fileName)
        => !string.IsNullOrEmpty(fileName) && fileName.EndsWith(".csv", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The newest PostgreSQL log file's unread portion, or null when this target is not RDS at all. A cluster endpoint is
    /// resolved to its WRITER, because <c>DownloadDBLogFilePortion</c> takes an instance id. A READER endpoint is refused: it
    /// round-robins across replicas, so plans would be attributed to whichever replica answered.
    /// </summary>
    public Task<LogChunk?> ReadNewestAsync(string host, CancellationToken cancellationToken = default)
        => ReadNewestAsync(host, LogFileKind.Stderr, cancellationToken);

    /// <summary>
    /// <see cref="ReadNewestAsync(string, CancellationToken)"/> for the csvlog sibling when <paramref name="kind"/> is
    /// <see cref="LogFileKind.Csv"/> (#4053 part c1). Only the file name <see cref="LogFilesNewestFirstAsync"/> picks differs.
    /// </summary>
    public Task<LogChunk?> ReadNewestAsync(string host, LogFileKind kind, CancellationToken cancellationToken = default)
        => ReadNewestAsync(host, kind, 0, cancellationToken);

    /// <summary>
    /// The same read for the server <paramref name="serverId"/>, which keys the cached endpoint check
    /// (<see cref="RdsEndpointVerifier"/>) with the host and parsed id.
    /// <paramref name="loginConnectionString"/> is the target's connection string, for the fresh login the check needs.
    /// <paramref name="role"/> is the server's own AWS role (#5452), null for the process credentials. The log calls and the
    /// check's Describe calls use the one client built for it.
    /// </summary>
    public async Task<LogChunk?> ReadNewestAsync(
        string host, LogFileKind kind, int serverId, CancellationToken cancellationToken,
        string? loginConnectionString = null, AwsRoleKey? role = null)
    {
        var endpoint = RdsEndpoint.TryParse(host);

        if (endpoint is null)
        {
            return null;
        }

        var parsed = endpoint.Value;

        if (parsed.Kind is RdsEndpointKind.ClusterReader or RdsEndpointKind.ClusterCustom)
        {
            throw new InvalidOperationException(
                $"'{host}' is an Aurora {(parsed.Kind == RdsEndpointKind.ClusterReader ? "reader" : "custom")} "
                + "endpoint, which does not resolve to a stable instance. It moves between replicas "
                + "call to call. Point the target at the cluster writer endpoint or at a specific instance "
                + "so captured plans belong to a server that can be named.");
        }

        using var client = _clientFactory(parsed.Region, role);

        /* The host must be the endpoint AWS reports for the id parsed from it before any log call is made. Under a role
           the check's Describe calls use this same role-bound client, and the verdict is kept per role (#5452). */
        await _verifier.EnsureAsync(
            client, parsed, host, serverId, cancellationToken, loginConnectionString, AwsRoleKey.ScopeOf(role));

        var isCluster = parsed.Kind == RdsEndpointKind.ClusterWriter;

        /* #9522: the writer is the one the other readers of this cycle resolved, when they share a cache. */
        var instanceId = !isCluster
            ? parsed.Identifier
            : _lookups is null
                ? await ResolveWriterAsync(client, parsed.Identifier, cancellationToken)
                : await _lookups.WriterAsync(
                    role, parsed.Region, parsed.Identifier,
                    () => ResolveWriterAsync(client, parsed.Identifier, cancellationToken), cancellationToken);

        try
        {
            return await ReadInstanceAsync(client, role, parsed.Region, instanceId, kind, cancellationToken);
        }
        catch (Exception ex) when (_lookups is not null && ex is not OperationCanceledException)
        {
            /* #9522: a call addressed to this instance failed, so nothing held for it is trusted: not its listing or
               portions, and not the writer that named it. After a failover that removes or renames the old writer
               this is the first failing call, and the next read resolves the writer again. That is one failed run,
               the same as a read that resolves the writer itself. */
            _lookups.ForgetInstance(role, parsed.Region, instanceId);

            if (isCluster)
            {
                _lookups.ForgetWriter(role, parsed.Region, parsed.Identifier);
            }

            throw;
        }
    }

    /// <summary>
    /// The read of one instance's log: list its files, then download the portion this source's position asks for. The
    /// listing and portion come from <see cref="_lookups"/> when another reader of the runner fetched them (#9522).
    /// </summary>
    private async Task<LogChunk?> ReadInstanceAsync(
        IAmazonRDS client, AwsRoleKey? role, string region, string instanceId, LogFileKind kind,
        CancellationToken cancellationToken)
    {
        var files = await LogFilesNewestFirstAsync(client, role, region, instanceId, kind, cancellationToken);
        var newest = files[0];

        var held = FindHeldPosition(instanceId, kind);

        /* #4708: the position names a file that is no longer the newest - RDS rotated the log since the last
           read. Finish THAT file from its marker before anything else. Reading only the newest file, as this
           did before, dropped whatever the old file received after the last read, and started a new file at
           its last FirstReadLines lines instead of its first. The position moves to the newest file (from its
           first byte) only when the old file's remainder reaches the store: the chunk carries NextKey and
           CommitResume applies it, so a failed write re-reads the old file's remainder next time. */
        var heldFileIndex = held is null ? -1 : files.IndexOf(held.Value.File);

        if (held is not null && heldFileIndex > 0)
        {
            var drain = await DownloadPortionAsync(
                client, role, region, instanceId, held.Value.File, held.Value.Marker, 0, cancellationToken);

            var morePending = drain.AdditionalDataPending == true;

            /* The end of the old file was reached: the next position is the newest file's first byte, and the
               files strictly between the two (listed newest first, so indexes 1 .. heldFileIndex - 1) are the
               ones no read opens. */
            var nextKey = morePending ? null : instanceId + "|" + newest;
            var skipped = morePending ? 0 : heldFileIndex - 1;

            return new LogChunk(
                drain.LogFileData ?? string.Empty,
                morePending,
                new ResumeMarker(held.Value.Key, drain.Marker, nextKey),
                StartsAtFileStart: string.Equals(held.Value.Marker, StartOfFileMarker, StringComparison.Ordinal),
                ReadAgain: true,
                FilesSkipped: skipped);
        }

        /* A position was held but its file is gone from the listing (RDS keeps a bounded number of files):
           nothing can be resumed, so this is a first contact with the newest file, and the chunk says so. */
        var resumeFileMissing = held is not null && heldFileIndex < 0;

        var key = instanceId + "|" + newest;
        var hasMarkerForThisFile = held is not null && heldFileIndex == 0;
        string? requestedMarker = hasMarkerForThisFile ? held!.Value.Marker : null;
        var requestedLines = hasMarkerForThisFile ? 0 : FirstReadLines;

        var response = await DownloadPortionAsync(
            client, role, region, instanceId, newest, requestedMarker, requestedLines, cancellationToken);

        /* The marker is RETURNED, not recorded. Recording it here would advance this source past text the
           caller has not looked at yet, and on a consume-once transport that is a permanent loss rather
           than a repeated read - see CommitResume. */

        /* AdditionalDataPending is bool? in the SDK. Treated as false when null: claiming more is
           pending when the API did not say so would make a caller loop for data that is not there. */
        return new LogChunk(
            response.LogFileData ?? string.Empty,
            response.AdditionalDataPending == true,
            new ResumeMarker(key, response.Marker),
            StartsAtFileStart: string.Equals(requestedMarker, StartOfFileMarker, StringComparison.Ordinal),
            ResumeFileMissing: resumeFileMissing);
    }

    /// <summary>
    /// One <c>DownloadDBLogFilePortion</c> call, or the answer another reader of this runner got for the same call (#9522).
    /// <c>pg_deadlocks</c> and <c>pg_log_events</c> run on one cadence, so their positions are normally equal and the second
    /// request is the first one's. The answer is the reader's to parse, store and commit under its own position. A reader whose
    /// position differs sends a different request and gets its own download, so a shared answer never moves a reader past bytes
    /// it was not handed.
    /// </summary>
    private Task<DownloadDBLogFilePortionResponse> DownloadPortionAsync(
        IAmazonRDS client, AwsRoleKey? role, string region, string instanceId, string fileName, string? marker,
        int numberOfLines, CancellationToken cancellationToken)
    {
        Task<DownloadDBLogFilePortionResponse> Download() => client.DownloadDBLogFilePortionAsync(
            new DownloadDBLogFilePortionRequest
            {
                DBInstanceIdentifier = instanceId,
                LogFileName = fileName,
                Marker = marker,
                NumberOfLines = numberOfLines,
            },
            cancellationToken);

        return _lookups is null
            ? Download()
            : _lookups.PortionAsync(
                role, region, instanceId, fileName,
                (marker is null ? "first" : "marker " + marker) + "|" + numberOfLines.ToString(CultureInfo.InvariantCulture),
                Download, cancellationToken);
    }

    /// <summary>
    /// The position this source holds for <paramref name="instanceId"/> under <paramref name="kind"/> (at most one, because
    /// <see cref="CommitKey"/> keeps a single key per instance and kind), or null on a first contact. The kind test is the
    /// file-name rule <see cref="LogFilesNewestFirstAsync"/> lists by, so a stderr position is never matched by the csv route.
    /// </summary>
    private (string Key, string File, string Marker)? FindHeldPosition(string instanceId, LogFileKind kind)
    {
        var prefix = instanceId + "|";

        /* #5003: the walk holds the lock, so a commit for another instance cannot add a key under it. The tuple it
           returns is a copy, so the caller uses it after the lock is released. */
        lock (_stateLock)
        {
            foreach (var (existingKey, marker) in _markers)
            {
                if (!existingKey.StartsWith(prefix, StringComparison.Ordinal))
                {
                    continue;
                }

                var fileName = existingKey[prefix.Length..];

                if (IsCsvFileName(fileName) == (kind == LogFileKind.Csv))
                {
                    return (existingKey, fileName, marker);
                }
            }
        }

        return null;
    }

    /* An AWS SDK response collection is NULL when the service omitted it, not an empty list, so the two
       null tests below are the ordinary path rather than defence: DescribeDBClusters answers with no
       DBClusters element when it matched nothing, and DBClusterMembers is absent on a cluster reporting no
       members. LINQ over either raises ArgumentNullException, whose entire message is "Value cannot be
       null. (Parameter 'source')" — seven words naming neither the call nor the branch, and it lands in
       collection_log as a raw ERROR.

       Each null is therefore routed into the message that already says what THAT branch means, rather than
       coalesced to an empty sequence: "this cluster does not exist" is a target pointed somewhere wrong and
       "this cluster has no writer" is a failover in progress, and the two have opposite responses. */
    private static async Task<string> ResolveWriterAsync(
        IAmazonRDS client, string clusterId, CancellationToken cancellationToken)
    {
        var clusters = await client.DescribeDBClustersAsync(
            new DescribeDBClustersRequest { DBClusterIdentifier = clusterId }, cancellationToken);

        var cluster = clusters.DBClusters?.FirstOrDefault()
            ?? throw new InvalidOperationException(
                $"Aurora cluster '{clusterId}' was not found: DescribeDBClusters returned no cluster for it.");

        var writer = cluster.DBClusterMembers?.FirstOrDefault(m => m.IsClusterWriter == true)
            ?? throw new InvalidOperationException(
                $"Aurora cluster '{clusterId}' reports no writer among its members. That is a real state "
                + "during a failover, so this is worth retrying rather than treating as a configuration "
                + "error.");

        return writer.DBInstanceIdentifier;
    }

    /// <summary>
    /// The PostgreSQL log files of one kind, newest first. The first entry is the file a read opens, and the older files a
    /// rotation leaves behind are finished before the read moves on (#4708). Filtered by name because the instance's log
    /// list also carries upgrade and other logs, and sorted by last-written because sorting the timestamped names as text
    /// would order 2026-08-9 after 2026-08-10.
    ///
    /// <para>Reads every page of the listing (#4708): <c>DescribeDBLogFiles</c> pages once an instance holds more files than
    /// one page carries (three days of hourly stderr and csvlog files is about 144), and the newest file or the held file can
    /// be on a later page. <see cref="ListLogFilesAsync"/> follows the Marker up to <see cref="MaxLogListingPages"/>.</para>
    ///
    /// <para>Excludes <c>.csv</c>/<c>.json</c> siblings (#3997), like the self-hosted tail's <c>newest</c> CTE
    /// (<see cref="PerformanceMonitor.Collectors.PgServerLogTail"/>). RDS writes <c>csvlog</c> output as the stderr file's name
    /// with <c>.csv</c> appended, so <c>FilenameContains = "postgresql"</c> matches both and ordering by <c>LastWritten</c>
    /// alone can return either. The plan and deadlock parsers read whatever they are handed as stderr format.</para>
    ///
    /// <para>An instance with no openable PostgreSQL log file raises rather than answering "nothing". Only a log that was
    /// opened and held nothing new licenses the runner's "no new ... in the RDS log window" note, and a silent empty read
    /// is the #2633 confusion by a second route. A stopped instance, one being created and one whose logs just rotated
    /// all answer this way and clear on the first cycle that finds a log, and the message says so. It stays a loud ERROR
    /// so a target nobody can read is not quietly blind (#2994). The return is total, not nullable: an empty list, an
    /// omitted one and a newest entry with no filename are one fact.</para>
    /// </summary>
    private async Task<List<string>> LogFilesNewestFirstAsync(
        IAmazonRDS client, AwsRoleKey? role, string region, string instanceId, LogFileKind kind,
        CancellationToken cancellationToken)
    {
        /* #9522: one listing serves the readers of a cycle. It is the whole listing, before the name filter, so the
           stderr and the csv reader choose from the same one. Nothing below changes it. */
        var files = _lookups is null
            ? await ListLogFilesAsync(client, instanceId, cancellationToken)
            : await _lookups.ListingAsync(
                role, region, instanceId, () => ListLogFilesAsync(client, instanceId, cancellationToken), cancellationToken);

        /* Guarding the omitted collection is load bearing, as in ResolveWriterAsync above: the SDK omits the
           collection entirely on an answer that carried no file, so ordering a null raises
           ArgumentNullException and buries this branch behind "Value cannot be null. (Parameter
           'source')". ListLogFilesAsync reads an omitted collection as no files, so absent and empty both
           arrive here as an empty list and reach the one message below.

           The name filter picks the file this READ wants (#4053 part c1): the stderr route excludes the
           .csv/.json siblings (#3997) — see the method's own remarks — while the csvlog route (LogFileKind.Csv)
           selects the newest name that ENDS with .csv, its own mirror of that same defect. AWS's own docs state
           that enabling csvlog on RDS for PostgreSQL always writes stderr alongside it, so the stderr filter is
           not expected to ever empty the list on its own; a target where it somehow did, on either route, falls
           through to the same "no log file" refusal below, which is the honest answer either way. */
        Func<string?, bool> matchesKind = kind == LogFileKind.Csv
            ? name => !string.IsNullOrEmpty(name) && name.EndsWith(".csv", StringComparison.OrdinalIgnoreCase)
            : name => !string.IsNullOrEmpty(name)
                && !name.EndsWith(".csv", StringComparison.OrdinalIgnoreCase)
                && !name.EndsWith(".json", StringComparison.OrdinalIgnoreCase);

        if (kind == LogFileKind.Csv)
        {
            /* #4053 review round 1 (item 4): csvlog turned OFF leaves the cached "csvlog is on" verdict
               (PgLogFormatCapability, an hour's TTL) reading a .csv file that has gone stale — the syslogger
               keeps writing the stderr file every cycle but stopped rolling .csv ones, and without this check
               the route would keep re-reading the same old .csv file's unread tail (nothing, since nothing
               new ever arrives) rather than surfacing that the format actually in use changed. A newest-stderr
               timestamp more than 5 minutes ahead of the newest .csv's is that signal: on an instance actually
               taking write traffic, one round trip's worth of drift between two files rolled by the same
               syslogger is not this large; a target so idle neither file moves within 5 minutes produces no
               difference to flag at all, so idleness is not a false-positive path. */
            var newestStderr = files
                .Where(f => !string.IsNullOrEmpty(f.LogFileName)
                    && !f.LogFileName.EndsWith(".csv", StringComparison.OrdinalIgnoreCase)
                    && !f.LogFileName.EndsWith(".json", StringComparison.OrdinalIgnoreCase))
                .Select(f => f.LastWritten)
                .Where(w => w.HasValue)
                .Select(w => w!.Value)
                .OrderByDescending(w => w)
                .FirstOrDefault();

            var newestCsv = files
                .Where(f => !string.IsNullOrEmpty(f.LogFileName)
                    && f.LogFileName.EndsWith(".csv", StringComparison.OrdinalIgnoreCase))
                .Select(f => f.LastWritten)
                .Where(w => w.HasValue)
                .Select(w => w!.Value)
                .OrderByDescending(w => w)
                .FirstOrDefault();

            /* #4053 review round 2 (item 2): the timestamp gap alone was a false positive on a target that
               merely straddled one slow round trip through DescribeDBLogFiles — a single stale-looking read
               is not the same fact as csvlog having actually been turned off. staleSinceUtc (per instance)
               makes the throw wait for the SAME instance to read stale on every call across a real 5-minute
               window, not just the one call that happened to see the gap; the moment a call sees the gap
               close, the instance's entry is cleared and the debounce starts over from nothing. */
            var staleNow = newestStderr - newestCsv > StaleCsvThresholdMs;

            /* #5003: the table is shared by every target's read, so the check and the write that follows it hold the
               lock. The clock is read before it, and the throw comes after it. */
            var seenAt = staleNow ? _clock() : default;
            var debounceElapsed = false;

            lock (_stateLock)
            {
                if (staleNow)
                {
                    if (!_staleSinceUtc.TryGetValue(instanceId, out var since))
                    {
                        _staleSinceUtc[instanceId] = seenAt;
                    }
                    else if (seenAt - since >= StaleCsvDebounce)
                    {
                        debounceElapsed = true;
                    }
                }
                else
                {
                    _staleSinceUtc.Remove(instanceId);
                }
            }

            if (debounceElapsed)
            {
                throw new PgNoCsvlogFileException();
            }
        }

        var ordered = files
            .OrderByDescending(f => f.LastWritten)
            .Select(f => f.LogFileName)
            .Where(name => matchesKind(name))
            .ToList();

        return ordered is { Count: > 0 }
            ? ordered
            : throw new InvalidOperationException(
                kind == LogFileKind.Csv
                    ? $"RDS listed no PostgreSQL csvlog file for instance '{instanceId}': DescribeDBLogFiles "
                        + "filtered on 'postgresql' returned nothing it could name ending '.csv' (#4053 part c1). "
                        + "NO LOG WAS OPENED this cycle, so this is not an empty log. Whatever this window held is "
                        + "unread. This records as a collection ERROR and not as a permissions skip, because no "
                        + "grant fixes it: an instance that only just added csvlog to log_destination and has not "
                        + "rolled a .csv file yet answers this way and clears itself on the first cycle that finds "
                        + "one, while one that keeps answering this way is a target nobody can read and wants a "
                        + "decision rather than silence."
                    : $"RDS listed no PostgreSQL server log file for instance '{instanceId}': DescribeDBLogFiles "
                        + "filtered on 'postgresql' returned nothing it could name that was not a csvlog/jsonlog "
                        + "sibling (#3997). NO LOG WAS OPENED this cycle, "
                        + "so this is not an empty log. Whatever this window held is unread. This records as a "
                        + "collection ERROR and not as a permissions skip, because no grant fixes it: an instance "
                        + "that is stopped, still being created, or has just rotated its logs answers this way and "
                        + "clears itself on the first cycle that finds a log, while one that keeps answering this "
                        + "way is a target nobody can read and wants a decision rather than silence.");
    }

    /// <summary>
    /// #4708: every page of the <c>DescribeDBLogFiles</c> listing for <paramref name="instanceId"/>, gathered into one list.
    /// Each request repeats the instance and the <c>postgresql</c> name filter and adds the Marker the previous answer returned.
    /// The loop ends when an answer carries no Marker, carries the Marker it was asked with (a service that keeps answering the
    /// same thing), or after <see cref="MaxLogListingPages"/> pages. A page with no files but a Marker is followed. At the cap
    /// the read goes on with the files so far and <see cref="WarnListingCapReached"/> says so.
    /// </summary>
    private async Task<List<DescribeDBLogFilesDetails>> ListLogFilesAsync(
        IAmazonRDS client, string instanceId, CancellationToken cancellationToken)
    {
        var files = new List<DescribeDBLogFilesDetails>();
        string? marker = null;

        for (var page = 1; ; page++)
        {
            var response = await client.DescribeDBLogFilesAsync(
                new DescribeDBLogFilesRequest
                {
                    DBInstanceIdentifier = instanceId,
                    FilenameContains = "postgresql",
                    Marker = marker,
                },
                cancellationToken);

            /* The SDK omits the collection on an answer that carried no file (see LogFilesNewestFirstAsync), and
               a page like that can still carry a Marker, so an omitted collection adds nothing and the loop goes on. */
            if (response.DescribeDBLogFiles is not null)
            {
                files.AddRange(response.DescribeDBLogFiles);
            }

            var next = response.Marker;

            if (string.IsNullOrEmpty(next) || string.Equals(next, marker, StringComparison.Ordinal))
            {
                return files;
            }

            if (page >= MaxLogListingPages)
            {
                WarnListingCapReached(instanceId);
                return files;
            }

            marker = next;
        }
    }

    /// <summary>
    /// #4708: the listing for <paramref name="instanceId"/> still had a Marker after <see cref="MaxLogListingPages"/> pages.
    /// The collection_log row has no measurement for this, so the disclosure is a Warning at most once an hour per instance
    /// (by this source's clock, so a test can move it). Without a logger there is nothing to say it to.
    /// </summary>
    private void WarnListingCapReached(string instanceId)
    {
        if (_logger is null)
        {
            return;
        }

        var now = _clock();
        var warned = ListingCapWarnedUtc.GetOrCreateValue(_logger);

        lock (warned)
        {
            /* #4732: a stamp ahead of the clock (it stepped back since the warning) is replaced by this reading. */
            if (PerformanceMonitor.Common.LastFiredStamp.TryGet(warned, instanceId, now, out var last) && now - last < ListingCapWarnInterval)
            {
                return;
            }

            warned[instanceId] = now;
        }

        _logger.LogWarning(
            "RDS instance '{InstanceId}' lists more PostgreSQL log files than {PageCap} pages of DescribeDBLogFiles return. "
            + "The log read used the files from those pages only, so it may open an older file than the newest one. "
            + "This is logged at most once an hour for each instance.",
            instanceId,
            MaxLogListingPages);
    }
}
