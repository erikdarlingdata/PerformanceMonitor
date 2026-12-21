/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The query-tag map step (#5985, part of #5971): resolves sighted query keys to tags and keeps <c>config.query_tag_map</c>,
/// the one table the tag reads join. Nothing evaluates a rule at read time.
///
/// <para>A pass flushes <see cref="QueryTagSightingBuffer"/>, then rebuilds when <c>rules_version</c> is ahead of
/// <c>built_version</c>, else extends. A rebuild writes each server's map in one transaction
/// (<see cref="QueryTagMapStore.ReplaceMapAsync"/>) and stamps <c>built_version</c> with the <c>rules_version</c> read at the
/// start, so a rule written mid-rebuild leaves the map stale and the next pass rebuilds again. An extend resolves only keys
/// whose sightings changed since the server's cursor, at most <see cref="MapKeysPerServerPerPass"/> a pass. It reads no slim
/// row and never deletes: a key whose sightings resolve to no tag keeps its map row until the next rebuild.</para>
///
/// <para>A rebuild also reads <c>collect.query_tag_sightings_slim</c> (#9705), where the retention purge keeps a key and short
/// match fields until its usage rows age out. A key with a sighting resolves from its sightings alone, a key without one from
/// its slim rows. A slim row has no text sample, so a text rule tags a key only while it has a sighting.</para>
///
/// <para>A rebuild reads both tables front to back in pages of <see cref="QueryTagMapStore.RebuildPageBlocks"/> heap blocks
/// (<see cref="QueryTagMapStore.ReadRebuildRowsAsync"/>) in one REPEATABLE READ, read only transaction (#9705), so a purge
/// moving a sighting to the slim table between two pages cannot hide it from both. Rows arrive in no key order, so each goes
/// to its server's <see cref="QueryTagRebuildMerge"/>, which names the few keys whose tag depends on sighting order. Those are
/// read in order (<see cref="QueryTagMapStore.ReadSightingsOfKeysAsync"/>).</para>
///
/// <para>A pass that rebuilds several servers reads each table once per group, not once per server (#9705). Groups
/// (<see cref="QueryTagRebuildGroups"/>) stay within <see cref="QueryTagMapStore.RebuildGroupRows"/> estimated rows. A server
/// over budget, and every server when estimates cannot be read, is a group of one. A group whose read fails is read again a
/// server at a time. Each map is written in its own transaction after the read commits, so a failed write leaves that
/// server's old map and cursor. The server the staggered rebuild picks for age is always read alone.</para>
///
/// <para>The cursor is in memory with a stored copy (#9308). A server with no in-memory cursor extends from the stored one
/// when its <c>rules_version</c> and <c>built_version</c> are current and it is under <see cref="MaxStoredCursorAge"/> old.
/// Otherwise it rebuilds and takes a cursor two minutes behind the clock, never one from the start of time, which would
/// re-read the whole history a page a minute. The cursor is stored in the transaction of the map write it describes, so it
/// is never ahead of the map.</para>
///
/// <para>Only a rebuild removes a key whose sightings retention deleted, so a pass rebuilds at most ONE server whose
/// <c>rebuilt_at</c> is <see cref="MaxRebuildAge"/> old (the oldest), never within <see cref="RebuildStartupGrace"/> of
/// construction (#9302, #9303). A cursor with no <c>rebuilt_at</c> decodes as due. A rebuild-all ignores all of this (#9308).</para>
///
/// <para>A failed age rebuild leaves the cursor untouched, so without a back-off the server would take the rebuild path every
/// pass and never extend. The server is not picked for age for <see cref="AgeRebuildBackoff"/> and extends from its intact
/// cursor. A success clears the back-off. A failed stored-cursor adopt and a rebuild-all do not back off (#9308).</para>
///
/// <para>A hash key resolves against every sighting row it has, each with its application, login and host, so a rule on
/// application X tags a hash seen under X. A hand assignment wins over a rule (decision 3 of #5971).</para>
/// </summary>
public sealed class QueryTagMapBuilder
{
    /// <summary>
    /// The most keys one pass resolves for one server. It pages the extend, which reads only what changed after the cursor,
    /// and stays at half of <see cref="QueryTagLimits.MaxKeysPerServerPerPass"/>, the ceiling both stores share. The value
    /// is threaded into the SQL as a parameter (#3684).
    /// </summary>
    public const int MapKeysPerServerPerPass = 5000;

    /// <summary>
    /// How far behind a pass's start the next extend looks again: a sighting's <c>last_seen</c> is its statement's start and
    /// its commit can land after the pass read the clock. Re-resolving is idempotent.
    /// </summary>
    public static readonly TimeSpan ExtendOverlap = TimeSpan.FromMinutes(2);

    /// <summary>
    /// #9308: the oldest stored cursor a fresh process extends from. An older one rebuilds, so a long outage does not turn
    /// into a page-at-a-time drain of everything sighted meanwhile.
    /// </summary>
    public static readonly TimeSpan MaxStoredCursorAge = TimeSpan.FromHours(24);

    /// <summary>#9308: how old a server's last rebuild may get before the weekly staggered rebuild takes it.</summary>
    public static readonly TimeSpan MaxRebuildAge = TimeSpan.FromDays(7);

    /// <summary>#9308: the time after the builder is constructed in which the staggered rebuild never runs.</summary>
    public static readonly TimeSpan RebuildStartupGrace = TimeSpan.FromMinutes(20);

    /// <summary>#9308: how long a server whose age-picked rebuild failed is left out of the age pick, on the store clock.</summary>
    public static readonly TimeSpan AgeRebuildBackoff = TimeSpan.FromHours(1);

    private readonly NpgsqlDataSource _postgres;
    private readonly ILogger? _logger;
    private readonly TimeSpan _maxRebuildAge;
    private readonly TimeSpan _rebuildStartupGrace;
    private readonly TimeSpan _ageRebuildBackoff;
    private readonly Dictionary<int, DateTime> _ageBackoffUntil = new();
    private readonly Stopwatch _sinceConstruction = Stopwatch.StartNew();
    private readonly int _keysPerServerPerPass;
    private readonly int _rebuildPageBlocks;
    private readonly int _rebuildGroupRows;
    private readonly int _mapWriteBatchRows;
    private readonly QueryTagSightingBuffer? _sightings;
    private readonly Dictionary<int, Cursor> _cursors = new();

    /// <param name="sightings">The buffer the collectors append to, flushed first each pass. Null for a builder that only reads.</param>
    /// <param name="rebuildPageBlocks">The heap blocks one page of a rebuild's read covers.</param>
    /// <param name="mapWriteBatchRows">The map rows one statement of a rebuild's write carries.</param>
    /// <param name="rebuildGroupRows">The most estimated rows of both sightings tables one rebuild group has together.</param>
    public QueryTagMapBuilder(NpgsqlDataSource postgres, ILogger? logger = null, int keysPerServerPerPass = MapKeysPerServerPerPass, QueryTagSightingBuffer? sightings = null,
        TimeSpan? maxRebuildAge = null, TimeSpan? rebuildStartupGrace = null, TimeSpan? ageRebuildBackoff = null, int rebuildPageBlocks = QueryTagMapStore.RebuildPageBlocks,
        int mapWriteBatchRows = QueryTagMapStore.MapWriteBatchRows, int rebuildGroupRows = QueryTagMapStore.RebuildGroupRows)
    {
        _rebuildPageBlocks = rebuildPageBlocks > 0 ? rebuildPageBlocks : QueryTagMapStore.RebuildPageBlocks;
        _rebuildGroupRows = rebuildGroupRows > 0 ? rebuildGroupRows : QueryTagMapStore.RebuildGroupRows;
        _mapWriteBatchRows = mapWriteBatchRows > 0 ? mapWriteBatchRows : QueryTagMapStore.MapWriteBatchRows;
        _maxRebuildAge = maxRebuildAge ?? MaxRebuildAge;
        _rebuildStartupGrace = rebuildStartupGrace ?? RebuildStartupGrace;
        _ageRebuildBackoff = ageRebuildBackoff ?? AgeRebuildBackoff;
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _logger = logger;
        _sightings = sightings;
        _keysPerServerPerPass = keysPerServerPerPass > 0 ? keysPerServerPerPass : MapKeysPerServerPerPass;
    }

    /// <summary>
    /// Flushes the sightings buffer, then runs one pass over <paramref name="serverIds"/>. A server whose step fails logs,
    /// keeps its map, and leaves <c>built_version</c> unstamped so the next pass retries. A failed flush does not stop the pass.
    /// </summary>
    /// <returns>True when every server's step succeeded.</returns>
    public async Task<bool> RunMapPassAsync(IReadOnlyCollection<int> serverIds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(serverIds);

        if (_sightings is not null)
        {
            await _sightings.FlushAsync(cancellationToken).ConfigureAwait(false);
        }

        QueryTagMapSnapshot snapshot;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
            snapshot = await QueryTagMapStore.ReadSnapshotAsync(connection, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogWarning("Query-tag map: reading the rules and version failed; skipping this pass: {Message}", ex.Message);
            return false;
        }

        bool rebuildAll = snapshot.RulesVersion > snapshot.BuiltVersion;
        bool allSucceeded = true;

        /* Which servers rebuild this pass, decided before any of them runs so the staggered rebuild can pick the oldest. */
        var rebuilds = new HashSet<int>();
        var failedAdopt = new HashSet<int>();
        int? ageRebuild = null;
        DateTime ageClock = default;
        if (!rebuildAll)
        {
            foreach (int serverId in serverIds)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (_cursors.ContainsKey(serverId))
                {
                    continue;
                }

                try
                {
                    await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
                    if (!await TryAdoptStoredCursorAsync(connection, serverId, snapshot, cancellationToken).ConfigureAwait(false))
                    {
                        rebuilds.Add(serverId);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    allSucceeded = false;
                    failedAdopt.Add(serverId);
                    _logger?.LogWarning("Query-tag map: the extend for server {ServerId} failed and its previous map stays: {Message}", serverId, ex.Message);
                }
            }

            if (_sinceConstruction.Elapsed >= _rebuildStartupGrace)
            {
                try
                {
                    var due = await PickOldestDueServerAsync(serverIds.Where(id => !rebuilds.Contains(id) && !failedAdopt.Contains(id)), cancellationToken).ConfigureAwait(false);
                    if (due is var (dueServer, clock))
                    {
                        rebuilds.Add(dueServer);
                        ageRebuild = dueServer;
                        ageClock = clock;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    allSucceeded = false;
                    _logger?.LogWarning("Query-tag map: reading the clock for the staggered rebuild failed; no server is rebuilt for age this pass: {Message}", ex.Message);
                }
            }
        }

        /* The servers that rebuild for any reason but age, read a group at a time: one read of each table per group (#9705). */
        var groupRebuilds = serverIds
            .Where(id => !failedAdopt.Contains(id) && (rebuildAll || rebuilds.Contains(id)) && ageRebuild != id)
            .Distinct()
            .ToList();
        foreach (var group in await FormRebuildGroupsAsync(groupRebuilds, cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if ((await RebuildGroupAsync(group, snapshot, cancellationToken).ConfigureAwait(false)).Count > 0)
            {
                allSucceeded = false;
            }
        }

        var rebuiltInGroups = new HashSet<int>(groupRebuilds);
        foreach (int serverId in serverIds)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (failedAdopt.Contains(serverId) || rebuiltInGroups.Contains(serverId))
            {
                continue;
            }

            /* The server picked for age is a group of one, and the others extend. */
            if (ageRebuild == serverId
                && (await RebuildGroupAsync(new[] { serverId }, snapshot, cancellationToken).ConfigureAwait(false)).Count == 0)
            {
                continue;
            }

            if (ageRebuild == serverId)
            {
                /* The cursor is intact (a rebuild moves it only after its map write commits), so extend from it now and keep
                   this server out of the age pick for a while: the next pass hands the slot to the next due server. */
                allSucceeded = false;
                _ageBackoffUntil[serverId] = ageClock + _ageRebuildBackoff;
            }

            try
            {
                await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
                await ExtendServerAsync(connection, serverId, snapshot, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && ageRebuild == serverId)
            {
                _logger?.LogWarning("Query-tag map: the extend for server {ServerId} after its failed rebuild also failed and its previous map stays: {Message}", serverId, ex.Message);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                allSucceeded = false;
                _logger?.LogWarning("Query-tag map: the extend for server {ServerId} failed and its previous map stays: {Message}", serverId, ex.Message);
            }
        }

        /* A rebuild-all pass stamps the version it read. A server that was NOT in this pass (disabled, say, or the list was
           empty) was not rebuilt, and after the stamp rebuildAll is false, so when it returns it would be extended: its map
           rows would keep the tags of the old rules while the state row says the map is current (#5971). So the stamp also
           drops the cursor of every server outside this pass, and each of them is rebuilt (no cursor) when it returns. That
           is also why an empty list may stamp: no map is claimed current that was not built, which matches Lite, whose pass
           covers every server that has sightings. The in-memory cursors go FIRST: if the stamp or the drop then fails, the
           next pass is rebuild-all anyway, but a cursor kept after a committed stamp would extend a returning server over map
           rows tagged under the old rules. The stamp and the stored-cursor drop commit in ONE transaction, so a failed drop
           leaves the stamp unwritten (and a stored cursor that outlived it carries the old rules_version, which the adopt
           check rejects). A failed stamp changes nothing: the next pass is rebuild-all again. */
        if (rebuildAll && allSucceeded)
        {
            try
            {
                var inPass = new HashSet<int>(serverIds);
                foreach (int cursorServer in _cursors.Keys.Where(id => !inPass.Contains(id)).ToList())
                {
                    _cursors.Remove(cursorServer);
                }

                await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await QueryTagMapStore.StampBuiltVersionAsync(connection, snapshot.RulesVersion, cancellationToken, transaction).ConfigureAwait(false);
                await QueryTagMapStore.DropCursorsOutsideAsync(connection, serverIds, cancellationToken, transaction).ConfigureAwait(false);
                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                allSucceeded = false;
                _logger?.LogWarning("Query-tag map: stamping built_version {Version} failed; the next pass rebuilds again: {Message}", snapshot.RulesVersion, ex.Message);
            }
        }

        return allSucceeded;
    }

    /// <summary>
    /// The listed server with the oldest <c>rebuilt_at</c> among those at least <see cref="MaxRebuildAge"/> old, or null.
    /// A server with no cursor rebuilds this pass anyway, so only servers with one count.
    /// </summary>
    private async Task<(int ServerId, DateTime Clock)?> PickOldestDueServerAsync(IEnumerable<int> serverIds, CancellationToken cancellationToken)
    {
        var candidates = serverIds.Where(_cursors.ContainsKey).Distinct().ToList();
        if (candidates.Count == 0)
        {
            return null;
        }

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
        DateTime clock = await QueryTagMapStore.ClockAsync(connection, cancellationToken).ConfigureAwait(false);
        int? oldest = null;
        DateTime oldestRebuiltAt = DateTime.MaxValue;
        foreach (int serverId in candidates)
        {
            DateTime rebuiltAt = _cursors[serverId].RebuiltAt;
            if (_ageBackoffUntil.TryGetValue(serverId, out DateTime until))
            {
                if (until > clock)
                {
                    continue;
                }

                _ageBackoffUntil.Remove(serverId);
            }

            if (clock - rebuiltAt >= _maxRebuildAge && rebuiltAt < oldestRebuiltAt)
            {
                oldest = serverId;
                oldestRebuiltAt = rebuiltAt;
            }
        }

        return oldest is { } picked ? (picked, clock) : null;
    }

    /// <summary>
    /// The groups the servers of one pass are rebuilt in (#9705), from the store's row estimates. One server needs no
    /// estimate. When the estimates cannot be read every server is a group of one, which is one read of each table per server.
    /// </summary>
    private async Task<List<List<int>>> FormRebuildGroupsAsync(List<int> serverIds, CancellationToken cancellationToken)
    {
        Dictionary<int, double>? estimates = null;
        if (serverIds.Count > 1)
        {
            try
            {
                await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
                estimates = await QueryTagMapStore.ReadRebuildRowEstimatesAsync(connection, serverIds, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger?.LogWarning("Query-tag map: reading the row estimates for the rebuild failed; each server is read alone: {Message}", ex.Message);
            }
        }

        return QueryTagRebuildGroups.Form(serverIds, estimates, _rebuildGroupRows);
    }

    /// <summary>
    /// Rebuilds the servers of one group (#9705): one read transaction, then each server's map write in its own transaction. A
    /// failed read of a group of several servers rebuilds each alone in the same pass, so one server whose read fails every
    /// pass does not keep its group from their maps. A failed server keeps its map and cursor.
    /// </summary>
    /// <returns>The servers whose rebuild failed.</returns>
    private async Task<List<int>> RebuildGroupAsync(IReadOnlyList<int> group, QueryTagMapSnapshot snapshot, CancellationToken cancellationToken)
    {
        var merges = new Dictionary<int, QueryTagRebuildMerge>();
        foreach (int serverId in group)
        {
            merges[serverId] = new QueryTagRebuildMerge(serverId, snapshot.Assignments, snapshot.Rules, snapshot.TagIdsByName);
        }

        DateTime clock;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);

            /* The clock is read before the sightings, so a sighting written while the rebuild runs is at or after the cursor. */
            clock = await QueryTagMapStore.ClockAsync(connection, cancellationToken).ConfigureAwait(false);
            await using var read = await QueryTagMapStore.BeginRebuildReadAsync(connection, cancellationToken).ConfigureAwait(false);

            /* The slim rows first, then the sightings: a key's first sighting drops what its slim rows resolved to (#9705). */
            await foreach (var (serverId, row) in QueryTagMapStore.ReadRebuildRowsAsync(connection, group, QueryTagMapStore.RebuildSlimSightings, _rebuildPageBlocks, cancellationToken).ConfigureAwait(false))
            {
                merges[serverId].AddSlim(row);
            }

            await foreach (var (serverId, row) in QueryTagMapStore.ReadRebuildRowsAsync(connection, group, QueryTagMapStore.RebuildSightings, _rebuildPageBlocks, cancellationToken).ConfigureAwait(false))
            {
                merges[serverId].Add(row);
            }

            /* The keys whose winning sightings disagree: the first one in order decides, so they are read back through the unique
               index, in the same snapshot, and each answer goes back into its server's merge. */
            bool orderedPlans = false;
            foreach (int serverId in group)
            {
                var merge = merges[serverId];
                var needOrder = merge.KeysNeedingOrder();
                if (needOrder.Count > 0 && !orderedPlans)
                {
                    await QueryTagMapStore.UseOrderedReadPlansAsync(connection, cancellationToken).ConfigureAwait(false);
                    orderedPlans = true;
                }

                for (int at = 0; at < needOrder.Count; at += _keysPerServerPerPass)
                {
                    var batch = needOrder.GetRange(at, Math.Min(_keysPerServerPerPass, needOrder.Count - at));
                    var sightingsByKey = await QueryTagMapStore.ReadSightingsOfKeysAsync(connection, serverId, batch, cancellationToken).ConfigureAwait(false);
                    foreach (var key in batch)
                    {
                        merge.SetOrdered(
                            QueryTagMapStore.KindOf(key.KeyKind),
                            key.Key,
                            sightingsByKey.TryGetValue((key.KeyKind, key.Key), out var sightings)
                                ? QueryTagResolver.Resolve(serverId, sightings, snapshot.Assignments, snapshot.Rules, snapshot.TagIdsByName)
                                : QueryTagResolution.None);
                    }
                }
            }

            await read.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && group.Count == 1)
        {
            _logger?.LogWarning("Query-tag map: the rebuild for server {ServerId} failed and its previous map stays: {Message}", group[0], ex.Message);
            return group.ToList();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* The group's merges are let go before any server is read again, so the pass never holds more than one group. */
            merges.Clear();
            _logger?.LogWarning("Query-tag map: the rebuild read for a group of {Servers} servers failed; each of them is read alone: {Message}", group.Count, ex.Message);
            var failedAlone = new List<int>();
            foreach (int serverId in group)
            {
                cancellationToken.ThrowIfCancellationRequested();
                failedAlone.AddRange(await RebuildGroupAsync(new[] { serverId }, snapshot, cancellationToken).ConfigureAwait(false));
            }

            return failedAlone;
        }

        /* Each merge makes its map rows as the write takes them, a batch at a time: no list of a server's map rows is built
           (#9705). A merge is let go as soon as its map is written, so the group's state shrinks with each write. */
        var failed = new List<int>();
        var next = new Cursor(clock - ExtendOverlap, string.Empty, string.Empty, clock);
        foreach (int serverId in group)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryTags, cancellationToken).ConfigureAwait(false);
                await QueryTagMapStore.ReplaceMapAsync(connection, serverId, merges[serverId].MapRows(), cancellationToken, Stored(next, snapshot), _mapWriteBatchRows).ConfigureAwait(false);
                _cursors[serverId] = next;
                _ageBackoffUntil.Remove(serverId);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed.Add(serverId);
                _logger?.LogWarning("Query-tag map: the rebuild for server {ServerId} failed and its previous map stays: {Message}", serverId, ex.Message);
            }

            merges.Remove(serverId);
        }

        return failed;
    }

    /// <summary>
    /// A server with no in-memory cursor takes the cursor the last process stored, when every condition says the map on disk is
    /// the one that cursor describes (#9308). False means rebuild.
    /// </summary>
    private async Task<bool> TryAdoptStoredCursorAsync(NpgsqlConnection connection, int serverId, QueryTagMapSnapshot snapshot, CancellationToken cancellationToken)
    {
        if (snapshot.BuiltVersion != snapshot.RulesVersion)
        {
            return false;
        }

        var stored = await QueryTagMapStore.ReadCursorAsync(connection, serverId, cancellationToken).ConfigureAwait(false);
        if (stored is null || stored.RulesVersion != snapshot.RulesVersion)
        {
            return false;
        }

        DateTime clock = await QueryTagMapStore.ClockAsync(connection, cancellationToken).ConfigureAwait(false);
        if (clock - stored.Since >= MaxStoredCursorAge)
        {
            return false;
        }

        _cursors[serverId] = new Cursor(stored.Since, stored.AfterKind, stored.AfterKey, stored.RebuiltAt);
        return true;
    }

    private static QueryTagMapStoredCursor Stored(Cursor cursor, QueryTagMapSnapshot snapshot) =>
        new(snapshot.RulesVersion, cursor.Since, cursor.AfterKind, cursor.AfterKey, cursor.RebuiltAt);

    private async Task ExtendServerAsync(NpgsqlConnection connection, int serverId, QueryTagMapSnapshot snapshot, CancellationToken cancellationToken)
    {
        /* RunMapPassAsync rebuilds a server with no cursor, so by here it has one. */
        var cursor = _cursors[serverId];
        DateTime clock = await QueryTagMapStore.ClockAsync(connection, cancellationToken).ConfigureAwait(false);

        var changed = await QueryTagMapStore.ReadChangedKeysAsync(
            connection, serverId, cursor.Since, cursor.AfterKind, cursor.AfterKey, _keysPerServerPerPass, cancellationToken).ConfigureAwait(false);
        var rows = new List<QueryTagMapRow>();
        if (changed.Count > 0)
        {
            var sightingsByKey = await QueryTagMapStore.ReadSightingsOfKeysAsync(connection, serverId, changed, cancellationToken).ConfigureAwait(false);
            foreach (var key in changed)
            {
                if (sightingsByKey.TryGetValue((key.KeyKind, key.Key), out var sightings))
                {
                    AddResolved(rows, serverId, sightings, snapshot);
                }
            }
        }

        /* A full page means more may wait: step past the last key. A short page drained everything up to the clock. */
        var next = changed.Count >= _keysPerServerPerPass
            ? new Cursor(changed[^1].LastSeen, changed[^1].KeyKind, changed[^1].Key, cursor.RebuiltAt)
            : new Cursor(clock - ExtendOverlap, string.Empty, string.Empty, cursor.RebuiltAt);
        await QueryTagMapStore.UpsertMapAsync(connection, serverId, rows, cancellationToken, Stored(next, snapshot)).ConfigureAwait(false);
        _cursors[serverId] = next;
    }

    private static void AddResolved(List<QueryTagMapRow> rows, int serverId, List<QueryTagSighting> sightings, QueryTagMapSnapshot snapshot)
    {
        var resolution = QueryTagResolver.Resolve(serverId, sightings, snapshot.Assignments, snapshot.Rules, snapshot.TagIdsByName);
        if (!resolution.HasTag)
        {
            return;
        }

        rows.Add(QueryTagMapStore.MapRow(sightings[0].KeyKind, sightings[0].Key, resolution));
    }

    private readonly record struct Cursor(DateTime Since, string AfterKind, string AfterKey, DateTime RebuiltAt);
}
