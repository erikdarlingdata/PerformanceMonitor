/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Whether the last deviation sweep SKIPPED its maintenance block on a write-lock timeout (#2266), so a long contention
    /// logs once. A sustained skip stops baseline seeding and healing, and an unhealed baseline inverts the alert (#2189).
    /// <para>Per server, never pruned.</para>
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<int, bool> _lastMaintenanceSkipped = new();

    /// <summary>
    /// #9233: the servers whose maintenance skipped in the current burst, with the holder each named, waiting for ONE line. The alert engine
    /// sweeps servers one at a time and a held lock skips them all. The first skip of a burst joins this list and starts
    /// <see cref="_skipLogTimer"/>, a fixed window. Later skips only join. The line is written when the window ends and names every server in it.
    /// The window is not reset by later skips: a stuck lock keeps skipping, and a sliding window would never log.
    /// </summary>
    private readonly List<(string Server, string Holder)> _skipsThisCycle = new();
    private readonly object _skipLogGate = new();
    private System.Threading.Timer? _skipLogTimer;

    /// <summary>
    /// How long after the first skip of a burst the line is written. One sweep waits up to the write-lock budget before it skips,
    /// so the default is that budget plus five seconds, long enough for every server of the sweep to join. A test sets a long time and calls <see cref="FlushMaintenanceSkipLog"/>.
    /// </summary>
    internal TimeSpan? MaintenanceSkipLogQuietPeriodOverride { get; set; }

    private TimeSpan MaintenanceSkipLogQuietPeriod =>
        MaintenanceSkipLogQuietPeriodOverride ?? _backgroundWriteLockBudget + TimeSpan.FromSeconds(5);

    /// <summary>One alert round's wait for the write lock (#14023). The round's servers take turns and share one budget. Once it ran out,
    /// <see cref="SkipHolder"/> is set and the servers after it skip their maintenance without asking.</summary>
    private sealed class MaintenanceRound(TimeSpan budget)
    {
        internal SemaphoreSlim Turn { get; } = new(1, 1);
        internal TimeSpan Left { get; set; } = budget;
        internal string? SkipHolder { get; set; }
    }

    /* Null on an instance that runs no alert rounds, such as the override editor's: its read waits for itself. */
    private MaintenanceRound? _maintenanceRound;

    /// <summary>Starts the next round: its database-state maintenance waits for the write lock once in all, not once per server (#14023).</summary>
    internal void BeginDatabaseStateRound() => Volatile.Write(ref _maintenanceRound, new MaintenanceRound(_backgroundWriteLockBudget));

    private async Task<LockedConnection> OpenMaintenanceConnectionAsync(MaintenanceRound? round)
    {
        if (round is null)
        {
            return await OpenWriteConnectionAsync();
        }

        var asked = Stopwatch.GetTimestamp();
        var writeLock = _duckDb.AcquireWriteLock(timeout: round.Left);
        var left = round.Left - Stopwatch.GetElapsedTime(asked);
        round.Left = left > TimeSpan.Zero ? left : TimeSpan.Zero;
        return await OpenLockedAsync(writeLock);
    }

    private void NoteMaintenanceSkipped(string server, string holder)
    {
        lock (_skipLogGate)
        {
            _skipsThisCycle.Add((server, holder));
            _skipLogTimer ??= new System.Threading.Timer(_ => FlushMaintenanceSkipLog(), null, MaintenanceSkipLogQuietPeriod, System.Threading.Timeout.InfiniteTimeSpan);
        }
    }

    /// <summary>Writes the one line for the servers waiting in <see cref="_skipsThisCycle"/>, if any, and empties the list.</summary>
    internal void FlushMaintenanceSkipLog()
    {
        (string Server, string Holder)[] skipped;
        lock (_skipLogGate)
        {
            _skipLogTimer?.Dispose();
            _skipLogTimer = null;
            skipped = _skipsThisCycle.ToArray();
            _skipsThisCycle.Clear();
        }

        if (skipped.Length == 0)
        {
            return;
        }

        AppLogger.Warn(nameof(GetDatabaseStateDeviationsAsync),
            MaintenanceSkippedWarning(skipped.Select(x => x.Server).ToList(), skipped.Select(x => x.Holder).Distinct(StringComparer.Ordinal).ToList(), _backgroundWriteLockBudget));
    }
    /* Effective state = STANDBY for a read-only log-shipping secondary (is_in_standby), else the raw
       state_desc. A standby secondary reports state_desc = ONLINE with is_in_standby = 1 and flips through
       RESTORING on every log restore; collapsing it to a single stable STANDBY token means it baselines as
       STANDBY and never churns. Composed identically in the seed, the deviation read, the editor and reset. */
    private const string EffectiveStateSql = "CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END";

    /* The two places a database_states snapshot can be read from. Every read in this file (the alert sweep, the
       override editor and the re-baseline button) takes its snapshots from one of these two and from nothing
       else. */
    private const string HotDatabaseStates = "database_states";
    private const string ArchivedDatabaseStates = "v_database_states";

    /// <summary>The table or view ONE database-state read takes its snapshots from, and what that source can support.</summary>
    /// <param name="Table">Named by every statement of the read: <see cref="HotDatabaseStates"/> or <see cref="ArchivedDatabaseStates"/>.</param>
    /// <param name="Newest">The newest collection time the source holds for the server, or null when it holds none.</param>
    /// <param name="Previous">The collection time before <paramref name="Newest"/>, or null when the source holds fewer than two, the least the deviation rule compares.</param>
    private sealed record DatabaseStatesSource(string Table, DateTime? Newest, DateTime? Previous)
    {
        public bool HasTwoSnapshots => Previous.HasValue;

        /// <summary>The newest snapshot is older than the age at which archival moves rows out of the hot tables
        /// (<see cref="ArchiveService.HotDataDays"/> days), so the archive's last rows are not the server's state now.</summary>
        public bool IsStale => Newest is { } newest && DateTime.UtcNow - newest > TimeSpan.FromDays(ArchiveService.HotDataDays);

        /// <summary>Two snapshots to compare, and a newest one that is not stale.</summary>
        public bool HasVerdict => HasTwoSnapshots && !IsStale;
    }

    /// <summary>
    /// The one source a database-state read uses: <c>database_states</c> if it has two snapshots for the server, else
    /// <c>v_database_states</c> (hot plus archive) if that does, else the hot table (new server). The sweep, override editor
    /// and re-baseline all use it.
    /// <para>Needed because an empty hot table (after a reset or a long gap) reads as "no databases": the prune would delete
    /// every auto-baseline and every database would read as recovered.</para>
    /// <para>The caller holds a lock until its reads finish, so archive-and-reset cannot empty the source. A failed read
    /// throws and the check is skipped, never resolving an alert.</para>
    /// </summary>
    private static async Task<DatabaseStatesSource> ChooseDatabaseStatesSourceAsync(LockedConnection connection, int serverId, DateTime? since = null)
    {
        var hot = await ProbeDatabaseStatesAsync(connection, HotDatabaseStates, serverId, since);
        if (hot.HasTwoSnapshots)
        {
            return hot;
        }

        var archived = await ProbeDatabaseStatesAsync(connection, ArchivedDatabaseStates, serverId, since);
        return archived.HasTwoSnapshots ? archived : hot;
    }

    /// <summary>The newest collection time in <paramref name="table"/> for the server, and whether an older one exists, the pair the deviation
    /// read compares. Finding a second time does not need a count of every distinct time.</summary>
    private static async Task<DatabaseStatesSource> ProbeDatabaseStatesAsync(LockedConnection connection, string table, int serverId, DateTime? since)
    {
        using var probe = connection.CreateCommand();
        var floor = since is null ? "" : " AND collection_time >= $2";
        probe.CommandText = $@"
WITH newest AS (
    SELECT MAX(collection_time) AS t FROM {table} WHERE server_id = $1{floor}
)
SELECT
    (SELECT t FROM newest),
    (SELECT MAX(collection_time) FROM {table} WHERE server_id = $1 AND collection_time < (SELECT t FROM newest){floor})";
        probe.Parameters.Add(new DuckDBParameter { Value = serverId });
        if (since is { } floorTime)
        {
            probe.Parameters.Add(new DuckDBParameter { Value = floorTime });
        }

        using var reader = await probe.ExecuteReaderAsync();
        await reader.ReadAsync();
        DateTime? newest = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
        return new DatabaseStatesSource(table, newest, reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    /// <summary>#9196: how this service's lines name a server: its quoted display name from the main window's map, else the MCP host's lookup.
    /// A server neither knows keeps its storage id.</summary>
    internal string ServerLabelForLog(int serverId)
    {
        string? name = null;
        if (DisplayNames?.Invoke() is { } map && map.TryGetValue(serverId, out var mapped))
        {
            name = mapped;
        }

        name ??= ServerDisplayNameLookup?.Invoke(serverId);
        return string.IsNullOrWhiteSpace(name)
            ? serverId.ToString(CultureInfo.InvariantCulture)
            : $"'{name}'";
    }

    /// <summary>
    /// The Warning for a skipped maintenance cycle (#2266). <paramref name="budget"/> is the write-lock wait the call really
    /// had (5 s in the shipped app, two minutes in Lite.Tests), not a number written into the text.
    /// </summary>
    internal static string MaintenanceSkippedWarning(string server, string holder, TimeSpan budget) =>
        MaintenanceSkippedWarning(new[] { server }, new[] { holder }, budget);

    /// <summary>
    /// #9233: the one line for a skipped cycle, naming every server it skipped. The holders are the distinct ones the skipped servers
    /// saw (usually one), joined with a bar.
    /// </summary>
    internal static string MaintenanceSkippedWarning(IReadOnlyList<string> servers, IReadOnlyList<string> holders, TimeSpan budget) =>
        (servers.Count == 1 ? $"server {servers[0]}" : $"servers {string.Join(", ", servers)}") +
            ": skipped this cycle's database-state maintenance: could not acquire the " +
            $"store write lock within {budget.TotalSeconds.ToString("0.##", CultureInfo.InvariantCulture)}s ({string.Join(" | ", holders)}). Baselines are not being " +
            "seeded or healed while this persists (#2189/#2203); deviations are still read. Expected " +
            "occasionally. If it repeats, the write lock is contended.";

    /// <summary>
    /// Databases deviating from their expected state in the TWO newest collections, so restart transients do not page.
    /// First auto-seeds missing baselines, except <see cref="DatabaseStateTokens.NeverBaselinedSqlList"/> states, heals an
    /// auto-baseline of one of those to ONLINE once ONLINE (#2189, never a user override or OFFLINE/STANDBY), forgets the
    /// alerted state of recovered databases (#2203) and prunes dropped ones.
    /// <para>One source for the sweep (<see cref="ChooseDatabaseStatesSourceAsync"/>), under its write lock.</para>
    /// <para>Returns null (no verdict, the engine fires and resolves nothing), not an empty list, when the source has under
    /// two snapshots or its newest is older than <see cref="ArchiveService.HotDataDays"/> days. The seed still runs on one
    /// fresh snapshot. Nothing runs on a stale source.</para>
    /// </summary>
    public async Task<List<DatabaseStateInfo>?> GetDatabaseStateDeviationsAsync(int serverId)
    {
        /* #2208: the sweep INSERTs, UPDATEs and DELETEs, so it runs under the WRITE lock — which is what its own
           contract asks for ("operations that must not race with archival or compaction"). It used the READ
           lock, which was wrong twice over: the writes could interleave with archival, and holding a read lock
           across several statements starves writers, because a ReaderWriterLockSlim writer waits for every
           reader to drain and OpenWriteConnectionAsync gives up after 5 seconds. That is how this surfaced — an
           unrelated server-tags test timed out acquiring the write lock while this method held the read lock,
           on a static lock shared by the whole process.

           The source is chosen under that same write lock, and the deviation read runs under it too. The
           archive-and-reset takes the write lock to empty the hot table, so it cannot run between the choice and
           the reads; a source chosen under a lock released first could be emptied before the read, and an empty
           read means "every database recovered".

           BEST-EFFORT. If archival holds the write lock for the whole 5-second wait, the sweep is skipped for
           this cycle and the deviation read still runs, under the read lock, with the source chosen under that
           same read lock. A cycle without seeding is a cycle where a brand-new database has no baseline yet,
           which the no-baseline arm already handles. The alternative — letting the timeout escape — would either
           crash the sweep or, if swallowed into an empty result, read as "every database recovered" and clear
           the alert memory for all of them. Skipping maintenance is the only failure mode here that loses
           nothing. */
        var maintenanceSkipped = false;
        var skipHolder = "holder unknown";
        var judged = false;
        List<DatabaseStateInfo>? deviations = null;
        var round = Volatile.Read(ref _maintenanceRound);
        if (round is not null)
        {
            await round.Turn.WaitAsync();
        }

        try
        {
            if (round?.SkipHolder is { } roundHolder)
            {
                maintenanceSkipped = true;
                skipHolder = roundHolder;
            }
            else
            {
                using var maintenance = await OpenMaintenanceConnectionAsync(round);
                deviations = await SweepDatabaseStatesAsync(maintenance, serverId);
                judged = true;
            }
        }
        catch (TimeoutException ex)
        {
            /* Something holds the write lock (#5650: named when the lock registry knows who). Skip this cycle's maintenance and read anyway —
               see the block comment at the top of the method for why skipping is the only lossless option. */
            maintenanceSkipped = true;
            if (ex is StoreLockTimeoutException typed && typed.Holders.Count > 0)
            {
                skipHolder = StoreLockTimeoutException.FormatHolders(typed.Holders);
            }

            if (round is not null)
            {
                round.SkipHolder = skipHolder;
            }
        }
        finally
        {
            round?.Turn.Release();
        }

        /* #2266: report the skip, on the TRANSITION. Warn rather than Error, because a single skipped cycle is
           the expected benign outcome of colliding with archival and the next sweep re-runs everything; it is a
           SUSTAINED run of them that means baselines have stopped being seeded and healed. One line when it
           starts and one when it recovers, rather than a line per sweep that would read as noise and be
           filtered — which is how the silence would effectively return. */
        if (maintenanceSkipped)
        {
            if (!_lastMaintenanceSkipped.TryGetValue(serverId, out var wasSkipped) || !wasSkipped)
            {
                _lastMaintenanceSkipped[serverId] = true;
                NoteMaintenanceSkipped(ServerLabelForLog(serverId), skipHolder);
            }
        }
        else if (_lastMaintenanceSkipped.TryGetValue(serverId, out var hadSkipped) && hadSkipped)
        {
            _lastMaintenanceSkipped[serverId] = false;
            AppLogger.Info(nameof(GetDatabaseStateDeviationsAsync),
                $"server {ServerLabelForLog(serverId)}: database-state maintenance is running again after one or more skipped " +
                "cycles (#2266).");
        }

        if (judged)
        {
            return deviations;
        }

        /* The write lock was busy, so the sweep above did not run. Read under the read lock instead, choosing the
           source under that same lock; the archive-and-reset takes the write lock and cannot run in between. */
        using var connection = await OpenConnectionAsync();
        var source = await ChooseDatabaseStatesSourceAsync(connection, serverId);
        return source.HasVerdict
            ? await ReadDatabaseStateDeviationsAsync(connection, serverId, source.Table)
            : null;
    }

    /// <summary>The sweep under the caller's write lock: chooses the source, runs the baseline maintenance and reads the deviations from it, so
    /// nothing can empty the source between steps. Null is "no verdict" (see <see cref="GetDatabaseStateDeviationsAsync"/>).</summary>
    private static async Task<List<DatabaseStateInfo>?> SweepDatabaseStatesAsync(LockedConnection maintenance, int serverId)
    {
        var source = await ChooseDatabaseStatesSourceAsync(maintenance, serverId);
        var src = source.Table;

        /* A newest snapshot older than the age at which archival moves rows out of the hot tables is not the
           state of the server now: it is what the archive kept when the server stopped reporting. Nothing is
           learned from it and nothing is changed because of it. */
        if (source.IsStale)
        {
            return null;
        }

        /* Seed missing baselines from the latest snapshot (insert-if-absent; effective state). An integrity
           or transient state is never learned: a critical first observation stays pending and alerts via the
           no-baseline arm below, and a transient one stays pending SILENTLY until it settles. */
        using (var seed = maintenance.CreateCommand())
        {
            seed.CommandText = $@"
INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at)
SELECT $1, ds.database_name, {EffectiveStateSql}, false, $2
FROM {src} ds
WHERE ds.server_id = $1
AND   ds.collection_time = (SELECT MAX(collection_time) FROM {src} WHERE server_id = $1)
AND   ds.state_desc IS NOT NULL
AND   {EffectiveStateSql} NOT IN ({DatabaseStateTokens.NeverBaselinedSqlList})
AND   NOT EXISTS (
    SELECT 1 FROM config_database_state_expected e
    WHERE e.server_id = $1 AND e.database_name = ds.database_name
)";
            seed.Parameters.Add(new DuckDBParameter { Value = serverId });
            seed.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
            await seed.ExecuteNonQueryAsync();
        }

        /* One snapshot is enough to seed a baseline, and seeding only adds missing rows. It is not enough for the
           heal, the forget and the prune, which treat the newest snapshot as the full list of databases, nor for
           the deviation read, which compares two. With fewer than two there is no verdict, and the rest leaves
           the store as it is. */
        if (!source.HasTwoSnapshots)
        {
            return null;
        }

        /* #2189: re-learn an ILLEGITIMATE inferred baseline as ONLINE once the database reaches ONLINE — the
           seed's own rule applied after the fact. An expectation recording a state the seed would refuse to
           learn is not a baseline, it is a snapshot of a database mid-something, and left alone it inverts
           the alert permanently. The widened seed above cannot fix that on its own because it only governs
           rows that do not exist yet; this heals the ones already written, by the old seed or by "reset to
           current" pressed during a restore or an outage (that path records whatever it sees, no filter).

           Two gates. is_user_override = false: an operator who declared an expected state meant it, and a
           database parked at expected OFFLINE must still alert when it comes back ONLINE. And the state list
           is NOT "anything that is not ONLINE" — OFFLINE and STANDBY are steady states worth learning, and
           leaving one is real news: a STANDBY secondary that turns up ONLINE has stopped being a secondary
           (somebody recovered it, log shipping is broken), and an auto-OFFLINE database brought up for an
           hour and re-parked would come back deviating forever. Both are this bug's own shape.

           The EFFECTIVE state is what is matched, never state_desc — a standby secondary reports
           state_desc = 'ONLINE' with is_in_standby set, so matching the raw column would re-baseline every
           log-shipping secondary to ONLINE and then alert it forever for being STANDBY. Uncorrelated
           IN (...), like the prune below. */
        using (var heal = maintenance.CreateCommand())
        {
            heal.CommandText = $@"
UPDATE config_database_state_expected
SET expected_state = 'ONLINE',
    updated_at = $2
WHERE server_id = $1
AND   is_user_override = false
AND   expected_state IN ({DatabaseStateTokens.NeverBaselinedSqlList})
AND   database_name IN (
    SELECT ds.database_name
    FROM {src} ds
    WHERE ds.server_id = $1
    AND   ds.collection_time = (SELECT MAX(collection_time) FROM {src} WHERE server_id = $1)
    AND   {EffectiveStateSql} = 'ONLINE'
)";
            heal.Parameters.Add(new DuckDBParameter { Value = serverId });
            heal.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
            await heal.ExecuteNonQueryAsync();
        }

        /* #2203: forget the announced-state for any database the store now shows back AT its expected state, so
           this cycle judges against a healed memory. Darling learned why this must be store-derived rather than
           engine-derived (#2166): the engine also clears on the falling edge it witnesses, but that path is
           reachable only through an in-memory active set that empties on every restart, so a restart landing
           between an alert and the recovery left the memory sticky FOREVER and silently swallowed the next
           episode. Asking the store cannot have that gap. One sample at expected is enough where the deviation
           rule needs two: clearing can only cause an extra alert, never a missed one, and a flap cannot exploit
           it because a flap never survives the two-sample test to alert at all.

           Placed AFTER the #2189 heal, not before the seed, because the heal REWRITES expected_state: a database
           whose illegitimate RESTORING baseline was just healed to ONLINE is, from this statement's point of
           view, a database that has arrived back at its expected state, and its memory is about a deviation that
           no longer exists. Running first would leave that dead memory for a cycle. Ordering against the seed is
           immaterial either way — a row the seed just inserted has a NULL memory, which this skips. */
        using (var clearRecovered = maintenance.CreateCommand())
        {
            clearRecovered.CommandText = $@"
UPDATE config_database_state_expected AS e
SET last_alerted_state = NULL,
    last_alerted_at = NULL
WHERE e.server_id = $1
AND   e.last_alerted_state IS NOT NULL
AND   (e.expected_state = '{DatabaseStateTokens.Ignore}'
       OR EXISTS (
           SELECT 1 FROM {src} ds
           WHERE ds.server_id = $1
           AND   ds.collection_time = (SELECT MAX(collection_time) FROM {src} WHERE server_id = $1)
           AND   ds.database_name = e.database_name
           AND   {EffectiveStateSql} = e.expected_state
       ))";
            clearRecovered.Parameters.Add(new DuckDBParameter { Value = serverId });
            await clearRecovered.ExecuteNonQueryAsync();
        }

        /* Tidy auto-baselines for databases no longer in the newest snapshot (dropped/renamed). User
           overrides are kept — an operator's intent shouldn't vanish because a database is briefly gone.

           The EXISTS guard: with no snapshot at all for the server in the chosen source, "not in the newest
           snapshot" is true of every row, so without it this statement deleted every auto-baseline. An empty
           source is missing data, not a list of dropped databases. */
        using (var prune = maintenance.CreateCommand())
        {
            prune.CommandText = $@"
DELETE FROM config_database_state_expected
WHERE server_id = $1
AND   is_user_override = false
AND   EXISTS (SELECT 1 FROM {src} WHERE server_id = $1)
AND   database_name NOT IN (
    SELECT database_name FROM {src}
    WHERE server_id = $1
    AND   collection_time = (SELECT MAX(collection_time) FROM {src} WHERE server_id = $1)
)";
            prune.Parameters.Add(new DuckDBParameter { Value = serverId });
            await prune.ExecuteNonQueryAsync();
        }

        return await ReadDatabaseStateDeviationsAsync(maintenance, serverId, src);
    }

    /// <summary>
    /// The Overview card's read (#12805): the alert's deviation select with none of its baseline maintenance, so it writes nothing and runs under
    /// the caller's read lock. Not collected unless two snapshots lie within <see cref="DatabaseStateCardRules.Freshness"/>
    /// of <paramref name="intervalMinutes"/>, the interval the server's collector is set to.
    /// </summary>
    internal static async Task<DatabaseStateCardRead> ReadCardDatabaseStatesAsync(LockedConnection connection, int serverId, DateTime nowUtc, int? intervalMinutes)
    {
        var since = DateTime.SpecifyKind(nowUtc - DatabaseStateCardRules.Freshness(intervalMinutes), DateTimeKind.Unspecified);
        var source = await ChooseDatabaseStatesSourceAsync(connection, serverId, since);
        return source.HasTwoSnapshots
            ? new DatabaseStateCardRead(true, await ReadDatabaseStateDeviationsAsync(connection, serverId, source.Table))
            : new DatabaseStateCardRead(false, []);
    }

    /// <summary>
    /// The two-snapshot deviation read, against the source the caller chose, on a connection whose lock the
    /// caller still holds.
    /// </summary>
    private static async Task<List<DatabaseStateInfo>> ReadDatabaseStateDeviationsAsync(LockedConnection connection, int serverId, string src)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $@"
WITH newest AS (
    SELECT MAX(collection_time) AS t FROM {src} WHERE server_id = $1
),
prev AS (
    SELECT MAX(collection_time) AS t FROM {src}
    WHERE server_id = $1 AND collection_time < (SELECT t FROM newest)
),
latest AS (
    SELECT ds.database_name, {EffectiveStateSql} AS eff
    FROM {src} ds
    WHERE ds.server_id = $1 AND ds.collection_time = (SELECT t FROM newest)
),
previous AS (
    SELECT ds.database_name, {EffectiveStateSql} AS eff
    FROM {src} ds
    WHERE ds.server_id = $1 AND ds.collection_time = (SELECT t FROM prev)
)
SELECT l.database_name, l.eff, COALESCE(e.expected_state, ''), COALESCE(e.last_alerted_state, ''), (SELECT t FROM newest)
FROM latest l
JOIN previous p
  ON p.database_name = l.database_name
LEFT JOIN config_database_state_expected e
  ON  e.server_id = $1
  AND e.database_name = l.database_name
WHERE (e.expected_state IS NULL
        AND l.eff IN ({DatabaseStateTokens.CriticalSqlList})
        AND p.eff IN ({DatabaseStateTokens.CriticalSqlList}))
   OR (e.expected_state IS NOT NULL AND e.expected_state <> '(ignore)'
        AND l.eff IS DISTINCT FROM e.expected_state
        AND p.eff IS DISTINCT FROM e.expected_state)
ORDER BY lower(l.database_name), l.database_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var items = new List<DatabaseStateInfo>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new DatabaseStateInfo
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                StateDesc = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ExpectedState = reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* #2203: what the engine last TOLD an operator about, so alreadyAnnounced can be true in
                   Lite the way it already is in Darling. Empty means never announced. */
                LastAlertedState = reader.IsDBNull(3) ? "" : reader.GetString(3),
                /* #5642: the newest database-state snapshot (naive-UTC collection_time), for the alert's newest-sample age line. */
                NewestSampleUtc = reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc)
            });
        }

        return items;
    }

    /// <summary>
    /// Every database in the newest snapshot, for the override editor: its current EFFECTIVE state joined to its expected state (and whether
    /// that is a user override or the auto-seeded baseline). Seeds and prunes first via the alert read so editor and alert agree on "expected",
    /// and reads the same source (<see cref="ChooseDatabaseStatesSourceAsync"/>), so the editor still lists databases after the archive-and-reset.
    /// Unlike the alert it has no age limit: an operator can set an override for a server that has not reported for a while.
    /// </summary>
    public async Task<List<DatabaseStateExpectedRow>> GetDatabaseStateExpectationsAsync(int serverId)
    {
        /* Reuse the seed/prune side-effect so the editor shows a baseline for every current database. The
           verdict it returns is not needed here: null only means the alert has nothing to say this pass. */
        await GetDatabaseStateDeviationsAsync(serverId);

        using var connection = await OpenConnectionAsync();
        /* Chosen under the read lock this read holds, so the archive-and-reset cannot empty it in between. */
        var src = (await ChooseDatabaseStatesSourceAsync(connection, serverId)).Table;
        using var command = connection.CreateCommand();
        command.CommandText = $@"
WITH latest AS (
    SELECT ds.database_name, {EffectiveStateSql} AS eff, ds.log_reuse_wait_desc
    FROM {src} ds
    WHERE ds.server_id = $1
    AND   ds.collection_time = (SELECT MAX(collection_time) FROM {src} WHERE server_id = $1)
)
SELECT
    l.database_name,
    l.eff,
    e.expected_state,
    e.is_user_override,
    l.log_reuse_wait_desc
FROM latest l
LEFT JOIN config_database_state_expected e
  ON  e.server_id = $1
  AND e.database_name = l.database_name
ORDER BY lower(l.database_name), l.database_name";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        var items = new List<DatabaseStateExpectedRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new DatabaseStateExpectedRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                CurrentState = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ExpectedState = reader.IsDBNull(2) ? "" : reader.GetString(2),
                IsUserOverride = !reader.IsDBNull(3) && reader.GetBoolean(3),
                LogReuseWaitDesc = reader.IsDBNull(4) ? null : reader.GetString(4)
            });
        }

        return items;
    }

    /// <summary>Sets a database's expected state (the override). Pass <see cref="DatabaseStateTokens.Ignore"/> to opt the database out of the
    /// alert. Upserts on (server_id, database_name) and marks the row a user override so a later auto-seed never clobbers it.</summary>
    public async Task SetDatabaseStateExpectedAsync(int serverId, string databaseName, string expectedState)
    {
        /* #2208: an upsert, so the WRITE lock. Unlike the deviation read's maintenance prologue this one does
           NOT swallow a timeout: it is a user action, and StoreLockTimeoutException says how long it
           waited and who held the lock (#5650), so the caller can show it. Silently dropping an operator's declared expected state would be
           the worst outcome available here. */
        using var connection = await OpenUserWriteConnectionAsync();
        using var command = connection.CreateCommand();
        /* now()::TIMESTAMP, not a bare current_timestamp: DuckDB resolves a bare current_timestamp against
           the table's columns (and errors) inside a VALUES row and an ON CONFLICT DO UPDATE SET, so the
           override write uses the function form — which binds as an expression everywhere. INSERT ... SELECT
           (not VALUES) for the same reason, matching the auto-seed and reset shape. */
        command.CommandText = @"
INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at)
SELECT $1, $2, $3, true, $4
ON CONFLICT (server_id, database_name)
DO UPDATE SET expected_state = EXCLUDED.expected_state, is_user_override = true, updated_at = EXCLUDED.updated_at";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = expectedState });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>Re-baselines a database: sets its expected state to its current EFFECTIVE state and clears the user-override flag. The current
    /// state comes from the source the alert sweep reads, so it works when the newest snapshots are only in the archive.</summary>
    public async Task ResetDatabaseStateExpectedToCurrentAsync(int serverId, string databaseName)
    {
        /* #2208: an upsert, so the WRITE lock, and the timeout surfaces for the same reason as the override
           write above — this is the operator pressing a button. */
        using var connection = await OpenUserWriteConnectionAsync();
        PreservedTableRestore.ThrowIfRestorePending(_duckDb.ArchivePath, PreservedTableRestore.ExpectedStateTable);
        /* Chosen under the write lock this write holds, so the archive-and-reset cannot empty it in between. */
        var src = (await ChooseDatabaseStatesSourceAsync(connection, serverId)).Table;
        using var command = connection.CreateCommand();
        command.CommandText = $@"
INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at)
SELECT $1, $2, {EffectiveStateSql}, false, $3
FROM {src} ds
WHERE ds.server_id = $1
AND   ds.database_name = $2
AND   ds.collection_time = (SELECT MAX(collection_time) FROM {src} WHERE server_id = $1)
ON CONFLICT (server_id, database_name)
DO UPDATE SET expected_state = EXCLUDED.expected_state, is_user_override = false, updated_at = EXCLUDED.updated_at";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = DateTime.UtcNow });
        await command.ExecuteNonQueryAsync();
    }
}

/// <summary>
/// One row of the database-state override editor: a database's current effective state alongside its
/// expected state (auto-seeded baseline or user override).
/// </summary>
public sealed class DatabaseStateExpectedRow
{
    public string DatabaseName { get; set; } = "";
    public string CurrentState { get; set; } = "";
    public string ExpectedState { get; set; } = "";
    public bool IsUserOverride { get; set; }
    public string? LogReuseWaitDesc { get; set; }

    public bool IsIgnored => ExpectedState == PerformanceMonitor.Alerting.DatabaseStateTokens.Ignore;
}
