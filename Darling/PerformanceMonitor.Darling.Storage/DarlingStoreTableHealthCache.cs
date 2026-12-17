/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using static PerformanceMonitor.Darling.Storage.DarlingStoreTableHealthReader;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>One part of the store health read (tables, indexes, partition index coverage or autovacuum settings) with the time the store finished
/// answering it. Every surface shows <see cref="ReadAtUtc"/> or the age, so a held answer is never shown as a new one.</summary>
public sealed record StoreHealthRead<T>(T Rows, DateTime ReadAtUtc)
{
    /// <summary>#11714: why a read older than <see cref="DarlingStoreTableHealthCache.StaleCap"/> was answered held (<see cref="StaleWaitOutcome.None"/> for
    /// every other read).</summary>
    public StaleWaitOutcome StaleWait { get; init; }

    /// <summary>Whole seconds between <see cref="ReadAtUtc"/> and <paramref name="utcNow"/>, never negative.</summary>
    public long AgeSeconds(DateTime utcNow) => Math.Max(0L, (long)(utcNow - ReadAtUtc).TotalSeconds);
}

/// <summary>#11714: what became of the new read a call wanted for a part past <see cref="DarlingStoreTableHealthCache.StaleCap"/> when the held part answered.</summary>
public enum StaleWaitOutcome
{
    /// <summary>The read is within the cap, or it is a new read.</summary>
    None = 0,

    /// <summary>The call's shared wait ran out before the new read finished. The read runs on.</summary>
    WaitedOut = 1,

    /// <summary>The call waited and the new read failed, so the held part is kept.</summary>
    RefreshFailed = 2,

    /// <summary>No new read was started for the call: one started less than <see cref="DarlingStoreTableHealthCache.Lifetime"/> ago and failed.</summary>
    NotStarted = 3,
}

/// <summary>The parts <see cref="DarlingStoreTableHealthCache"/> holds.</summary>
public enum StoreHealthPart
{
    /// <summary>The tables read.</summary>
    Tables,

    /// <summary>The indexes read.</summary>
    Indexes,

    /// <summary>The partition index coverage read.</summary>
    IndexCoverage,

    /// <summary>The autovacuum settings read.</summary>
    AutovacuumSettings,
}

/// <summary>
/// #11714: the one wait a call shares across the parts it asks for. The deadline starts when the window is first armed or first waited on, and
/// every part past <see cref="DarlingStoreTableHealthCache.StaleCap"/> waits for its refresh only until that one deadline, so a call on four parts
/// waits at most one budget, not four. Made by <see cref="DarlingStoreTableHealthCache.NewStaleWaitWindow"/>.
/// </summary>
public sealed class StaleWaitWindow
{
    private readonly Func<Task> _start;
    private readonly object _gate = new();
    private Task? _expired;

    internal StaleWaitWindow(Func<Task> start) => _start = start;

    /// <summary>Completes when the shared wait is over. The first read of it starts the wait.</summary>
    internal Task Expired
    {
        get
        {
            lock (_gate)
            {
                return _expired ??= _start();
            }
        }
    }
}

/// <summary>
/// #8924: the last answer of each <see cref="DarlingStoreTableHealthReader"/> read, held in process for
/// <see cref="Lifetime"/>. The table statement and the index statement call a size function for every relation and every
/// index of the store, chunks included, so each takes 3 to 8 s on a store with a few thousand indexes however few rows
/// the caller asks for. The catalogs they read move slowly (sizes, statistics, autovacuum counters), so a repeat inside
/// the lifetime answers from the held rows, and a caller cuts them (top, offset, candidates only, section) afterwards.
///
/// <para><b>Key.</b> One cache per <see cref="NpgsqlDataSource"/> (<see cref="For"/>): a data source is one store read as
/// one role, and what a role may see in the catalogs is part of the answer. The MCP tool and the web route each use their
/// host's data source, and the Viewer holds a cache on its data service.</para>
///
/// <para><b>Single flight (#9224).</b> A part is never read twice at once: a call that arrives while a read of that part is
/// running waits for that read instead of starting another, the read runs under no caller's token (each statement is still
/// bounded by <see cref="StorageCommandDeadlines.McpReadSeconds"/>), and a caller's own token ends only its wait. A part
/// that has never been read, or whose first read failed or ran past its limit, holds nothing, so the call reads the store
/// inline, and the next call after a failure reads it again.</para>
///
/// <para><b>Lifetime.</b> Five minutes, the lifetime of the other held reads whose figures move slowly
/// (<c>ReadAdmission.FleetCachedRoutes</c>, <c>ReadAdmission.ServerHeldRoutes</c>, the Viewer's store size). It is counted
/// from the moment the read finished, not from a wall-clock bucket, so a read of several seconds is held for the full
/// five minutes after it.</para>
///
/// <para><b>Held first, refreshed behind (#9224).</b> A cold pass takes 8 to 13 s on a store with thousands of chunks (the
/// size work is per relation), more than a caller should wait however it is trimmed. So a part already held is never waited
/// for: past <see cref="Lifetime"/> the call gets the held part at once, with its own <see cref="StoreHealthRead{T}.ReadAtUtc"/>,
/// and starts ONE read behind it. At most one refresh starts per part per <see cref="Lifetime"/>, counted from the last
/// attempt, so a refresh that failed (the held part is kept and <see cref="OnReadFailed"/> says so once) is tried again by the first
/// call a <see cref="Lifetime"/> after it. <see cref="WarmAsync"/> takes the first pass of every part when the service starts, so a
/// part is normally held before anyone asks. <c>fresh</c> still drops the held part and waits for a new read.</para>
///
/// <para><b>Cap on a held part (#11714).</b> With no call for a long time the held part is as old as the quiet spell, and the first call
/// after it would answer with that. A caller that passes <c>waitWhenOverCap</c> (the MCP tool and the web route) is held to
/// <see cref="StaleCap"/> instead: a part older than that is not answered at once. The call starts the one refresh (or joins the one
/// running) and waits for it. The wait is ONE <see cref="DefaultStaleWaitBudget"/> for the whole call (a <see cref="StaleWaitWindow"/>), however
/// many parts it asks for: the tool starts every part's refresh (<see cref="StartStaleRefresh"/>) before it waits on any, so four parts past
/// the cap wait together, not one after another. A refresh that finishes inside the window answers its part. A refresh that runs past it, or
/// fails, or is not started because one failed less than a <see cref="Lifetime"/> ago, leaves the part held, with <see cref="StoreHealthRead{T}.StaleWait"/>
/// saying which, and the caller sees its age past the cap. A part within the cap behaves exactly as above.</para>
/// </summary>
public sealed class DarlingStoreTableHealthCache
{
    /// <summary>How long a finished read is held.</summary>
    public static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    /// <summary>#11714: the age past which a held part is no longer answered at once to a caller that asked for the cap (four lifetimes).</summary>
    public static readonly TimeSpan StaleCap = TimeSpan.FromTicks(Lifetime.Ticks * 4);

    /// <summary>#11714: how long a call waits in total for the refreshes of the parts past <see cref="StaleCap"/> before it answers with the held parts.
    /// #11929: two seconds, the speed budget of a first call. A refresh of a large store takes about as long as the old five, so the call answered held
    /// after the whole wait; now it pays at most two, the refresh runs on behind it (under no caller's token) and the next call answers from it.</summary>
    public static readonly TimeSpan DefaultStaleWaitBudget = TimeSpan.FromSeconds(2);

    private static readonly ConditionalWeakTable<NpgsqlDataSource, DarlingStoreTableHealthCache> Stores = new();

    private readonly Func<DateTime> _clock;
    private readonly Func<NpgsqlDataSource, CancellationToken, Task<List<StoreTableHealthRow>>> _readTables;
    private readonly Func<NpgsqlDataSource, CancellationToken, Task<List<StoreIndexHealthRow>>> _readIndexes;
    private readonly Func<NpgsqlDataSource, CancellationToken, Task<List<StoreIndexCoverageRow>>> _readCoverage;
    private readonly Func<NpgsqlDataSource, CancellationToken, Task<StoreAutovacuumSettings>> _readAutovacuumSettings;
    private readonly object _gate = new();

    private HeldPart<IReadOnlyList<StoreTableHealthRow>> _tables;
    private HeldPart<IReadOnlyList<StoreIndexHealthRow>> _indexes;
    private HeldPart<IReadOnlyList<StoreIndexCoverageRow>> _coverage;
    private HeldPart<StoreAutovacuumSettings> _autovacuumSettings;
    private MeasuredSizePass? _lastNoted;
    private Task _writeTail = Task.CompletedTask;

    /// <summary>#11714: the wait a call gives the refreshes of every part past <see cref="StaleCap"/>, together. A test shortens it.</summary>
    internal TimeSpan StaleWaitBudget { get; set; } = DefaultStaleWaitBudget;

    /// <summary>#11714: the timer the shared wait runs on. A test hands in a task it completes itself.</summary>
    internal Func<TimeSpan, Task> StaleWaitDelay { get; set; } = static budget => Task.Delay(budget);

    /// <summary>#11714: the wait one call shares across the parts it asks for. Pass it to each <see cref="GetTablesAsync"/> and the others,
    /// and arm it with <see cref="StartStaleRefresh"/>. The deadline is <see cref="StaleWaitBudget"/> from the first part found past the cap.</summary>
    public StaleWaitWindow NewStaleWaitWindow()
    {
        var budget = StaleWaitBudget;
        var delay = StaleWaitDelay;
        return new StaleWaitWindow(() => delay(budget));
    }

    /// <summary>
    /// #11714: starts the refresh of <paramref name="part"/> when it is held and past <see cref="StaleCap"/> (under the same once-per-<see cref="Lifetime"/>
    /// rule as a call that waits, and joining the one running), and starts <paramref name="window"/>'s deadline. It waits for nothing and starts
    /// nothing for a part that is held within the cap or not held. A call on several parts runs this for each before it waits on any, so their
    /// refreshes run together and share the one deadline.
    /// </summary>
    public void StartStaleRefresh(StoreHealthPart part, NpgsqlDataSource postgres, StaleWaitWindow window)
    {
        ArgumentNullException.ThrowIfNull(window);
        switch (part)
        {
            case StoreHealthPart.Tables:
                _ = ReadAsync(ref _tables, "tables", NoticingSizes(_readTables), postgres, false, false, window, true, CancellationToken.None);
                break;
            case StoreHealthPart.Indexes:
                _ = ReadAsync(ref _indexes, "indexes", NoticingSizes(_readIndexes), postgres, false, false, window, true, CancellationToken.None);
                break;
            case StoreHealthPart.IndexCoverage:
                _ = ReadAsync(ref _coverage, "partition index coverage", _readCoverage, postgres, false, false, window, true, CancellationToken.None);
                break;
            default:
                _ = ReadOneAsync(ref _autovacuumSettings, "autovacuum settings", _readAutovacuumSettings, postgres, false, false, window, true, CancellationToken.None);
                break;
        }
    }

    /// <summary>Told once for each read that failed outside a caller's wait: a refresh behind a held part (the held part is kept) and a
    /// part of <see cref="WarmAsync"/>. The service logs it and the Viewer writes it to its log; with none set the failure is silent.</summary>
    public Action<string, Exception>? OnReadFailed { get; set; }

    /// <summary>
    /// #9374: told once for each size pass that finished under a tables or indexes read of this cache (a warm, a refresh or a fresh read), with the
    /// data source it ran on and the pass. The service writes the pass to the store here (<see cref="StoreRelationSizesStore.WriteAsync"/>), so the
    /// store sees no size pass of its own. Writes run one at a time in the background and never delay or fail the read that took the pass: a failed
    /// write is reported to <see cref="OnReadFailed"/> as "relation sizes write". A pass shared by the tables read and the indexes read is told once.
    /// </summary>
    public Func<NpgsqlDataSource, MeasuredSizePass, CancellationToken, Task>? OnSizesMeasured { get; set; }

    /// <summary>A cache over the reader's own statements, on the wall clock.</summary>
    public DarlingStoreTableHealthCache()
        : this(
            static () => DateTime.UtcNow,
            DarlingStoreTableHealthReader.GetAsync,
            DarlingStoreTableHealthReader.GetIndexesAsync,
            DarlingStoreTableHealthReader.GetIndexCoverageAsync)
    {
    }

    /// <summary>The same cache over <paramref name="clock"/> (a UTC reading) and the reads given. A test hands in a
    /// clock it steps across <see cref="Lifetime"/> and reads that count their calls. With no
    /// <paramref name="readAutovacuumSettings"/>, the settings come from <see cref="DarlingStoreTableHealthReader.GetAutovacuumSettingsAsync"/>
    /// as of <paramref name="clock"/>.</summary>
    public DarlingStoreTableHealthCache(
        Func<DateTime> clock,
        Func<NpgsqlDataSource, CancellationToken, Task<List<StoreTableHealthRow>>> readTables,
        Func<NpgsqlDataSource, CancellationToken, Task<List<StoreIndexHealthRow>>> readIndexes,
        Func<NpgsqlDataSource, CancellationToken, Task<List<StoreIndexCoverageRow>>> readCoverage,
        Func<NpgsqlDataSource, CancellationToken, Task<StoreAutovacuumSettings>>? readAutovacuumSettings = null)
    {
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(readTables);
        ArgumentNullException.ThrowIfNull(readIndexes);
        ArgumentNullException.ThrowIfNull(readCoverage);
        _clock = clock;
        _readTables = readTables;
        _readIndexes = readIndexes;
        _readCoverage = readCoverage;
        _readAutovacuumSettings = readAutovacuumSettings
            ?? ((store, ct) => DarlingStoreTableHealthReader.GetAutovacuumSettingsAsync(store, clock(), ct));
        _tables = new();
        _indexes = new();
        _coverage = new();
        _autovacuumSettings = new();
    }

    /// <summary>The process's cache for <paramref name="postgres"/>. It lives as long as the data source does.</summary>
    public static DarlingStoreTableHealthCache For(NpgsqlDataSource postgres)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        return Stores.GetValue(postgres, static _ => new DarlingStoreTableHealthCache());
    }

    /// <summary>The cache's clock, so a caller works out an age against the clock the read was stamped on.</summary>
    public DateTime UtcNow() => _clock();

    /// <summary>Every store table's health in the reader's order (<see cref="DarlingStoreTableHealthReader.GetAsync"/>), from the held read when one is
    /// inside <see cref="Lifetime"/>. <paramref name="fresh"/> drops the held read first, for a caller that asked for a new one.</summary>
    public Task<StoreHealthRead<IReadOnlyList<StoreTableHealthRow>>> GetTablesAsync(
        NpgsqlDataSource postgres, bool fresh = false, bool waitWhenOverCap = false, StaleWaitWindow? staleWait = null, CancellationToken cancellationToken = default) =>
        ReadAsync(ref _tables, "tables", NoticingSizes(_readTables), postgres, fresh, waitWhenOverCap, staleWait, false, cancellationToken);

    /// <summary>Every store index (<see cref="DarlingStoreTableHealthReader.GetIndexesAsync"/>), held the same way.</summary>
    public Task<StoreHealthRead<IReadOnlyList<StoreIndexHealthRow>>> GetIndexesAsync(
        NpgsqlDataSource postgres, bool fresh = false, bool waitWhenOverCap = false, StaleWaitWindow? staleWait = null, CancellationToken cancellationToken = default) =>
        ReadAsync(ref _indexes, "indexes", NoticingSizes(_readIndexes), postgres, fresh, waitWhenOverCap, staleWait, false, cancellationToken);

    /// <summary>The leaf index coverage of every partitioned parent (<see cref="DarlingStoreTableHealthReader.GetIndexCoverageAsync"/>), held the same way.</summary>
    public Task<StoreHealthRead<IReadOnlyList<StoreIndexCoverageRow>>> GetIndexCoverageAsync(
        NpgsqlDataSource postgres, bool fresh = false, bool waitWhenOverCap = false, StaleWaitWindow? staleWait = null, CancellationToken cancellationToken = default) =>
        ReadAsync(ref _coverage, "partition index coverage", _readCoverage, postgres, fresh, waitWhenOverCap, staleWait, false, cancellationToken);

    /// <summary>The store's autovacuum settings, workers running and cancels in the window
    /// (<see cref="DarlingStoreTableHealthReader.GetAutovacuumSettingsAsync"/>), held the same way.</summary>
    public Task<StoreHealthRead<StoreAutovacuumSettings>> GetAutovacuumSettingsAsync(
        NpgsqlDataSource postgres, bool fresh = false, bool waitWhenOverCap = false, StaleWaitWindow? staleWait = null, CancellationToken cancellationToken = default) =>
        ReadOneAsync(ref _autovacuumSettings, "autovacuum settings", _readAutovacuumSettings, postgres, fresh, waitWhenOverCap, staleWait, false, cancellationToken);

    /// <summary>The first pass of every part, one after another (the tables read's size pass is held for the indexes read), for a service
    /// that has just started: a call after it finds every part held. A part a caller is already reading is joined, never read twice. A part
    /// that fails is reported to <see cref="OnReadFailed"/> and does not stop the others. It never throws.</summary>
    public async Task WarmAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await WarmPartAsync("tables", () => GetTablesAsync(postgres, cancellationToken: cancellationToken), cancellationToken).ConfigureAwait(false);
        await WarmPartAsync("indexes", () => GetIndexesAsync(postgres, cancellationToken: cancellationToken), cancellationToken).ConfigureAwait(false);
        await WarmPartAsync("partition index coverage", () => GetIndexCoverageAsync(postgres, cancellationToken: cancellationToken), cancellationToken).ConfigureAwait(false);
        await WarmPartAsync("autovacuum settings", () => GetAutovacuumSettingsAsync(postgres, cancellationToken: cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// #9374: takes one pass through this cache when it holds no tables read newer than <paramref name="cadence"/>, so the pass stays in the one
    /// place a pass happens and <see cref="OnSizesMeasured"/> writes it. A held read inside the cadence is reused and no pass runs. Returns whether it
    /// ran a pass. The pass is the tables read, dropped first (<c>fresh</c>) so it is new whatever <see cref="Lifetime"/> says.
    /// </summary>
    public async Task<bool> RunDueSizePassAsync(NpgsqlDataSource postgres, TimeSpan cadence, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        if (!IsSizePassDue(cadence))
        {
            return false;
        }

        await GetTablesAsync(postgres, fresh: true, cancellationToken: cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>#10112: whether <see cref="RunDueSizePassAsync"/> would take a pass now, that is whether this cache holds no tables read newer than
    /// <paramref name="cadence"/>. Read only and in memory, so the size loop asks it every check before it spends a store round-trip on a busy check.</summary>
    public bool IsSizePassDue(TimeSpan cadence)
    {
        var held = _tables.HeldRead;
        return held is null || _clock() - held.ReadAtUtc >= cadence;
    }

    /// <summary>#9374: whether this cache holds a tables read now (old or not), so a caller that would show the store's last measured sizes
    /// first knows the tab has a read to show already. Read only: it starts nothing.</summary>
    public bool HoldsTables => _tables.HeldRead is not null;

    private Func<NpgsqlDataSource, CancellationToken, Task<List<TRow>>> NoticingSizes<TRow>(
        Func<NpgsqlDataSource, CancellationToken, Task<List<TRow>>> read) =>
        async (store, ct) =>
        {
            var rows = await read(store, ct).ConfigureAwait(false);
            NoteSizePass(store);
            return rows;
        };

    private void NoteSizePass(NpgsqlDataSource store)
    {
        var write = OnSizesMeasured;
        var last = write is null ? null : DarlingStoreTableHealthReader.LastSizePassOn(store);
        if (write is null || last is null)
        {
            return;
        }

        lock (_gate)
        {
            if (ReferenceEquals(last, _lastNoted))
            {
                return;
            }

            _lastNoted = last;
            var before = _writeTail;
            _writeTail = Task.Run(async () =>
            {
                await before.ConfigureAwait(false);
                try
                {
                    await write(store, last, CancellationToken.None).ConfigureAwait(false);
                }
#pragma warning disable CA1031 // A failed write is reported and the next pass writes again; it never fails the read that took the pass.
                catch (Exception ex)
#pragma warning restore CA1031
                {
                    Report("relation sizes write", ex);
                }
            });
        }
    }

    private async Task WarmPartAsync(string name, Func<Task> read, CancellationToken cancellationToken)
    {
        try
        {
            await read().ConfigureAwait(false);
        }
#pragma warning disable CA1031 // The start pass is best effort: a failed part is reported and the first caller reads it.
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
#pragma warning restore CA1031
        {
            Report(name, ex);
        }
    }

    private void Report(string name, Exception ex)
    {
        try
        {
            OnReadFailed?.Invoke(name, ex);
        }
#pragma warning disable CA1031 // A broken log sink must not fail the read behind it.
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    /// <summary>Completes when no read is running on <paramref name="part"/>: a test waits on one part's refresh while another is held open.</summary>
    internal Task WhenPartIdleAsync(StoreHealthPart part)
    {
        lock (_gate)
        {
            return part switch
            {
                StoreHealthPart.Tables => _tables.Running,
                StoreHealthPart.Indexes => _indexes.Running,
                StoreHealthPart.IndexCoverage => _coverage.Running,
                _ => _autovacuumSettings.Running,
            };
        }
    }

    /// <summary>Completes when no read is running on any part: a test waits on it after releasing a refresh, instead of a delay.</summary>
    internal Task WhenIdleAsync()
    {
        Task[] running;
        lock (_gate)
        {
            running = [_tables.Running, _indexes.Running, _coverage.Running, _autovacuumSettings.Running, _writeTail];
        }

        return Task.WhenAll(running);
    }

    private Task<StoreHealthRead<IReadOnlyList<TRow>>> ReadAsync<TRow>(
        ref HeldPart<IReadOnlyList<TRow>> slot,
        string name,
        Func<NpgsqlDataSource, CancellationToken, Task<List<TRow>>> read,
        NpgsqlDataSource postgres,
        bool fresh,
        bool waitWhenOverCap,
        StaleWaitWindow? staleWait,
        bool startOnly,
        CancellationToken cancellationToken) =>
        ReadOneAsync(
            ref slot,
            name,
            async (store, ct) => (IReadOnlyList<TRow>)await read(store, ct).ConfigureAwait(false),
            postgres,
            fresh,
            waitWhenOverCap,
            staleWait,
            startOnly,
            cancellationToken);

    private Task<StoreHealthRead<T>> ReadOneAsync<T>(
        ref HeldPart<T> slot,
        string name,
        Func<NpgsqlDataSource, CancellationToken, Task<T>> read,
        NpgsqlDataSource postgres,
        bool fresh,
        bool waitWhenOverCap,
        StaleWaitWindow? staleWait,
        bool startOnly,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        /* A caller that has already left starts no read: the read runs under no caller's token, so it would run to its end for nobody.
           The caller gets the OperationCanceledException a connection open under its token gives. */
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromException<StoreHealthRead<T>>(new OperationCanceledException(cancellationToken));
        }

        HeldPart<T> part;
        lock (_gate)
        {
            if (fresh)
            {
                /* A new part holds nothing, so the next read goes to the store. A read still running on the part it replaces
                   ends there and is not held. */
                slot = new();
            }

            part = slot;
        }

        return part.GetAsync(
            () => read(postgres, CancellationToken.None),
            _clock,
            ex => Report(name, ex),
            cancellationToken,
            staleWait ?? (waitWhenOverCap || startOnly ? NewStaleWaitWindow() : null),
            startOnly);
    }

    /// <summary>One part: the read held, the read running (at most one), and when a refresh behind the held read last started.</summary>
    private sealed class HeldPart<T>
    {
        private readonly object _partGate = new();
        private StoreHealthRead<T>? _held;
        private Task<StoreHealthRead<T>>? _inFlight;
        private DateTime _lastRefreshStartUtc = DateTime.MinValue;

        /// <summary>The read held now, or null when the part holds none.</summary>
        public StoreHealthRead<T>? HeldRead
        {
            get
            {
                lock (_partGate)
                {
                    return _held;
                }
            }
        }

        /// <summary>The read running now, or a completed task when none is.</summary>
        public Task Running
        {
            get
            {
                lock (_partGate)
                {
                    return (Task?)_inFlight ?? Task.CompletedTask;
                }
            }
        }

        public Task<StoreHealthRead<T>> GetAsync(
            Func<Task<T>> read, Func<DateTime> clock, Action<Exception> reportRefreshFailure, CancellationToken cancellationToken,
            StaleWaitWindow? overCapWait = null, bool startOnly = false)
        {
            Task<StoreHealthRead<T>> shared;
            lock (_partGate)
            {
                var now = clock();
                if (_held is { } held)
                {
                    if (overCapWait is { } window && now - held.ReadAtUtc >= StaleCap)
                    {
                        /* #11714: past the cap the call waits for the one refresh, started here or already running. A start follows the
                           same once-per-lifetime rule as a refresh behind a held part, so a refresh that just failed is not started
                           again by each call: that call answers with the held part at once. */
                        var running = _inFlight;
                        if (running is null && now - _lastRefreshStartUtc >= Lifetime)
                        {
                            _lastRefreshStartUtc = now;
                            running = Start(read, clock, held, reportRefreshFailure);
                        }

                        /* The window's deadline starts with the first part found past the cap, which the call arms before it waits on any. */
                        _ = window.Expired;
                        if (startOnly)
                        {
                            return Task.FromResult(held);
                        }

                        return running is null
                            ? Task.FromResult(held with { StaleWait = StaleWaitOutcome.NotStarted })
                            : WaitForRefreshAsync(running, held, window, cancellationToken);
                    }

                    if (startOnly)
                    {
                        return Task.FromResult(held);
                    }

                    /* A held part is returned at once, old or not. Past the lifetime, one refresh starts behind it, and not
                       another until a lifetime after that one started (a failed refresh included). */
                    if (now - held.ReadAtUtc >= Lifetime
                        && _inFlight is null
                        && now - _lastRefreshStartUtc >= Lifetime)
                    {
                        _lastRefreshStartUtc = now;
                        Start(read, clock, held, reportRefreshFailure);
                    }

                    return Task.FromResult(held);
                }

                if (startOnly)
                {
                    /* Nothing is held, so there is no part past the cap: a part that is not held is read by the call that asks for it. */
                    return Task.FromResult<StoreHealthRead<T>>(null!);
                }

                shared = _inFlight ?? Start(read, clock, keep: null, reportRefreshFailure);
            }

            /* One caller's own token only ends its wait, never the shared read the others wait on. */
            return shared.WaitAsync(cancellationToken);
        }

        /* #11714: the refresh answers when it finishes inside the call's shared window (a failed refresh answers with the held part it kept).
           Past the window the call answers with the held part and the refresh runs on. A refresh that finished by the time this part is
           looked at answers even when the window is over, so a part whose read beat the deadline is never held back by the order the call
           waits in. A caller's own token ends its wait with the usual cancellation, and the refresh runs on for the next call. */
        private static async Task<StoreHealthRead<T>> WaitForRefreshAsync(
            Task<StoreHealthRead<T>> refresh, StoreHealthRead<T> held, StaleWaitWindow window, CancellationToken cancellationToken)
        {
            await Task.WhenAny(refresh, window.Expired).WaitAsync(cancellationToken).ConfigureAwait(false);
            if (!refresh.IsCompleted)
            {
                return held with { StaleWait = StaleWaitOutcome.WaitedOut };
            }

            var answer = await refresh.ConfigureAwait(false);
            return ReferenceEquals(answer, held) ? held with { StaleWait = StaleWaitOutcome.RefreshFailed } : answer;
        }

        /* Called under _partGate. Task.Run, not an inline call: the read cannot finish (or throw before its first await) before the
           assignment below, and its finally takes the same lock, so it can only run after it. */
        private Task<StoreHealthRead<T>> Start(
            Func<Task<T>> read, Func<DateTime> clock, StoreHealthRead<T>? keep, Action<Exception> reportRefreshFailure)
        {
            Task<StoreHealthRead<T>>? started = null;
            started = Task.Run(async () =>
            {
                StoreHealthRead<T>? result = null;
                try
                {
                    result = new StoreHealthRead<T>(await read().ConfigureAwait(false), clock());
                    return result;
                }
#pragma warning disable CA1031 // A refresh behind a held part ends here: the held part is kept and the failure is reported once.
                catch (Exception ex) when (keep is not null)
#pragma warning restore CA1031
                {
                    reportRefreshFailure(ex);
                    return keep;
                }
                finally
                {
                    lock (_partGate)
                    {
                        if (ReferenceEquals(_inFlight, started))
                        {
                            _inFlight = null;
                        }

                        if (result is not null)
                        {
                            _held = result;
                        }
                    }
                }
            });
            _inFlight = started;
            return started;
        }
    }
}
