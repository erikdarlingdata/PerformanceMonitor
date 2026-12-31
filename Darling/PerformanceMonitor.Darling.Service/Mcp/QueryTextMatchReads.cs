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
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #14120: the text match of <c>find_queries_by_text</c>'s all-servers search, on a connection of its own and detached from the
/// call. The first match of a pattern on a large store reads the trigram index from disk, which takes longer than one call has.
/// <para>A call that answers without the match keeps it (<see cref="KeepForNextCall"/>): it runs on to <see cref="CapSeconds"/>
/// and its digests serve the same pattern for <see cref="KeepMinutes"/>. One match per store runs on at a time. A match no call
/// kept is cancelled or dropped when its last call leaves. Nothing is written to the store.</para>
/// </summary>
internal static class QueryTextMatchReads
{
    /// <summary>The longest one match runs, in seconds.</summary>
    internal const int CapSeconds = McpCommandDeadlines.TextMatchSeconds;

    /// <summary>How long a kept match serves its pattern, in minutes. The texts stored since are tested one by one, and on a busy
    /// store an hour of them takes longer than a call has (#14120).</summary>
    internal const int KeepMinutes = 10;

    /// <summary>The most kept matches a store holds. The oldest goes first.</summary>
    internal const int KeepPatterns = 20;

    /// <summary>The longest a stop waits for the cancelled matches, in seconds.</summary>
    private const int StopSeconds = 2;

    /// <summary>The route a match is recorded under in the slow-read record.</summary>
    internal const string Route = "find_queries_by_text.text_match";

    /// <summary>One match. <see cref="Task"/> ends with the digests, or null when it reached the cap, failed or was cancelled.</summary>
    internal sealed class Match(DateTime startedUtc)
    {
        public DateTime StartedUtc { get; } = startedUtc;
        public Task<List<byte[]>?> Task { get; set; } = null!;
        public CancellationTokenSource Cancel { get; } = new();

        /* Guarded by the store's lock. */
        public int Calls { get; set; }
        public bool Kept { get; set; }
        public DateTime? EndedUtc { get; set; }
    }

    /* Keyed by the data source object, so each store has its own matches and a disposed data source takes its entries with it. */
    private static readonly ConditionalWeakTable<NpgsqlDataSource, Dictionary<string, Match>> s_stores = new();

    /// <summary>The match of <paramref name="pattern"/> that is kept or running, or a new one that runs <paramref name="read"/>. The
    /// caller hands it back with <see cref="Leave"/>.</summary>
    internal static Match Join(NpgsqlDataSource postgres, string pattern, Func<CancellationToken, Task<List<byte[]>>> read)
    {
        var matches = s_stores.GetValue(postgres, static _ => new Dictionary<string, Match>(StringComparer.Ordinal));
        var starter = ReadScope.Current;
        var now = DateTime.UtcNow;
        lock (matches)
        {
            foreach (var old in matches.Where(m => m.Value.EndedUtc < now.AddMinutes(-KeepMinutes)).Select(m => m.Key).ToList())
            {
                matches.Remove(old);
            }

            if (!matches.TryGetValue(pattern, out var match))
            {
                var mine = match = new Match(now);
                matches[pattern] = mine;
                mine.Task = Task.Run(() =>
                {
                    ReadScope.Detach();
                    return RunAsync(matches, pattern, mine, read, starter);
                });
            }

            match.Calls++;
            return match;
        }
    }

    /// <summary>Called by a call that stops with its search unfinished: keeps <paramref name="match"/> for the next call, unless
    /// another pattern's match is running on already. True when it is still running and will run on.</summary>
    internal static bool KeepForNextCall(NpgsqlDataSource postgres, Match match)
    {
        if (!s_stores.TryGetValue(postgres, out var matches)) return false;
        lock (matches)
        {
            if (match.EndedUtc is not null)
            {
                match.Kept = true;
                return false;
            }

            match.Kept = match.Kept || !matches.Values.Any(m => m.Kept && m.EndedUtc is null);
            return match.Kept;
        }
    }

    /// <summary>Hands <paramref name="match"/> back. With no call left and none that kept it, it is cancelled and dropped.</summary>
    internal static void Leave(NpgsqlDataSource postgres, string pattern, Match match)
    {
        if (!s_stores.TryGetValue(postgres, out var matches)) return;
        lock (matches)
        {
            match.Calls--;
            if (match.Calls > 0) return;
            if (match.Kept)
            {
                Trim(matches);
                return;
            }

            Remove(matches, pattern, match);
        }

        match.Cancel.Cancel();
    }

    /// <summary>Cancels every running match of this store and waits up to <see cref="StopSeconds"/> for them. The host calls it before it
    /// drops the data source: a statement whose client is gone runs on in PostgreSQL to its timeout.</summary>
    internal static async Task StopAsync(NpgsqlDataSource postgres)
    {
        if (!s_stores.TryGetValue(postgres, out var matches)) return;
        Match[] running;
        lock (matches)
        {
            running = matches.Values.Where(m => m.EndedUtc is null).ToArray();
            matches.Clear();
        }

        foreach (var match in running)
        {
            await match.Cancel.CancelAsync();
        }

        await Task.WhenAny(Task.WhenAll(running.Select(m => m.Task)), Task.Delay(TimeSpan.FromSeconds(StopSeconds)));
    }

    /// <summary>Completes when no match of this store is running. For tests, which drop their store afterwards.</summary>
    internal static async Task WhenIdleAsync(NpgsqlDataSource postgres)
    {
        if (!s_stores.TryGetValue(postgres, out var matches)) return;
        Task[] running;
        lock (matches)
        {
            running = matches.Values.Select(m => (Task)m.Task).ToArray();
        }

        await Task.WhenAll(running);
    }

    private static async Task<List<byte[]>?> RunAsync(
        Dictionary<string, Match> matches, string pattern, Match match, Func<CancellationToken, Task<List<byte[]>>> read, ReadScope? starter)
    {
        using var readScope = ReadScope.OpenStartedBy(starter, null);
        var clock = System.Diagnostics.Stopwatch.StartNew();
        List<byte[]>? digests = null;
        var outcome = ReadOutcome.Ok;
        string? errorClass = null;
        var failed = false;
        try
        {
            digests = await read(match.Cancel.Token);
        }
        catch (Exception) when (match.Cancel.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception ex)
        {
            /* A match that reached the cap is kept with no digests, so a repeated search does not run it again at once. */
            var capped = ex is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled };
            failed = !capped;
            outcome = capped ? ReadOutcome.Timeout : ReadOutcomeClassifier.Classify(ex, CancellationToken.None);
            errorClass = SlowReadLog.ErrorClassOf(ex);
        }

        readScope.Scope.OfferSlow(Route, outcome, clock.ElapsedMilliseconds, null, errorClass);
        lock (matches)
        {
            match.EndedUtc = DateTime.UtcNow;
            if (failed) Remove(matches, pattern, match);
            Trim(matches);
        }

        return digests;
    }

    /// <summary>Drops the oldest matches over <see cref="KeepPatterns"/>. One a call still reads by stays.</summary>
    private static void Trim(Dictionary<string, Match> matches)
    {
        foreach (var old in matches.Where(m => m.Value is { EndedUtc: not null, Calls: 0 }).OrderByDescending(m => m.Value.EndedUtc).Skip(KeepPatterns).Select(m => m.Key).ToList())
        {
            matches.Remove(old);
        }
    }

    private static void Remove(Dictionary<string, Match> matches, string pattern, Match match)
    {
        if (matches.TryGetValue(pattern, out var held) && ReferenceEquals(held, match)) matches.Remove(pattern);
    }
}
