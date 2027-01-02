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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Notifications;

/// <summary>What <see cref="MuteRuleService.UpdateRuleAsync"/> did with an edit.</summary>
public enum MuteRuleEditResult
{
    Saved,
    /// <summary>The store refused the write. The cache is unchanged.</summary>
    NotSaved,
    /// <summary>The rule changed or was removed after the edit was opened, so nothing was written.</summary>
    Changed
}

/// <summary>
/// Manages alert mute rules, persisting through <see cref="IMuteRuleStore"/>.
/// Rules are cached in memory for fast matching. Thread-safe: in-memory operations take _lock.
/// Persist-then-cache: the store is written first, and a persist failure skips the cache mutation.
/// </summary>
public class MuteRuleService
{
    private readonly IMuteRuleStore _store;
    private readonly ILogger<MuteRuleService> _logger;
    private readonly object _lock = new object();
    /* The rules an edit or a purge is writing now: the cache shows that only after the store write, so another edit is refused
       and a purge leaves the rule alone. */
    private readonly HashSet<string> _editsInProgress = new();
    private Task _lastServerMove = Task.CompletedTask;
    private List<MuteRule> _rules = new();
    private bool _hasLoaded;
    private readonly Func<DateTime> _utcNow;

    /// <param name="utcNow">The clock the match, schedule and in-effect checks read; the system clock when null.</param>
    public MuteRuleService(IMuteRuleStore store, ILogger<MuteRuleService> logger, Func<DateTime>? utcNow = null)
    {
        _store = store;
        _logger = logger;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
    }

    public bool IsAlertMuted(AlertMuteContext context)
    {
        var now = _utcNow();
        lock (_lock)
        {
            return _rules.Any(r => r.MatchesAt(context, now));
        }
    }

    /// <summary>Whether a digest rule (#7083) is in force for <paramref name="context"/> now. Digest rules never mute:
    /// <see cref="IsAlertMuted"/> ignores them, so a caller asks this second and only when the alert is not muted.</summary>
    public bool IsInDigestWindow(AlertMuteContext context) => DigestWindowReason(context) is not null;

    /// <summary>The reason line of the first digest rule in force for <paramref name="context"/> now (see <see cref="MuteRule.DigestHoldReason"/>),
    /// or null when none is. The engines pass this as their digest-window delegate.</summary>
    public string? DigestWindowReason(AlertMuteContext context)
    {
        var now = _utcNow();
        lock (_lock)
        {
            return _rules.FirstOrDefault(r => r.MatchesDigestAt(context, now))?.DigestHoldReason();
        }
    }

    /// <summary>True once a store read has succeeded. Until then an empty list means "not read", not "no rules".</summary>
    public bool HasLoaded
    {
        get
        {
            lock (_lock)
            {
                return _hasLoaded;
            }
        }
    }

    public List<MuteRule> GetRules()
    {
        lock (_lock)
        {
            return _rules.ToList();
        }
    }

    public List<MuteRule> GetActiveRules()
    {
        var now = _utcNow();
        lock (_lock)
        {
            return _rules.Where(r => r.IsInEffectAt(now)).ToList();
        }
    }

    /// <summary>
    /// Replaces the cache with the store's rules and purges expired ones, at start and on every control-plane reload.
    /// <para>A failed load must not reduce the rules in force: the read is awaited before the cache assignment and nothing is
    /// caught here. A catch here, or a cache write above the await, would un-mute every rule on a store blip. An empty list from
    /// a successful read still empties the cache, so <see cref="IMuteRuleStore"/> must tell the two apart.</para>
    /// <para>Callers handle the throw, since an unhandled one takes down a host whose collection is healthy.</para>
    /// </summary>
    public async Task LoadAsync()
    {
        var rules = await _store.LoadAllAsync();

        lock (_lock)
        {
            _rules = rules.ToList();
            _hasLoaded = true;
        }

        /* Purge expired rules on startup */
        await PurgeExpiredRulesAsync();
    }

    /// <returns>True once the store saved the write and the cache followed; false when the store refused it (cache unchanged).</returns>
    public async Task<bool> AddRuleAsync(MuteRule rule)
    {
        try
        {
            await _store.InsertAsync(rule);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to persist new mute rule — rule will not be saved");
            return false;
        }

        lock (_lock)
        {
            _rules.Add(rule);
        }

        return true;
    }

    /// <returns>True once the store saved the delete; false when it was refused (cache unchanged).</returns>
    public async Task<bool> RemoveRuleAsync(string ruleId)
    {
        try
        {
            await _store.DeleteAsync(ruleId);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to delete mute rule");
            return false;
        }

        lock (_lock)
        {
            _rules.RemoveAll(r => r.Id == ruleId);
        }

        return true;
    }

    /// <summary>Saves an edit, unless the rule no longer has the settings of <paramref name="opened"/>, the rule the edit was made on.</summary>
    public async Task<MuteRuleEditResult> UpdateRuleAsync(MuteRule updated, MuteRule opened)
    {
        lock (_lock)
        {
            var cached = _rules.Find(r => r.Id == updated.Id);
            if (cached == null || !SameSettings(cached, opened) || !_editsInProgress.Add(updated.Id))
            {
                return MuteRuleEditResult.Changed;
            }
        }

        try
        {
            try
            {
                await _store.UpdateAsync(updated);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to update mute rule");
                return MuteRuleEditResult.NotSaved;
            }

            lock (_lock)
            {
                var index = _rules.FindIndex(r => r.Id == updated.Id);
                if (index >= 0)
                {
                    /* The store's update leaves enabled alone, so the cache does too (#13493). */
                    updated.Enabled = _rules[index].Enabled;
                    _rules[index] = updated;
                }
            }

            return MuteRuleEditResult.Saved;
        }
        finally
        {
            lock (_lock)
            {
                _editsInProgress.Remove(updated.Id);
            }
        }
    }

    /// <summary>Points the rules for one server id at another, when an edit gives the server a new id.</summary>
    /// <returns>True when no rule has the old id any more; false when a rule kept it because its write was refused.</returns>
    /// <remarks>Moves run off the caller's thread, one after another in the order of the calls, so a move finds the rules the one before
    /// it brought (#14276).</remarks>
    public Task<bool> MoveServerRulesAsync(int fromServerId, int toServerId)
    {
        lock (_lock)
        {
            /* A continuation also runs after a move that failed. */
            var move = _lastServerMove.ContinueWith(_ => MoveServerRulesNowAsync(fromServerId, toServerId),
                CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default).Unwrap();
            _lastServerMove = move;
            return move;
        }
    }

    private async Task<bool> MoveServerRulesNowAsync(int fromServerId, int toServerId)
    {
        List<MuteRule> opened;
        lock (_lock)
        {
            opened = _rules.Where(r => r.ServerId == fromServerId).Select(r => r.Clone()).ToList();
        }

        foreach (var rule in opened)
        {
            var moved = rule.Clone();
            moved.ServerId = toServerId;
            await UpdateRuleAsync(moved, rule);
        }

        lock (_lock)
        {
            return !_rules.Any(r => r.ServerId == fromServerId);
        }
    }

    /// <summary>Whether two copies of a rule hold the same settings. Enabled is left out: an edit never writes it.</summary>
    public static bool SameSettings(MuteRule a, MuteRule b) =>
        string.Equals(a.Action, b.Action, StringComparison.Ordinal)
        && a.ExpiresAtUtc == b.ExpiresAtUtc
        && a.StartsAtUtc == b.StartsAtUtc
        && a.RecurDays == b.RecurDays
        && a.RecurStartTime == b.RecurStartTime
        && a.RecurEndTime == b.RecurEndTime
        && string.Equals(a.RecurTimeZone, b.RecurTimeZone, StringComparison.Ordinal)
        && string.Equals(a.Reason, b.Reason, StringComparison.Ordinal)
        && string.Equals(a.ServerName, b.ServerName, StringComparison.Ordinal)
        && a.ServerId == b.ServerId
        && string.Equals(a.ExternalSource, b.ExternalSource, StringComparison.Ordinal)
        && string.Equals(a.MetricName, b.MetricName, StringComparison.Ordinal)
        && string.Equals(a.DatabasePattern, b.DatabasePattern, StringComparison.Ordinal)
        && string.Equals(a.QueryTextPattern, b.QueryTextPattern, StringComparison.Ordinal)
        && string.Equals(a.WaitTypePattern, b.WaitTypePattern, StringComparison.Ordinal)
        && string.Equals(a.JobNamePattern, b.JobNamePattern, StringComparison.Ordinal)
        && string.Equals(a.ClientAppPattern, b.ClientAppPattern, StringComparison.Ordinal);

    /// <returns>True once the store saved the change; false when it was refused (cache unchanged).</returns>
    public async Task<bool> SetRuleEnabledAsync(string ruleId, bool enabled)
    {
        try
        {
            await _store.SetEnabledAsync(ruleId, enabled);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to update mute rule enabled state");
            return false;
        }

        lock (_lock)
        {
            var rule = _rules.FirstOrDefault(r => r.Id == ruleId);
            if (rule != null) rule.Enabled = enabled;
        }

        return true;
    }

    /// <summary>Deletes the expired rules and returns how many left the cache. A rule that an edit is writing now is left for
    /// the next purge, because its new end is not in the cache yet (#14649).</summary>
    public async Task<int> PurgeExpiredRulesAsync()
    {
        List<string> expiredIds;
        lock (_lock)
        {
            expiredIds = _rules.Where(r => r.IsExpired && _editsInProgress.Add(r.Id)).Select(r => r.Id).ToList();
            if (expiredIds.Count == 0) return 0;
        }

        try
        {
            await _store.DeleteExpiredAsync(expiredIds);

            lock (_lock)
            {
                /* A reload during the delete can have brought a rule back with a later end. */
                return _rules.RemoveAll(r => r.IsExpired && expiredIds.Contains(r.Id));
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to purge expired mute rules");
            return 0;
        }
        finally
        {
            lock (_lock)
            {
                _editsInProgress.ExceptWith(expiredIds);
            }
        }
    }
}
