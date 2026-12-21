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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Notifications;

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
    private List<MuteRule> _rules = new();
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
    /// Replaces the cache with the store's rules and purges expired ones. Runs at start and on every
    /// control-plane reload.
    ///
    /// <para>A failed load must not reduce the rules in force: the store read is awaited before the cache
    /// assignment and nothing is caught here, so a throwing read leaves the loaded rules in place. A catch
    /// here, or a cache write above the await, would un-mute every rule on a store blip. A first load needs
    /// no special case, since the cache is already empty. An empty list from a successful read still empties
    /// the cache (the operator deleted the last rule), and <see cref="IMuteRuleStore"/> must tell the two apart.</para>
    ///
    /// <para>Callers handle the throw, since an unhandled one takes down a host whose collection is healthy.</para>
    /// </summary>
    public async Task LoadAsync()
    {
        var rules = await _store.LoadAllAsync();

        lock (_lock)
        {
            _rules = rules.ToList();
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

    /// <returns>True once the store saved the edit; false when it was refused (cache unchanged).</returns>
    public async Task<bool> UpdateRuleAsync(MuteRule updated)
    {
        try
        {
            await _store.UpdateAsync(updated);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to update mute rule");
            return false;
        }

        lock (_lock)
        {
            var index = _rules.FindIndex(r => r.Id == updated.Id);
            if (index >= 0)
                _rules[index] = updated;
        }

        return true;
    }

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

    public async Task<int> PurgeExpiredRulesAsync()
    {
        List<string> expiredIds;
        lock (_lock)
        {
            expiredIds = _rules.Where(r => r.IsExpired).Select(r => r.Id).ToList();
            if (expiredIds.Count == 0) return 0;
        }

        try
        {
            await _store.DeleteExpiredAsync(expiredIds);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to purge expired mute rules");
            return 0;
        }

        lock (_lock)
        {
            _rules.RemoveAll(r => expiredIds.Contains(r.Id));
        }

        return expiredIds.Count;
    }
}
