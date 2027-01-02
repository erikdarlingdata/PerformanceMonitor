/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Persistence boundary for alert mute rules. The shared <c>MuteRuleService</c> keeps the cache and matching. Lite stores
/// DuckDB <c>config_mute_rules</c>, Dashboard <c>alert_mute_rules.json</c>. Insert and Update are separate to keep
/// Lite's SQL: INSERT throws on a duplicate id, UPDATE is narrow.
/// <para>Every member throws on a store failure, reads included. <see cref="MuteRuleService.LoadAsync"/> replaces its
/// cache with what it is handed, so a failed read returning empty would un-mute every rule. Throwing keeps the loaded
/// set in force.</para>
/// </summary>
public interface IMuteRuleStore
{
    /// <summary>Loads every persisted rule. Lite: SELECT … ORDER BY created_at_utc DESC. Dash: the already-loaded set.
    /// An empty list means the store holds no rules; a failed read throws rather than rendering as one.</summary>
    Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default);

    /// <summary>Persists a new rule. Lite: INSERT one row. Dash: add + rewrite file.</summary>
    Task InsertAsync(MuteRule rule);

    /// <summary>Updates an existing rule's fields. Lite: UPDATE row. Dash: replace + rewrite.</summary>
    Task UpdateAsync(MuteRule rule);

    /// <summary>Toggles a rule's enabled flag. Lite: narrow UPDATE enabled. Dash: mutate + rewrite.</summary>
    Task SetEnabledAsync(string ruleId, bool enabled);

    /// <summary>Deletes a rule by id. Lite: DELETE row. Dash: remove + rewrite.</summary>
    Task DeleteAsync(string ruleId);

    /// <summary>Deletes the given rules that are still expired in the store. Lite: DELETE per id. Dash: removeAll + single rewrite.</summary>
    Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds);

    /// <summary>The refusal text when this store cannot keep the rule's repeat schedule (#7040), or null when it can. The rule has already
    /// passed <see cref="MuteRule.TryNormalizeRecurrence"/>, which asks the service host; a store that resolves zone names itself
    /// (Darling's PostgreSQL) also asks them here, so a zone its tzdata lacks is refused on write instead of read as outside the window.
    /// Every write path calls it before <see cref="InsertAsync"/> or <see cref="UpdateAsync"/>. The default accepts every rule.</summary>
    Task<string?> RecurrenceRefusalAsync(MuteRule rule, CancellationToken cancellationToken = default) =>
        Task.FromResult<string?>(null);
}
