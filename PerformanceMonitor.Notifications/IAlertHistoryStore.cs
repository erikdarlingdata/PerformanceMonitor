/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Persistence boundary for the alert history that the alert services write and read their cooldown seeds from. Implemented
/// per-app: Lite on DuckDB <c>config_alert_log</c>, Dashboard on an in-memory list persisted to <c>alert_history.json</c>.
/// The Dashboard-only history-management surface (GetAlertHistory / Hide*) is not on this interface.
/// </summary>
public interface IAlertHistoryStore
{
    /// <summary>
    /// Persists one alert event. The record carries both display strings and optional numerics so each impl persists its native
    /// shape. The alert timestamp is stamped <see cref="DateTime.UtcNow"/> at record time.
    /// </summary>
    Task RecordAlertAsync(AlertHistoryRecord record);

    /// <summary>
    /// MAX(alert_time) filtered to a successful email send, seeding the email cooldown across restart (#981). Lite:
    /// notification_type IN ('email','email+webhook') AND send_error IS NULL. Dash: NotificationType == "email" AND SendError empty.
    /// <para>
    /// The send_error clause is why <see cref="AlertDelivery.FromFanout"/> keeps a failed webhook's error off a row that delivered:
    /// a borrowed error would take a successful email out of this seed and re-send it after a restart.
    /// </para>
    /// <para>
    /// A non-null <paramref name="dedupKey"/> (#1154) restricts the result to rows whose <c>ContextJson</c> carries that #1140
    /// dedup fingerprint. Null is the metric-level seed.
    /// </para>
    /// </summary>
    Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null);

    /// <summary>
    /// MAX(alert_time) filtered to a successful webhook send, seeding the webhook cooldown across restart (#1145, like #981).
    /// send_error is not filtered: the notification_type already implies delivery, and an error from a webhook channel
    /// (<see cref="AlertDelivery.ChannelFailed"/>) sits only on a row that delivered nothing, which carries neither type below.
    /// Lite: notification_type IN ('webhook','email+webhook'). Dash: NotificationType == "webhook".
    /// <para>
    /// A non-null <paramref name="dedupKey"/> (#1154) restricts the result to rows whose <c>ContextJson</c> carries that #1140
    /// dedup fingerprint. Null is the metric-level seed.
    /// </para>
    /// </summary>
    Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null);

    /// <summary>
    /// MAX(alert_time) over every row that was a paging candidate (any channel or result, muted or not), the #2716 seed of
    /// Darling's Postgres Tier-0-predictor cooldowns. Those cooldowns are stamped unconditionally, even when muted or undelivered,
    /// so "any result" is the persisted equivalent there.
    /// <para>#3916: not the analysis seed, which must be earned by a delivery (<see cref="GetLastDeliveredPageUtcAsync"/>).
    /// Do not add <c>alert_sent</c> here: it would break the Tier-0 family's seed/stamp agreement.</para>
    /// <para>#3712: rows the corroboration gate routed to the digest (<c>notification_type =
    /// <see cref="AlertDelivery.ChannelDigest"/></c>) are excluded. A digest entry is not a page, and reading one would hold the
    /// page a story earns when it later gains corroboration (a new firing by design).</para>
    /// <para>
    /// A non-null <paramref name="dedupKey"/> (#1154, reused by #2716) restricts the result to rows whose <c>ContextJson</c>
    /// carries that #1140 dedup fingerprint. Null is the metric-level seed.
    /// </para>
    /// </summary>
    Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null);

    /// <summary>
    /// MAX(alert_time) over the rows that were a delivered page (<c>alert_sent</c> true, minus the #3712 digest exclusion) for
    /// (serverId, metricName). Seeds the analysis per-finding #2054 hold across a restart (#3916): a row that reached no one
    /// seeds nothing, so the story is heard on its next firing.
    /// <para>The digest exclusion is redundant (a digest row is never Sent) and kept so the exclusion stays one pinned symbol.</para>
    /// <para>Dashboard's JSON store answers with any row: every Dashboard analysis page raises the tray balloon, so every page row
    /// there is a delivered page.</para>
    /// </summary>
    Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName);

    /// <summary>
    /// #5715 part B: the tier of the newest FIRE row for (<paramref name="serverId"/>, <paramref name="metricName"/>)
    /// at or after <paramref name="sinceUtc"/>, or null. Seeds <c>TierEscalation</c> across a restart, so a Warning
    /// delivered just before the restart still lets the Critical that follows inside the cooldown through at once.
    /// <para>The tier is read from the row's context JSON as <c>AlertHistoryRowSeverity.FiredAt</c> reads it. A row with none
    /// (Volume Free Space persists a tier only for a Critical fire) is <paramref name="tierWhenRowCarriesNone"/>, which the engine
    /// sets to Warning for that family and leaves null for every other.</para>
    /// <para>Null when no such row exists, when the newest carries no tier and no fallback is given, or when a resolution row
    /// (<paramref name="resolutionMetricName"/>, the resolution's title) is as new as the fire or newer. A tie goes to the
    /// resolution (<see cref="AlertHistoryEscalationSeed.Resolve"/>).</para>
    /// <para>Counted: a muted fire (pass <paramref name="countMuted"/> false for the one family whose fire site does not record
    /// it), and a fire that was throttled, unconfigured or folded. Not counted: a fire whose every attempted channel failed
    /// (<see cref="AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter"/>), because in process that tier is put back.</para>
    /// <para><paramref name="untilUtc"/> (#5715) is an exclusive upper bound on the fire row's time, null for none: the engine
    /// passes its start instant, because a later row was written by this process, whose in-memory tier already covers it. Both
    /// stores bound at microsecond precision (<see cref="AlertHistoryEscalationSeed.TruncateToMicroseconds"/>), so a row written in
    /// the tick the engine started is not read back as history.</para>
    /// <para>Server identity is scoped as <see cref="GetLastEmailSentUtcAsync"/> scopes it
    /// (<see cref="AlertHistoryServerIdentity.SeedScope"/>): a key with no per-key rows answers null.</para>
    /// <para>Unlike the cooldown seeds, a failed read throws, so the engine can tell "no history" from "could not read" and retry on
    /// the next sweep. The default body answers null for a store with no tier history. Both real stores override it, and a test
    /// pins that.</para>
    /// </summary>
    Task<AlertSeverityLevel?> GetLastFiredTierAsync(
        string serverId, string metricName, string resolutionMetricName, DateTime sinceUtc, bool countMuted = true,
        AlertSeverityLevel? tierWhenRowCarriesNone = null, DateTime? untilUtc = null) =>
        Task.FromResult<AlertSeverityLevel?>(null);

    /// <summary>
    /// #7068: the newest FIRE row for (<paramref name="serverId"/>, <paramref name="metricName"/>) that no resolution row closed,
    /// with its value and context JSON, or null. Seeds a standing alert's "already told" state across a restart, so a Volume Free
    /// Space or Version Store (PVS) condition that has stood for days does not read as a new incident. The row is the newest one
    /// before <paramref name="untilUtc"/> (exclusive, the engine's start) and, when <paramref name="sinceUtc"/> is given, at or after it.
    /// <para>Open means no row under any of <paramref name="resolutionMetricNames"/> is as new as the fire (a tie closes it,
    /// <see cref="AlertHistoryEscalationSeed.Resolve"/>). A fire whose every attempted channel failed is skipped
    /// (<see cref="AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter"/>) so the retry still fires. A muted fire counts
    /// unless <paramref name="countMuted"/> is false. Server identity is scoped as <see cref="GetLastEmailSentUtcAsync"/> scopes
    /// it. A failed read throws, like <see cref="GetLastFiredTierAsync"/>.</para>
    /// </summary>
    Task<AlertHistoryFire?> GetOpenFireAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        Task.FromResult<AlertHistoryFire?>(null);

    /// <summary>
    /// #7068: every fire row and every resolution row for (<paramref name="serverId"/>, <paramref name="metricName"/>), under the
    /// same window, mute and failed-send rules as <see cref="GetOpenFireAsync"/>, so a caller can ask which fires are still open
    /// for one grain (a file, a plan, an availability group database) with <see cref="AlertHistoryStanding.OpenFor"/>. The newest
    /// open row alone is not enough when several things stand at once: only the one it names would stay quiet after a restart.
    /// The default body wraps <see cref="GetOpenFireAsync"/> and yields at most the one row. A failed read throws.
    /// </summary>
    async Task<AlertHistoryStanding> GetStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        AlertHistoryStanding.Of(await GetOpenFireAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted));

    /// <summary>
    /// #7076: <see cref="GetStandingAsync"/> for a store-wide alert keyed by job or policy: the fire and resolution rows written under
    /// <c>server_id</c> 0 whose <c>alert_key</c> is <paramref name="alertKey"/>. Rows written before the column carry no key and are
    /// not matched. The default body wraps <see cref="GetOpenFireAsync"/> with the key as the server key: a store that does not
    /// persist the key (Lite never writes these alerts) finds no row for a non-numeric key. A failed read throws.
    /// </summary>
    async Task<AlertHistoryStanding> GetKeyedStandingAsync(
        string alertKey, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        AlertHistoryStanding.Of(await GetOpenFireAsync(alertKey, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted));

    /// <summary>
    /// #12592: <see cref="GetStandingAsync"/> with no server filter, for state kept per grain and not per server: any server of an
    /// availability group can write a replica's disconnect alert, and any other can be the one that sees it back. The window, mute,
    /// failed-send and row cap rules are the same, over all servers together. Lite has no caller, because its replica state and its
    /// history are both per server. The default body throws, so a store that cannot read across servers never answers "no history".
    /// A failed read throws.
    /// </summary>
    Task<AlertHistoryStanding> GetStandingAcrossServersAsync(
        string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        throw new NotSupportedException("This alert history store cannot read across servers.");
}

/// <summary>#7068: one fire row read back by <see cref="IAlertHistoryStore.GetOpenFireAsync"/>: when it was written, the
/// numeric value it carried (the worst volume's free percent, the worst database's PVS percent), its context JSON and its message.</summary>
public sealed record AlertHistoryFire(DateTime FireAtUtc, double CurrentValue, string? ContextJson, string? DetailText = null);

/// <summary>#7068: one resolution row (a clear) read back with the fire rows: when it was written, its context and its message.
/// A clear that names its grain in either lets <see cref="AlertHistoryStanding.OpenFor"/> close only that grain's fires.</summary>
public sealed record AlertHistoryClear(DateTime AtUtc, string? ContextJson, string? DetailText);

/// <summary>
/// #7068: what <see cref="IAlertHistoryStore.GetStandingAsync"/> read: the fire rows (newest first) and the resolution rows of one
/// server and metric. <see cref="OpenFor"/> answers, for one grain, the newest fire row that none of its clears closed. The tie
/// rule is <see cref="AlertHistoryEscalationSeed.IsOpen"/>, shared with both stores.
/// </summary>
public sealed class AlertHistoryStanding
{
    public static readonly AlertHistoryStanding Empty = new(
        System.Array.Empty<AlertHistoryFire>(), System.Array.Empty<AlertHistoryClear>());

    public AlertHistoryStanding(
        System.Collections.Generic.IReadOnlyList<AlertHistoryFire> fires, System.Collections.Generic.IReadOnlyList<AlertHistoryClear> clears)
    {
        Fires = fires;
        Clears = clears;
    }

    /// <summary>Fire rows, newest first.</summary>
    public System.Collections.Generic.IReadOnlyList<AlertHistoryFire> Fires { get; }

    public System.Collections.Generic.IReadOnlyList<AlertHistoryClear> Clears { get; }

    /// <summary>A standing read that holds at most one fire and no clears (a store that answers only the newest open row).</summary>
    public static AlertHistoryStanding Of(AlertHistoryFire? fire) =>
        fire is null ? Empty : new(new[] { fire }, System.Array.Empty<AlertHistoryClear>());

    /// <summary>
    /// The standing a store read when its resolution read may have stopped at its row cap. The clears are the newest ones the cap
    /// allowed, so a clear older than the oldest one read may exist, and a fire at or before that instant could read as open only
    /// because its closing row fell outside the window. Those fires are dropped (the alert fires: the safe direction). When the read
    /// did not reach the cap (<paramref name="oldestClearReadUtc"/> null) nothing is dropped. Strictly newer, because a cap can cut
    /// a run of rows that share the oldest read instant.
    /// </summary>
    public static AlertHistoryStanding FromCappedRead(
        System.Collections.Generic.IReadOnlyList<AlertHistoryFire> fires,
        System.Collections.Generic.IReadOnlyList<AlertHistoryClear> clears,
        DateTime? oldestClearReadUtc)
    {
        if (oldestClearReadUtc is not { } cutoff)
        {
            return new AlertHistoryStanding(fires, clears);
        }

        var known = new System.Collections.Generic.List<AlertHistoryFire>(fires.Count);
        foreach (var fire in fires)
        {
            if (fire.FireAtUtc > cutoff)
            {
                known.Add(fire);
            }
        }

        return new AlertHistoryStanding(known, clears);
    }

    /// <summary>The newest fire no clear closed, whatever grain: the answer of <see cref="IAlertHistoryStore.GetOpenFireAsync"/>.</summary>
    public AlertHistoryFire? NewestOpen() => OpenFor(_ => true);

    /// <summary>
    /// The newest fire row <paramref name="ownsFire"/> says is the grain's own, or null when none is open. It is open when no clear
    /// <paramref name="ownsClear"/> says is the grain's (null: every clear is) is as new as the fire. Only the grain's newest fire is
    /// considered: an older one is the same incident, and a clear after the newest fire closes it.
    /// </summary>
    public AlertHistoryFire? OpenFor(Func<AlertHistoryFire, bool> ownsFire, Func<AlertHistoryClear, bool>? ownsClear = null)
    {
        foreach (var fire in Fires)
        {
            if (!ownsFire(fire))
            {
                continue;
            }

            foreach (var clear in Clears)
            {
                if ((ownsClear is null || ownsClear(clear)) && !AlertHistoryEscalationSeed.IsOpen(fire.FireAtUtc, clear.AtUtc))
                {
                    return null;
                }
            }

            return fire;
        }

        return null;
    }
}

/// <summary>
/// One alert event to persist. Carries both the display strings (Dashboard persists these verbatim) and the optional resolved
/// numerics (Lite persists these into DOUBLE columns, falling back to parsing the display text).
///
/// <para>The delivery disposition arrives as one <see cref="AlertDelivery"/>, which has no public constructor, so a producer
/// cannot state a send outcome without its channel, transpose the two strings, or hand-write a delivered row. The three
/// column-shaped members below are projections for the store writers.</para>
/// </summary>
public sealed record AlertHistoryRecord(
    string  ServerId, string ServerName, string MetricName,
    string  CurrentValueText, string ThresholdValueText,    // Dashboard persists these
    double? NumericCurrentValue, double? NumericThresholdValue, // Lite persists these
    AlertDelivery Delivery,
    bool    Muted, string? DetailText, string? ContextJson)
{
    /// <summary>The <c>alert_sent</c> column. A delivery measurement on every row.</summary>
    public bool AlertSent => Delivery.Sent;

    /// <summary>The <c>notification_type</c> column — which channel the row is about.</summary>
    public string NotificationType => Delivery.Channel;

    /// <summary>The <c>send_error</c> column.</summary>
    public string? SendError => Delivery.SendError;

    /// <summary>
    /// The <c>alert_time</c> the row is written with (UTC, microsecond precision), or null for the store's own clock. The Darling
    /// deliverer and finding sender stamp it so the investigation request's link row carries the same instant as the history row.
    /// </summary>
    public DateTime? AlertTimeUtc { get; init; }

    /// <summary>
    /// The exact key of a store-wide alert whose rows share <c>server_id</c> 0 and a metric name across many keys (a job, a policy),
    /// or null (#7076). Darling persists it as <c>alert_key</c> so a restart can find one key's own open row.
    /// </summary>
    public string? AlertKey { get; init; }

    /// <summary>When a resolution was delivered to at least one channel (UTC), or null (#5825). Written only by Darling,
    /// on a resolution row, as <c>resolution_sent_at</c>; every other row leaves the three resolution members null.</summary>
    public DateTime? ResolutionSentAtUtc { get; init; }

    /// <summary>The channels a resolution went to, or would have gone to when muted: comma-separated
    /// <see cref="NotificationRouter"/> channel names (#5825). Persisted as <c>resolution_channels</c>.</summary>
    public string? ResolutionChannels { get; init; }

    /// <summary>What the resolution's send did: <c>sent</c>, <c>failed: </c> and the failed channels, or <c>muted</c>
    /// (#5825). Persisted as <c>resolution_outcome</c>.</summary>
    public string? ResolutionOutcome { get; init; }
}
