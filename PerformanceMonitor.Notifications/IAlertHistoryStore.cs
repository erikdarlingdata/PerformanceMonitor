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
    /// Newest successful email send, seeding the email cooldown across restart (#981). The send_error filter is why
    /// <see cref="AlertDelivery.FromFanout"/> keeps a failed webhook's error off a row that delivered.
    /// A non-null <paramref name="dedupKey"/> limits to rows carrying that #1140 fingerprint (#1154).
    /// </summary>
    Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null);

    /// <summary>
    /// Newest successful webhook send, seeding the webhook cooldown across restart (#1145). send_error is not filtered:
    /// a webhook channel's error (<see cref="AlertDelivery.ChannelFailed"/>) sits only on an undelivered row.
    /// A non-null <paramref name="dedupKey"/> limits to rows carrying that #1140 fingerprint (#1154).
    /// </summary>
    Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null);

    /// <summary>
    /// Newest paging-candidate row, any channel or result, muted or not: seeds Darling's Postgres Tier-0 cooldowns, which
    /// are stamped unconditionally (#2716). Do not filter on <c>alert_sent</c>. Digest rows are excluded, or they would
    /// hold the page a story earns when it gains corroboration (#3712). Analysis uses
    /// <see cref="GetLastDeliveredPageUtcAsync"/> (#3916). <paramref name="dedupKey"/> narrows as above (#1154).
    /// </summary>
    Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null);

    /// <summary>
    /// Newest delivered page (<c>alert_sent</c> true, digest excluded), seeding the analysis per-finding hold across a
    /// restart so a row that reached no one seeds nothing (#2054, #3916). Dashboard's JSON store answers with any row,
    /// as every page there raises a tray balloon.
    /// </summary>
    Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName);

    /// <summary>
    /// <see cref="GetLastDeliveredPageUtcAsync"/> for one incident of a metric name that several incidents share (#13710). A row
    /// that carries no incident counts for every one of them, because it cannot say which it was. A store that cannot tell
    /// incidents apart answers with any page of the metric.
    /// </summary>
    Task<DateTime?> GetLastIncidentPageUtcAsync(string serverId, string metricName, string dedupKey) =>
        GetLastDeliveredPageUtcAsync(serverId, metricName);

    /// <summary>
    /// Tier of the newest FIRE row at or after <paramref name="sinceUtc"/>, or null. Seeds <c>TierEscalation</c> across a
    /// restart (#5715).
    /// <para>A row with no tier in its context JSON counts as <paramref name="tierWhenRowCarriesNone"/>. Null when no row
    /// exists, the newest has no tier and no fallback, or a <paramref name="resolutionMetricName"/> row is as new
    /// (<see cref="AlertHistoryEscalationSeed.Resolve"/>).</para>
    /// <para>Muted fires count unless <paramref name="countMuted"/> is false. Throttled, unconfigured and folded fires count.
    /// A fire whose every channel failed does not (<see cref="AlertHistoryEscalationSeed.KeepUnlessEveryChannelFailedFilter"/>).</para>
    /// <para><paramref name="untilUtc"/> is exclusive: the engine passes its start instant. Both stores bound at microsecond
    /// precision (<see cref="AlertHistoryEscalationSeed.TruncateToMicroseconds"/>). Server identity is scoped by
    /// <see cref="AlertHistoryServerIdentity.SeedScope"/>.</para>
    /// <para>A failed read throws so the engine retries, unlike the cooldown seeds. The default body answers null.</para>
    /// </summary>
    Task<AlertSeverityLevel?> GetLastFiredTierAsync(
        string serverId, string metricName, string resolutionMetricName, DateTime sinceUtc, bool countMuted = true,
        AlertSeverityLevel? tierWhenRowCarriesNone = null, DateTime? untilUtc = null) =>
        Task.FromResult<AlertSeverityLevel?>(null);

    /// <summary>
    /// The newest FIRE row no resolution row closed, with value and context JSON, or null (#7068). Seeds standing alerts
    /// across a restart. Bounded by <paramref name="untilUtc"/> (exclusive) and <paramref name="sinceUtc"/>.
    /// <para>Any <paramref name="resolutionMetricNames"/> row as new as the fire closes it. A fire whose every channel failed
    /// is skipped so the retry fires. Muted fires count unless <paramref name="countMuted"/> is false. A failed read
    /// throws.</para>
    /// </summary>
    Task<AlertHistoryFire?> GetOpenFireAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        Task.FromResult<AlertHistoryFire?>(null);

    /// <summary>
    /// Every fire and resolution row under <see cref="GetOpenFireAsync"/>'s rules, so <see cref="AlertHistoryStanding.OpenFor"/>
    /// can answer per grain (file, plan, AG database) (#7068). The default body yields at most one row. A failed read throws.
    /// </summary>
    async Task<AlertHistoryStanding> GetStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        AlertHistoryStanding.Of(await GetOpenFireAsync(serverId, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted));

    /// <summary>
    /// The standing read behind "did this alert reach anyone": only fires that a remote channel sent, or in Lite that a toast
    /// showed or may have shown. Muted and held fires never count. A failed read throws.
    /// </summary>
    Task<AlertHistoryStanding> GetReachedStandingAsync(
        string serverId, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? untilUtc) =>
        GetStandingAsync(serverId, metricName, resolutionMetricNames, null, untilUtc, countMuted: false);

    /// <summary>
    /// #7076: <see cref="GetStandingAsync"/> for an alert with a key of its own (a job, a policy, a server's collector): the fire and resolution
    /// rows written under the key's <see cref="AlertHistoryServerIdentity.StorageId"/> whose <c>alert_key</c> is <paramref name="alertKey"/>. Rows written before the column carry no key and are
    /// not matched. The default body wraps <see cref="GetOpenFireAsync"/> with the key as the server key: a store that does not
    /// persist the key (Lite never writes these alerts) finds no row for a non-numeric key. A failed read throws.
    /// </summary>
    async Task<AlertHistoryStanding> GetKeyedStandingAsync(
        string alertKey, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        AlertHistoryStanding.Of(await GetOpenFireAsync(alertKey, metricName, resolutionMetricNames, sinceUtc, untilUtc, countMuted));

    /// <summary>
    /// <see cref="GetStandingAsync"/> with no server filter, because any server of an availability group can write a
    /// replica's disconnect alert and another can see it back (#12592). Same window, mute, failed-send and row-cap rules.
    /// The default body throws, so a store that cannot read across servers never answers "no history".
    /// </summary>
    Task<AlertHistoryStanding> GetStandingAcrossServersAsync(
        string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
        throw new NotSupportedException("This alert history store cannot read across servers.");

    /// <summary>
    /// The alert keys that start with <paramref name="alertKeyPrefix"/> and have an open fire row, under the rules of
    /// <see cref="GetKeyedStandingAsync"/> (#14333). The cost prefix reads every server, any other reads <c>server_id</c> 0. It finds the alert of a job no list names any more. A failed read throws,
    /// and so does the default body, so a store that keeps no key never answers "nothing open".
    /// </summary>
    Task<System.Collections.Generic.IReadOnlyList<string>> GetOpenAlertKeysAsync(
        string alertKeyPrefix, string metricName, System.Collections.Generic.IReadOnlyList<string> resolutionMetricNames,
        DateTime untilUtc) =>
        throw new NotSupportedException("This alert history store cannot read alert keys.");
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

    /// <summary>An open fire older than this, whose condition is gone at the first look after a start, ended long ago: its recovery is
    /// only written to the history, and nobody gets a message.</summary>
    public static readonly TimeSpan OldOpenFireAge = TimeSpan.FromDays(7);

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
    /// The standing when the resolution read may have stopped at its row cap: a fire at or before the oldest clear read
    /// may have its closing row outside the window, so it is dropped and the alert fires (the safe direction). Strictly
    /// newer, because a cap can cut a run of rows sharing that instant. Nothing is dropped when
    /// <paramref name="oldestClearReadUtc"/> is null.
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
/// One alert event to persist, with display strings (Dashboard) and optional numerics (Lite). <see cref="AlertDelivery"/>
/// has no public constructor, so no producer can hand-write a delivered row. The column-shaped members are projections.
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
    /// The exact key of an alert whose rows share a <c>server_id</c> and a metric name across many keys (a job, a policy, a collector),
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
