/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Chat;

/// <summary>
/// #7656: which request a post belongs to and where its thread is. <see cref="ThreadRequestId"/> is the request whose thread the
/// post goes into: the request itself, or for a linked request the thread's first request. <see cref="BotChannel"/> is the
/// route's bot channel id, null or blank when none. <see cref="Practice"/> is a drill and gets no thread.
/// </summary>
public sealed record SlackThreadTarget(Guid RequestId, Guid ThreadRequestId, int RouteId, int ServerId, string? BotChannel, bool Practice);

/// <summary>#7656: how one thread post ended.</summary>
public enum SlackThreadPostOutcome
{
    /// <summary>Delivered.</summary>
    Posted,

    /// <summary>A practice request: nothing written, nothing sent.</summary>
    Practice,

    /// <summary>The route has no bot channel: nothing written, nothing sent.</summary>
    NoChannel,

    /// <summary>A reply with no thread to join: the parent post has not delivered. Nothing written, nothing sent.</summary>
    NoThread,

    /// <summary>The once mark was already there: another pass or service posted it.</summary>
    AlreadyPosted,

    /// <summary>The mark was written and the send failed. Not retried: the mark stays, as the report notice's does.</summary>
    Failed,

    /// <summary>Slack answered 429: the post did not go out. Its mark is released, and the channel waits for Retry-After.</summary>
    RateLimited,

    /// <summary>The connection to Slack never opened: the post did not go out. Its mark is released, so a later pass tries again.</summary>
    NotSent,
}

/// <summary>
/// #7656: the channels Slack has rate-limited, each with the time its Retry-After ends. <c>chat.postMessage</c> allows about
/// one post a second per channel and an alert storm opens many requests at once, so a 429 is expected. The poster records it
/// and the pass posts nothing to a blocked channel before its time.
/// </summary>
public sealed class SlackPostThrottle
{
    private readonly Dictionary<string, DateTime> _blockedUntil = new(StringComparer.Ordinal);
    private readonly object _lock = new();

    /// <summary>Blocks <paramref name="channel"/> until <paramref name="untilUtc"/>. A later time replaces an earlier one, never the reverse.</summary>
    public void Block(string channel, DateTime untilUtc)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        lock (_lock)
        {
            if (!_blockedUntil.TryGetValue(channel, out var current) || current < untilUtc)
            {
                _blockedUntil[channel] = untilUtc;
            }
        }
    }

    /// <summary>When the block on <paramref name="channel"/> ends, or null when the channel is open at <paramref name="nowUtc"/>.</summary>
    public DateTime? BlockedUntil(string channel, DateTime nowUtc)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        lock (_lock)
        {
            if (!_blockedUntil.TryGetValue(channel, out var until))
            {
                return null;
            }

            if (until > nowUtc)
            {
                return until;
            }

            _blockedUntil.Remove(channel);
            return null;
        }
    }
}

/// <summary>
/// #7656: one Slack thread per request. The request post is the parent, on the route's bot channel, and every later post replies to it.
/// The once mark is written before the send, so a replay or a second service posts each thing once. A practice request gets no
/// thread, and a route with no bot channel posts nothing. A 429 releases its mark (Slack did not take the post) and blocks the
/// channel until Retry-After. A connection that never opened releases it too, up to <see cref="NotSentLimit"/> tries. Others keep it: a
/// timeout may have posted, and a retry does not fix <c>channel_not_found</c> or <c>not_in_channel</c>.
/// </summary>
public sealed class SlackThreadPoster
{
    /// <summary>How long a channel waits after a 429 that carries no <c>Retry-After</c>. Slack sends the header on every 429, so this
    /// stands in only for an answer with it stripped.</summary>
    public static readonly TimeSpan DefaultRetryAfter = TimeSpan.FromSeconds(60);

    /// <summary>How many tries one post gets while no connection to Slack opens. The last one keeps its mark.</summary>
    public const int NotSentLimit = 10;

    /* The tries of each post that never reached Slack, by once key. In memory: a restart gives a post its tries again. */
    private readonly ConcurrentDictionary<string, int> _notSent = new(StringComparer.Ordinal);

    private readonly ISlackRequestThreadStore _store;
    private readonly ISlackBotPosts _posts;
    private readonly ILogger<SlackThreadPoster> _logger;
    private readonly SlackPostThrottle _throttle;
    private readonly Func<DateTime> _utcNow;
    private readonly ISlackCardStore? _cards;

    /// <param name="throttle">Where a 429's block is recorded; the pass that drives this poster shares it. A new one when null.</param>
    /// <param name="utcNow">The clock the block's end is measured from.</param>
    /// <param name="cards">Where a delivered card with buttons is saved (#7658), so a press on it is recognized. Null saves none.</param>
    public SlackThreadPoster(ISlackRequestThreadStore store, ISlackBotPosts posts, ILogger<SlackThreadPoster> logger,
        SlackPostThrottle? throttle = null, Func<DateTime>? utcNow = null, ISlackCardStore? cards = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _posts = posts ?? throw new ArgumentNullException(nameof(posts));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _throttle = throttle ?? new SlackPostThrottle();
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _cards = cards;
    }

    /// <summary>The throttle this poster records a 429 in.</summary>
    public SlackPostThrottle Throttle => _throttle;

    /// <summary>Posts <paramref name="content"/> for <paramref name="target"/> under <paramref name="postKey"/> (one of the
    /// <see cref="SlackThreadPosts"/> keys). The request post (<see cref="SlackThreadPosts.RequestKey"/>) opens the thread when the
    /// target has none; every other key replies in the thread and posts nothing without one.</summary>
    public async Task<SlackThreadPostOutcome> PostAsync(SlackThreadTarget target, string postKey, SlackThreadPostContent content, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentException.ThrowIfNullOrWhiteSpace(postKey);
        ArgumentNullException.ThrowIfNull(content);
        if (target.Practice)
        {
            return SlackThreadPostOutcome.Practice;
        }

        if (string.IsNullOrWhiteSpace(target.BotChannel))
        {
            return SlackThreadPostOutcome.NoChannel;
        }

        var thread = await _store.FindAsync(target.ThreadRequestId, cancellationToken);
        var opensThread = thread is null && string.Equals(postKey, SlackThreadPosts.RequestKey, StringComparison.Ordinal);
        if (thread is null && !opensThread)
        {
            return SlackThreadPostOutcome.NoThread;
        }

        var onceKey = SlackThreadPosts.OnceKey(target.RequestId, postKey);
        if (!await _store.MarkOnceAsync(target.RequestId, target.RouteId, target.ServerId, postKey, onceKey, cancellationToken))
        {
            return SlackThreadPostOutcome.AlreadyPosted;
        }

        var channel = thread?.ChannelId ?? target.BotChannel.Trim();
        var result = await _posts.PostAsync(channel, content.Text, content.Blocks, thread?.ThreadTs, cancellationToken);
        if (!result.Ok && result.RateLimited)
        {
            var until = DateTime.SpecifyKind(_utcNow(), DateTimeKind.Utc) + (result.RetryAfter ?? DefaultRetryAfter);
            _throttle.Block(channel, until);
            await _store.ReleaseMarkAsync(onceKey, cancellationToken);
            _logger.LogWarning("Slack rate-limited the thread post {PostKey} for investigation request {RequestId}; its mark is released and the channel waits until {Until:O}",
                postKey, target.RequestId, until);
            return SlackThreadPostOutcome.RateLimited;
        }

        if (!result.Ok && result.NotSent)
        {
            var tries = _notSent.AddOrUpdate(onceKey, 1, static (_, n) => n + 1);
            if (tries < NotSentLimit)
            {
                await _store.ReleaseMarkAsync(onceKey, cancellationToken);
                _logger.LogInformation("Slack could not be reached for the thread post {PostKey} of investigation request {RequestId} (try {Try} of {Limit}): {Error}",
                    postKey, target.RequestId, tries, NotSentLimit, result.Error);
                return SlackThreadPostOutcome.NotSent;
            }
        }

        _notSent.TryRemove(onceKey, out _);
        if (!result.Ok)
        {
            /* The error is Slack's word or an HTTP status, never the token: the client redacts it. */
            _logger.LogWarning("Slack thread post {PostKey} for investigation request {RequestId} was not delivered: {Error}",
                postKey, target.RequestId, result.Error);
            return SlackThreadPostOutcome.Failed;
        }

        if (opensThread)
        {
            if (string.IsNullOrWhiteSpace(result.Ts))
            {
                _logger.LogWarning("Slack thread parent for investigation request {RequestId} delivered without a ts; later posts cannot join it.", target.RequestId);
                return SlackThreadPostOutcome.Failed;
            }

            await _store.SaveAsync(new SlackRequestThread(target.ThreadRequestId, result.Channel ?? channel, result.Ts), cancellationToken);
        }
        else if (thread is not null && target.ThreadRequestId != target.RequestId
            && string.Equals(postKey, SlackThreadPosts.RequestKey, StringComparison.Ordinal))
        {
            /* A follow-up's request post replied in its parent's thread: the thread is saved as the follow-up's own, so a follow-up of
               the follow-up finds it with one lookup and the chain lands in the root's thread. */
            await _store.SaveAsync(new SlackRequestThread(target.RequestId, thread.ChannelId, thread.ThreadTs), cancellationToken);
        }

        /* A card with buttons is saved under the channel and ts Slack gave it (#7658): a press names the card by them, and only a stored card acts. */
        if (content.Card is { } card && _cards is not null)
        {
            if (string.IsNullOrWhiteSpace(result.Ts))
            {
                _logger.LogWarning("Slack card {PostKey} for investigation request {RequestId} delivered without a ts; its buttons cannot act.", postKey, target.RequestId);
            }
            else
            {
                await _cards.SaveCardAsync(new SlackCard(target.RequestId, postKey, result.Channel ?? channel, result.Ts, card.Kind, card.RecordId, target.ServerId), cancellationToken);
            }
        }

        return SlackThreadPostOutcome.Posted;
    }
}
