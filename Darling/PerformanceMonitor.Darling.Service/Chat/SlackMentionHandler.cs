/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service.Chat;

/// <summary>#7659: what the newest request of a thread makes a mention do (design section 4, the one rule).</summary>
public enum SlackChatRule
{
    /// <summary>The newest request is an unclaimed chat request: the message joins it.</summary>
    Join,

    /// <summary>The newest request is in play: the message waits for it to end.</summary>
    Wait,

    /// <summary>The newest request has ended, or there is none: a linked chat request opens now.</summary>
    Open,
}

/// <summary>#7659: the bot's answers in a thread, one sentence each. Posted once per thread and cause; never a journal event the agent sees.</summary>
public static class SlackChatAnswers
{
    public const string NoGrant = "You don't have the ask grant for this server, so I can't send this to the agent. An admin can grant it.";
    public const string OutsideThread = "I only work inside a request's thread.";
    public const string OldRequest = "This request is more than 7 days old, so I won't open a new one from it. Mention me in a newer request's thread.";
    public const string Waiting = "Got it. The agent will read this when it finishes the current request.";
    public const string OverCap = "This thread has reached 6 agent requests this hour. I'll open yours when the hour ends.";
    public const string Offline = "No agent has picked this up in 5 minutes. It may be offline.";
    public const string RouteCap = "This route has reached its agent requests for this hour. I'll open yours when the hour ends.";
    public const string WaitingFull = "This thread already has as many messages waiting for the agent as it can hold, so I can't take this one until it has read them.";
    public const string AgentOff = "Investigations are off for this alert, so I can't send this to the agent.";
    public const string MessageCut = "Your message is longer than 4,000 characters, so the agent gets only the first part.";
    public const string TryAgain = "I couldn't read your message just now because my database was not reachable. Please mention me again in a few minutes.";

    /// <summary>The answer kinds, as the once marks name them.</summary>
    public const string NoGrantKind = "no_grant", OutsideKind = "outside", OldKind = "old", WaitingKind = "waiting", OverCapKind = "over_cap",
        OfflineKind = "offline", RouteCapKind = "route_cap", WaitingFullKind = "waiting_full",
        AgentOffKind = "agent_off", MessageCutKind = "message_cut", TryAgainKind = "try_again";
}

/// <summary>
/// #7659: only messages mentioning the bot count, and subtypes (edit, broadcast) are ignored. A mention outside a request thread,
/// or on a thread whose first request opened over 7 days ago, opens nothing and is answered once. A person without <c>ask</c> gets
/// a no-text journal row and one answer. Otherwise the thread's newest request decides: join an unclaimed chat request, wait on one
/// in play, or open a linked one under the thread's and route's hourly caps. The text, bounded and with bot mentions removed,
/// reaches the agent only as <c>person_requests</c> on the claim answer.
/// </summary>
public sealed class SlackMentionHandler : ISlackEventHandlers
{
    private readonly ISlackChatStore _store;
    private readonly SlackChatAnswering _answers;
    private readonly Func<IReadOnlyList<NotificationRoute>> _routes;
    private readonly ILogger _logger;
    private readonly Func<DateTime> _utcNow;

    /// <param name="throttle">Where a 429's block is recorded, shared with the thread posts. A new one when null.</param>
    public SlackMentionHandler(ISlackChatStore store, ISlackBotPosts posts, Func<IReadOnlyList<NotificationRoute>> routes, ILogger logger, Func<DateTime>? utcNow = null,
        SlackPostThrottle? throttle = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        ArgumentNullException.ThrowIfNull(posts);
        _routes = routes ?? throw new ArgumentNullException(nameof(routes));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _utcNow = utcNow ?? (static () => DateTime.UtcNow);
        _answers = new SlackChatAnswering(_store, posts, _logger, throttle ?? new SlackPostThrottle(), _utcNow);
    }

    /// <summary>The event type of a mention.</summary>
    public const string AppMention = "app_mention";

    /// <summary>The event type of a channel message, which counts only when it mentions the bot.</summary>
    public const string Message = "message";

    /// <summary>PURE: whether an event of <paramref name="eventType"/> with <paramref name="text"/> is a mention of the bot <paramref name="botUserId"/>.
    /// An <c>app_mention</c> is one by its type; a <c>message</c> is one only when its text carries the bot's token.</summary>
    public static bool IsMention(string? eventType, string? text, string? botUserId) =>
        string.Equals(eventType, AppMention, StringComparison.Ordinal)
        || (string.Equals(eventType, Message, StringComparison.Ordinal) && !string.IsNullOrWhiteSpace(botUserId) && BotToken(botUserId).IsMatch(text ?? ""));

    /// <summary>PURE: <paramref name="text"/> with every <c>&lt;@bot&gt;</c> token removed, wherever it sits, runs of spaces collapsed and the ends trimmed.</summary>
    public static string StripBotMentions(string? text, string? botUserId)
    {
        var value = text ?? "";
        if (string.IsNullOrWhiteSpace(botUserId))
        {
            return value.Trim();
        }

        var stripped = BotToken(botUserId).Replace(value, " ");
        return s_spaces.Replace(stripped, " ").Trim();
    }

    /// <summary>PURE: the one rule over the newest request of the thread.</summary>
    public static SlackChatRule Decide(SlackChatNewest? newest)
    {
        if (newest is null)
        {
            return SlackChatRule.Open;
        }

        if (newest.State == "open")
        {
            return newest.TriggerKind == InvestigationTriggerKinds.Chat ? SlackChatRule.Join : SlackChatRule.Wait;
        }

        return newest.State == "claimed" ? SlackChatRule.Wait : SlackChatRule.Open;
    }

    /// <summary>PURE: whether a thread whose first request opened at <paramref name="openedAtUtc"/> is past the age limit at <paramref name="nowUtc"/>.</summary>
    public static bool IsTooOld(DateTime openedAtUtc, DateTime nowUtc) => nowUtc - openedAtUtc > SlackChatRules.ThreadAgeLimit;

    private static readonly Regex s_spaces = new(@"[ \t]{2,}", RegexOptions.Compiled);

    /* The bot's mention as Slack writes it in message text: <@U123> or <@U123|name>. The id is escaped, so a token for another user never matches. */
    private static Regex BotToken(string botUserId) => new("<@" + Regex.Escape(botUserId.Trim()) + @"(\|[^>]*)?>", RegexOptions.CultureInvariant);

    /// <summary>Presses are not this handler's: the buttons (#7658) take them.</summary>
    public Task HandleInteractiveAsync(SlackInboundInteraction inbound, CancellationToken cancellationToken) => Task.CompletedTask;

    /// <inheritdoc />
    public async Task HandleEventAsync(SlackInboundEvent inbound, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(inbound);
        var text = Text(inbound.Event, "text");
        if (Text(inbound.Event, "subtype") is not null || string.IsNullOrWhiteSpace(inbound.UserId) || !IsMention(inbound.EventType, text, inbound.BotUserId))
        {
            return;
        }

        var now = DateTime.SpecifyKind(_utcNow(), DateTimeKind.Utc);
        var identity = "slack:" + inbound.TeamId + ":" + inbound.UserId;
        var threadTs = inbound.ThreadTs ?? inbound.Ts;
        var thread = inbound.ThreadTs is null ? null : await _store.FindThreadAsync(inbound.Channel, inbound.ThreadTs, cancellationToken);
        NotificationRoute? route;
        if (thread is null)
        {
            route = _routes().FirstOrDefault(r => r.Enabled && string.Equals((r.SlackBotChannel ?? "").Trim(), inbound.Channel, StringComparison.Ordinal));
            if (route is null)
            {
                _logger.LogDebug("Slack mention outside a request thread, in a channel no route of this store names; nothing is done");
                return;
            }

            /* Outside a request thread (a top-level mention threads under itself): one answer and one journal row per person, channel and hour. */
            await RefuseAsync(null, route.RouteId, null, inbound.Channel, threadTs, identity, identity, SlackChatAnswers.OutsideKind, SlackChatAnswers.OutsideThread, inbound, now, cancellationToken);
            return;
        }

        /* The thread's own route decides, wherever it posts now: routes may share a channel, and a route that moved leaves its threads in the
           old one. A thread whose own route is gone or disabled stays silent, as an unowned channel does. */
        route = _routes().FirstOrDefault(r => r.RouteId == thread.RouteId);
        if (route is null || !route.Enabled)
        {
            _logger.LogDebug("Slack mention in the thread of request {ThreadRequestId}, whose route {RouteId} is gone or disabled; nothing is done", thread.ThreadRequestId, thread.RouteId);
            return;
        }

        if (IsTooOld(thread.OpenedAtUtc, now))
        {
            await RefuseAsync(thread.ThreadRequestId, thread.RouteId, thread.ServerId, thread.ChannelId, thread.ThreadTs, identity, identity, SlackChatAnswers.OldKind, SlackChatAnswers.OldRequest, inbound, now, cancellationToken);
            return;
        }

        var person = await _store.FindSlackPersonAsync(inbound.TeamId, inbound.UserId, cancellationToken);
        var level = person is { Enabled: true } ? await _store.RequestLevelAsync(person.PersonId, thread.ServerId, cancellationToken) : 0;
        if (person is null || level < 1)
        {
            /* No ask grant: one answer and one journal row per person, channel and hour; the row carries no text and names nobody as an asker. */
            var actor = person is null ? identity : "person:" + person.PersonId.ToString(CultureInfo.InvariantCulture);
            await RefuseAsync(thread.ThreadRequestId, thread.RouteId, thread.ServerId, thread.ChannelId, thread.ThreadTs, actor, identity, SlackChatAnswers.NoGrantKind, SlackChatAnswers.NoGrant, inbound, now, cancellationToken);
            return;
        }

        var newest = await _store.NewestRequestAsync(thread, cancellationToken);
        var message = new SlackPersonMessage(inbound.Channel, inbound.Ts, inbound.ThreadTs!, thread.ThreadRequestId, person.PersonId, identity,
            SlackChatRules.BoundMessage(StripBotMentions(text, inbound.BotUserId), out var cut));
        var saved = await _store.SaveMessageAsync(message, cancellationToken);
        switch (saved)
        {
            case SlackPersonMessageSaved.ThreadFull:
            case SlackPersonMessageSaved.PersonFull:
                /* The waiting caps: the message is not kept, and the person is told once an hour. */
                await RefuseAsync(thread.ThreadRequestId, thread.RouteId, thread.ServerId, thread.ChannelId, thread.ThreadTs, "person:" + person.PersonId.ToString(CultureInfo.InvariantCulture),
                    identity, SlackChatAnswers.WaitingFullKind, SlackChatAnswers.WaitingFull, inbound, now, cancellationToken);
                return;
        }

        if (cut)
        {
            /* For a duplicate too: the try that saved the message can have lost the store before this answer, and the key holds the message's ts. */
            await AnswerOnceAsync(thread, SlackChatAnswers.MessageCutKind, SlackChatAnswers.MessageCut,
                InvestigationRequestStore.ChatAnswerKey(SlackChatAnswers.MessageCutKind + ":" + inbound.Ts), cancellationToken);
        }

        if (saved == SlackPersonMessageSaved.Duplicate)
        {
            /* The same mention again (app_mention and message, or a retry): the message is saved, and the first try or the sweep acts on it. */
            return;
        }

        var asker = new SlackAsker(person.PersonId, identity, level);
        switch (Decide(newest))
        {
            case SlackChatRule.Join:
                if (await _store.JoinChatRequestAsync(newest!.RequestId, asker, message, cancellationToken))
                {
                    return;
                }

                /* The chat request was claimed between the read and the join: the message waits for it, and the sweep opens the next one. */
                await AnswerOnceAsync(thread, SlackChatAnswers.WaitingKind, SlackChatAnswers.Waiting, WaitingKey(newest.RequestId), cancellationToken);
                return;
            case SlackChatRule.Wait:
                await AnswerOnceAsync(thread, SlackChatAnswers.WaitingKind, SlackChatAnswers.Waiting, WaitingKey(newest!.RequestId), cancellationToken);
                return;
            default:
                await _answers.OpenAsync(route, thread, newest?.RequestId ?? thread.ThreadRequestId, [asker], [message], now,
                    answerCaps: true, cancellationToken);
                return;
        }
    }

    /// <inheritdoc />
    /// <remarks>The answer has no once mark, because the mark is a write to the store that could not be reached. The listener calls this once per mention.</remarks>
    public Task HandleLostMentionAsync(SlackInboundEvent inbound, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(inbound);
        return _answers.AnswerOnceAsync(new SlackChatAnswer(null, null, null, SlackChatAnswers.TryAgainKind, SlackChatAnswers.TryAgain, inbound.Channel,
            inbound.ThreadTs ?? inbound.Ts, OnceKey: null, InvestigationRequestStore.ChatAnswerKey(SlackChatAnswers.TryAgainKind)), cancellationToken);
    }

    /* A refusal (outside a thread, an old thread, no grant, the waiting caps): the shared one, with the mention's channel, ts and event as the journal detail. */
    private Task RefuseAsync(Guid? requestId, int? routeId, int? serverId, string channel, string threadTs, string actor, string identity, string kind, string text,
        SlackInboundEvent inbound, DateTime now, CancellationToken cancellationToken) =>
        _answers.RefuseAsync(requestId, routeId, serverId, channel, threadTs, actor, identity, kind, text,
            inbound.Channel, inbound.Ts, inbound.ThreadTs, inbound.EventType, now, cancellationToken);

    /// <summary>The acknowledgement's key: once per request in play, so a later request in the same thread gets its own first acknowledgement.</summary>
    private static string WaitingKey(Guid inPlay) => InvestigationRequestStore.ChatAnswerKey(SlackChatAnswers.WaitingKind + ":" + inPlay.ToString("D"));

    private Task<bool> AnswerOnceAsync(SlackChatThread thread, string kind, string text, string answerKey, CancellationToken cancellationToken) =>
        _answers.AnswerOnceAsync(new SlackChatAnswer(thread.ThreadRequestId, thread.RouteId, thread.ServerId, kind, text, thread.ChannelId, thread.ThreadTs,
            SlackThreadPosts.OnceKey(thread.ThreadRequestId, answerKey), answerKey), cancellationToken);

    private static string? Text(JsonObject node, string name) =>
        node[name] is JsonValue value && value.TryGetValue<string>(out var text) ? text : null;
}

/// <summary>One answer of the bot in a thread: what it says and where, with the journal keys of its once mark. A null
/// <see cref="OnceKey"/> means no mark: the caller sends the answer only once.</summary>
internal sealed record SlackChatAnswer(Guid? RequestId, int? RouteId, int? ServerId, string Kind, string Text, string Channel, string ThreadTs, string? OnceKey, string AnswerKey);

/// <summary>#7659: what the mention handler and the sweep share: a once-marked answer in a thread, a refusal, and the open of a chat request under the caps.</summary>
internal sealed class SlackChatAnswering(ISlackChatStore store, ISlackBotPosts posts, ILogger logger, SlackPostThrottle throttle, Func<DateTime> utcNow)
{
    /// <summary>The longest wait after which the service itself sends an answer that did not go out. After a longer one the mark is
    /// released and nothing is sent until the person writes again.</summary>
    public static readonly TimeSpan LongestRetryWait = TimeSpan.FromSeconds(30);

    /// <summary>The wait before the next try when no connection to Slack opened.</summary>
    private static readonly TimeSpan NotSentWait = TimeSpan.FromSeconds(10);

    /// <summary>How many times one answer is tried again.</summary>
    private const int RetryLimit = 3;

    /// <summary>The event word a refusal journals when the sweep, not a Slack event, refused the message.</summary>
    public const string SweepEvent = "sweep";

    /// <summary>
    /// A refusal (outside a thread, an old thread, no grant, the waiting caps) answers once per person, channel, kind and hour, and journals
    /// only when it answered, so a channel member cannot drive posts or journal rows by repeating. The mark is written before the send. The
    /// journal row is the no-text one of a message that opened nothing, and never holds a person_id, since the asker check reads that key.
    /// </summary>
    public async Task RefuseAsync(Guid? requestId, int? routeId, int? serverId,
        string channel, string threadTs, string actor, string identity, string kind, string text, string messageChannel, string messageTs, string? messageThreadTs,
        string eventType, DateTime now, CancellationToken cancellationToken)
    {
        var answerKey = InvestigationRequestStore.ChatAnswerKey(kind + ":" + identity + ":" + now.ToString("yyyyMMddHH", CultureInfo.InvariantCulture));
        var onceKey = "slack_thread:refusal:" + channel + ":" + answerKey;
        await AnswerOnceAsync(new SlackChatAnswer(requestId, routeId, serverId, kind, text, channel, threadTs, onceKey, answerKey), cancellationToken,
            answered: () => store.JournalPersonMessageAsync(requestId, routeId, serverId, actor, kind, new JsonObject
        {
            ["identity"] = identity,
            ["channel"] = messageChannel,
            ["ts"] = messageTs,
            ["thread_ts"] = messageThreadTs,
            ["event"] = eventType,
            ["outcome"] = kind,
        }, InvestigationRequestStore.PersonMessageOnceKey(messageChannel, messageTs), cancellationToken));
    }

    /// <summary>Marks the answer once (the mark is written before the send, as every bot post is) and posts it as a reply in the thread, then runs
    /// <paramref name="answered"/> when Slack took it. False when another pass or service already answered, or when Slack did not take the answer.
    /// After a 429 or a failed connect the mark is released and, with <paramref name="retry"/>, the answer is sent after a short wait.</summary>
    public async Task<bool> AnswerOnceAsync(SlackChatAnswer answer, CancellationToken cancellationToken, bool retry = true, Func<Task>? answered = null)
    {
        var (sent, retryIn) = await TryAnswerAsync(answer, answered, cancellationToken);
        if (retry && retryIn is TimeSpan wait && wait <= LongestRetryWait)
        {
            /* Not awaited: the listener runs one handler at a time, so a wait here would hold every later mention and button press. */
            _ = RetryAsync(answer, answered, wait, cancellationToken);
        }

        return sent;
    }

    private async Task RetryAsync(SlackChatAnswer answer, Func<Task>? answered, TimeSpan wait, CancellationToken cancellationToken)
    {
        try
        {
            TimeSpan? retryIn = wait;
            for (var i = 0; i < RetryLimit && retryIn is TimeSpan next && next <= LongestRetryWait; i++)
            {
                await Task.Delay(next, cancellationToken);
                (_, retryIn) = await TryAnswerAsync(answer, answered, cancellationToken);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Stopped. */
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Slack chat answer {Kind} could not be sent again", answer.Kind);
        }
    }

    /* One try. RetryIn is set when the answer certainly did not go out, and no mark is left then. */
    private async Task<(bool Sent, TimeSpan? RetryIn)> TryAnswerAsync(SlackChatAnswer answer, Func<Task>? answered, CancellationToken cancellationToken)
    {
        var now = DateTime.SpecifyKind(utcNow(), DateTimeKind.Utc);
        if (throttle.BlockedUntil(answer.Channel, now) is DateTime until)
        {
            return (false, until - now);
        }

        if (answer.OnceKey is not null
            && !await store.MarkChatAnswerOnceAsync(answer.RequestId, answer.RouteId, answer.ServerId, answer.AnswerKey, answer.OnceKey, cancellationToken))
        {
            return (false, null);
        }

        var result = await posts.PostAsync(answer.Channel, answer.Text, [new { type = "section", text = new { type = "mrkdwn", text = answer.Text } }],
            answer.ThreadTs, cancellationToken);
        if (!result.Ok)
        {
            logger.LogWarning("Slack chat answer {Kind} was not delivered: {Error}", answer.Kind, result.Error);
        }

        if (!result.Ok && (result.RateLimited || result.NotSent))
        {
            var wait = result.RateLimited ? result.RetryAfter ?? SlackThreadPoster.DefaultRetryAfter : NotSentWait;
            if (result.RateLimited)
            {
                throttle.Block(answer.Channel, DateTime.SpecifyKind(utcNow(), DateTimeKind.Utc) + wait);
            }

            if (answer.OnceKey is not null)
            {
                await store.ReleaseMarkAsync(answer.OnceKey, cancellationToken);
            }

            return (false, wait);
        }

        if (!result.Ok)
        {
            /* Slack rejected the post, or may have it: the mark stays, so it is not sent again. */
            return (false, null);
        }

        if (answered is not null)
        {
            await answered();
        }

        return (true, null);
    }

    /// <summary>Opens a chat request for <paramref name="messages"/>: the caps first (over one, the messages wait and, with <paramref name="answerCaps"/>,
    /// the bot says so once an hour), then the store's open under the route lock, which checks them again. An open wakes the agents' long poll.</summary>
    public async Task<SlackChatOpenOutcome> OpenAsync(NotificationRoute route, SlackChatThread thread,
        Guid parentRequestId, IReadOnlyList<SlackAsker> askers, IReadOnlyList<SlackPersonMessage> messages, DateTime now, bool answerCaps, CancellationToken cancellationToken)
    {
        var counts = await store.ChatCountsAsync(thread.ThreadRequestId, thread.RouteId, now, cancellationToken);
        var outcome = counts.ThreadLastHour >= SlackChatRules.PerThreadPerHour ? SlackChatOpenOutcome.ThreadCap
            : counts.RouteLastHour >= route.AgentMaxPerHour ? SlackChatOpenOutcome.RouteCap
            : (SlackChatOpenOutcome?)null;
        if (outcome is null)
        {
            var result = await store.OpenChatRequestAsync(thread, parentRequestId, askers, messages, route.AgentMaxPerHour, now, cancellationToken);
            outcome = result.Outcome;
            if (outcome == SlackChatOpenOutcome.Opened)
            {
                InvestigationOpenSignal.Shared.WakeAll();
                logger.LogInformation("Slack mention opened chat request {RequestId} in the thread of request {ThreadRequestId} with {Askers} asker(s) and {Messages} message(s)",
                    result.RequestId, thread.ThreadRequestId, askers.Count, messages.Count);
            }
            else if (outcome == SlackChatOpenOutcome.ParentGone)
            {
                /* No request can open for these messages now or on any later pass, so they are refused (no post) rather than left waiting. */
                logger.LogWarning("Slack mention could not open a chat request: the parent request {Parent} is gone; {Messages} message(s) are refused", parentRequestId, messages.Count);
                foreach (var message in messages)
                {
                    await store.RefuseMessageAsync(message, cancellationToken);
                }
            }
            else if (outcome == SlackChatOpenOutcome.AgentOff)
            {
                /* Refused rather than left waiting: a waiting message would hold a slot of every later sweep's batch. */
                logger.LogInformation("Slack mention opened no chat request in the thread of request {ThreadRequestId}: no route gives its alert an agent level; {Messages} message(s) are refused",
                    thread.ThreadRequestId, messages.Count);

                /* The answer goes first: when the store is lost between the two, the message still waits and the sweep refuses it. */
                await AnswerHourlyAsync(thread, SlackChatAnswers.AgentOffKind, SlackChatAnswers.AgentOff, now, cancellationToken);
                foreach (var message in messages)
                {
                    await store.RefuseMessageAsync(message, cancellationToken);
                }
            }
            else if (outcome == SlackChatOpenOutcome.NothingWaiting)
            {
                logger.LogDebug("Slack chat request open for the thread of request {ThreadRequestId} found its {Messages} message(s) already taken", thread.ThreadRequestId, messages.Count);
            }
        }

        if (answerCaps && outcome is SlackChatOpenOutcome.ThreadCap or SlackChatOpenOutcome.RouteCap)
        {
            var kind = outcome == SlackChatOpenOutcome.ThreadCap ? SlackChatAnswers.OverCapKind : SlackChatAnswers.RouteCapKind;
            var text = outcome == SlackChatOpenOutcome.ThreadCap ? SlackChatAnswers.OverCap : SlackChatAnswers.RouteCap;
            await AnswerHourlyAsync(thread, kind, text, now, cancellationToken);
        }

        return outcome.Value;
    }

    /* One answer per thread, kind and hour. */
    private Task<bool> AnswerHourlyAsync(SlackChatThread thread, string kind, string text, DateTime now, CancellationToken cancellationToken)
    {
        var answerKey = InvestigationRequestStore.ChatAnswerKey(kind + ":" + now.ToString("yyyyMMddHH", CultureInfo.InvariantCulture));
        return AnswerOnceAsync(new SlackChatAnswer(thread.ThreadRequestId, thread.RouteId, thread.ServerId, kind, text, thread.ChannelId, thread.ThreadTs,
            SlackThreadPosts.OnceKey(thread.ThreadRequestId, answerKey), answerKey), cancellationToken);
    }
}

/// <summary>#7659: the sweep's two arms, on the request sweep's tick: a chat request opens for the waiting messages of a thread whose newest request has
/// ended (or they join an unclaimed one), under the handler's rules read now: the thread's first request is within the age limit and each asker's
/// live level is at least 1; a message failing either is refused as the handler refuses a mention. An unclaimed chat request older than
/// <see cref="SlackChatRules.OfflineAfter"/> gets the offline answer once.</summary>
public sealed class SlackChatSweep
{
    private readonly ISlackChatStore _store;
    private readonly SlackChatAnswering _answers;
    private readonly Func<IReadOnlyList<NotificationRoute>> _routes;
    private readonly ILogger _logger;
    private readonly Func<DateTime> _utcNow;

    /// <summary>The most threads one sweep opens for.</summary>
    public const int BatchSize = 50;

    /// <param name="throttle">Where a 429's block is recorded, shared with the thread posts. A new one when null.</param>
    public SlackChatSweep(ISlackChatStore store, ISlackBotPosts posts, Func<IReadOnlyList<NotificationRoute>> routes, ILogger logger, Func<DateTime>? utcNow = null,
        SlackPostThrottle? throttle = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        ArgumentNullException.ThrowIfNull(posts);
        _routes = routes ?? throw new ArgumentNullException(nameof(routes));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _utcNow = utcNow ?? (static () => DateTime.UtcNow);
        _answers = new SlackChatAnswering(_store, posts, _logger, throttle ?? new SlackPostThrottle(), _utcNow);
    }

    /// <summary>One sweep. Answers how many chat requests opened and how many offline answers posted. Throws what the store throws.</summary>
    public async Task<(int Opened, int Offline)> RunOnceAsync(CancellationToken cancellationToken)
    {
        var now = DateTime.SpecifyKind(_utcNow(), DateTimeKind.Utc);
        var routes = _routes();
        var opened = 0;
        foreach (var waiting in await _store.WaitingThreadsAsync(BatchSize, cancellationToken))
        {
            var route = routes.FirstOrDefault(r => r.RouteId == waiting.RouteId);
            if (route is null || !route.Enabled)
            {
                /* No request can open on a route that is gone or disabled, so the thread's waiting messages are refused (no post, no journal row)
                   rather than holding a slot of every later batch ahead of threads that can open. */
                foreach (var message in await _store.WaitingMessagesAsync(waiting.ThreadRequestId, cancellationToken))
                {
                    await _store.RefuseMessageAsync(message, cancellationToken);
                }

                _logger.LogInformation("Slack chat sweep refused the {Messages} waiting message(s) of the thread of request {ThreadRequestId}: its route {RouteId} is gone or disabled",
                    waiting.Messages, waiting.ThreadRequestId, waiting.RouteId);
                continue;
            }

            var thread = new SlackChatThread(waiting.ThreadRequestId, waiting.RouteId, waiting.ServerId, waiting.ChannelId, waiting.ThreadTs, waiting.OpenedAtUtc);
            var newest = await _store.NewestRequestAsync(thread, cancellationToken);
            var rule = SlackMentionHandler.Decide(newest);
            if (rule == SlackChatRule.Wait)
            {
                continue;
            }

            var messages = await _store.WaitingMessagesAsync(thread.ThreadRequestId, cancellationToken);
            if (messages.Count == 0)
            {
                continue;
            }

            /* The handler's age rule, applied now: a thread whose first request is past the limit opens nothing, and every waiting message of it
               is refused as a mention there is refused. */
            if (SlackMentionHandler.IsTooOld(thread.OpenedAtUtc, now))
            {
                foreach (var message in messages)
                {
                    await RefuseAsync(thread, message, SlackChatAnswers.OldKind, SlackChatAnswers.OldRequest, now, cancellationToken);
                }

                continue;
            }

            /* The handler's grant rule, applied now: each asker's level is read live (0 for a disabled person, or once the grant is gone), and a
               message whose asker reads 0 is refused as a mention without the grant is refused, so no chat request is opened or joined at level 0
               and no such text reaches the agent. The rest open or join as their askers' live levels say. */
            var levels = new Dictionary<long, int>();
            var askers = new List<SlackAsker>();
            var granted = new List<SlackPersonMessage>();
            foreach (var message in messages)
            {
                var level = 0;
                if (message.PersonId is long personId)
                {
                    if (!levels.TryGetValue(personId, out level))
                    {
                        level = await _store.RequestLevelAsync(personId, thread.ServerId, cancellationToken);
                        levels[personId] = level;
                        if (level >= 1)
                        {
                            askers.Add(new SlackAsker(personId, message.Identity, level));
                        }
                    }
                }

                if (level >= 1)
                {
                    granted.Add(message);
                }
                else
                {
                    await RefuseAsync(thread, message, SlackChatAnswers.NoGrantKind, SlackChatAnswers.NoGrant, now, cancellationToken);
                }
            }

            if (granted.Count == 0)
            {
                continue;
            }

            if (rule == SlackChatRule.Join)
            {
                foreach (var message in granted)
                {
                    await _store.JoinChatRequestAsync(newest!.RequestId, askers.First(a => a.PersonId == message.PersonId), message, cancellationToken);
                }

                continue;
            }

            if (await _answers.OpenAsync(route, thread, newest?.RequestId ?? thread.ThreadRequestId, askers, granted, now,
                    answerCaps: false, cancellationToken) == SlackChatOpenOutcome.Opened)
            {
                opened++;
            }
        }

        /* An offline answer that did not go out needs no retry of its own: the next sweep reads the request again. */
        var offline = 0;
        var offlineKey = InvestigationRequestStore.ChatAnswerKey(SlackChatAnswers.OfflineKind);
        foreach (var chat in await _store.UnclaimedChatRequestsAsync(now - SlackChatRules.OfflineAfter, cancellationToken))
        {
            if (await _answers.AnswerOnceAsync(new SlackChatAnswer(chat.RequestId, chat.RouteId, chat.ServerId, SlackChatAnswers.OfflineKind, SlackChatAnswers.Offline,
                    chat.ChannelId, chat.ThreadTs, SlackThreadPosts.OnceKey(chat.RequestId, offlineKey), offlineKey), cancellationToken, retry: false))
            {
                offline++;
            }
        }

        return (opened, offline);
    }

    /* A waiting message the rules refuse: marked refused first, so no later pass reads it as waiting, then closed out as the handler closes a refused
       mention: one sentence to the person once an hour, and a journal row with no text and no person_id only when it answered. */
    private async Task RefuseAsync(SlackChatThread thread, SlackPersonMessage message, string kind, string text, DateTime now, CancellationToken cancellationToken)
    {
        await _store.RefuseMessageAsync(message, cancellationToken);
        var actor = message.PersonId is long personId ? "person:" + personId.ToString(CultureInfo.InvariantCulture) : message.Identity;
        await _answers.RefuseAsync(thread.ThreadRequestId, thread.RouteId, thread.ServerId, thread.ChannelId, thread.ThreadTs, actor,
            message.Identity, kind, text, message.ChannelId, message.Ts, message.ThreadTs, SlackChatAnswering.SweepEvent, now, cancellationToken);
    }
}

/// <summary>#7659: the buttons' handler and the mentions' handler behind the listener's one seam: a press goes to the first, an event to the second.</summary>
public sealed class CompositeSlackEventHandlers(ISlackEventHandlers presses, ISlackEventHandlers mentions) : ISlackEventHandlers
{
    /// <inheritdoc />
    public Task HandleEventAsync(SlackInboundEvent inbound, CancellationToken cancellationToken) => mentions.HandleEventAsync(inbound, cancellationToken);

    /// <inheritdoc />
    public Task HandleLostMentionAsync(SlackInboundEvent inbound, CancellationToken cancellationToken) => mentions.HandleLostMentionAsync(inbound, cancellationToken);

    /// <inheritdoc />
    public Task HandleInteractiveAsync(SlackInboundInteraction inbound, CancellationToken cancellationToken) => presses.HandleInteractiveAsync(inbound, cancellationToken);
}
