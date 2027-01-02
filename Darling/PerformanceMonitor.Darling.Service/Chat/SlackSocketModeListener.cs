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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service.Chat;

/// <summary>
/// #7657: the Socket Mode listener. Outbound WebSockets to Slack (<see cref="Connections"/>), so the store host needs no inbound
/// port. An envelope is acknowledged before parsing, so Slack never retries for a slow handler, then queued for one consumer
/// that filters (<see cref="SlackEnvelopeFilter"/>) and dispatches to <see cref="ISlackEventHandlers"/>.
///
/// <para>Ids come from <c>auth.test</c> (<c>team_id</c>, never <c>enterprise.id</c>, which would admit every workspace of an org)
/// and each connection's <c>hello</c> (app id). Until both are known every payload fails closed.</para>
///
/// <para>A full queue drops its oldest item, because a blocked receive loop delays acknowledgements. Slack's natural keys
/// (channel and ts, <c>WHERE state = 'pending'</c>) make a lost event safe, so nothing is persisted.</para>
/// </summary>
public sealed class SlackSocketModeListener
{
    /// <summary>How many connections the listener holds. The design fixes it; there is no setting.</summary>
    public const int DefaultConnections = 2;

    /// <summary>How many acknowledged payloads wait for the consumer before the oldest is dropped.</summary>
    public const int DefaultQueueCapacity = 1000;

    /// <summary>The longest wait between two connect attempts.</summary>
    public static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(60);

    /// <summary>The waits before a mention is handled again when the store could not be reached. After the last try the person is told.</summary>
    public static readonly IReadOnlyList<TimeSpan> MentionRetryWaits = [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)];

    /// <summary>The shortest time between two reads of the store's channels while the routes' channels stay the same.</summary>
    public static readonly TimeSpan StoreChannelsRefresh = TimeSpan.FromMinutes(1);

    /// <param name="Mention">Set on a mention that is handled again: it passed the filters before.</param>
    /// <param name="Retries">How many times <paramref name="Mention"/> was queued again.</param>
    private readonly record struct QueuedEnvelope(string Type, JsonObject Payload, int Connection, SlackInboundEvent? Mention = null, int Retries = 0);

    private readonly ISlackSocketModeTransport _transport;
    private readonly Func<string> _appToken;
    private readonly Func<string> _botToken;
    private readonly Func<IReadOnlyList<NotificationRoute>> _routes;
    private readonly ISlackEventHandlers _handlers;
    private readonly SlackListenerStatus _status;
    private readonly ILogger _logger;
    private readonly Func<int, TimeSpan> _backoff;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly Channel<QueuedEnvelope> _queue;
    private readonly SlackEventDedupe _dedupe = new();

    /* Slack sends one mention as an app_mention and as a message, and both can be lost: the key has no event type. */
    private readonly SlackEventDedupe _lostMentions = new(256);
    private readonly object _idsLock = new();
    private Task<bool>? _idsInFlight;
    private readonly bool[] _open;
    private readonly HashSet<string> _warnedDrops = new(StringComparer.Ordinal);
    private readonly object _warnLock = new();
    private string? _teamId;
    private string? _appId;
    private readonly Func<DateTime> _now;
    private long _unownedSinceWarning;
    private DateTime? _lastUnownedWarningUtc;
    private readonly Func<CancellationToken, Task<IReadOnlyCollection<string>>>? _readStoreChannels;

    /* Used by the consumer alone. */
    private HashSet<string> _storeChannels = new(StringComparer.Ordinal);
    private HashSet<string>? _routeChannelsAtRead;
    private DateTime _storeChannelsReadUtc;

    /// <summary>How often the listener warns that events keep arriving for channels no route of this store owns. The likely cause is
    /// a second store listening on the same Slack app: Socket Mode hands each event to one connection, so both stores acknowledge and
    /// lose each other's events. One line per window names it; the drops themselves are counted in the status.</summary>
    public static readonly TimeSpan UnownedChannelWarningWindow = TimeSpan.FromMinutes(10);

    /// <param name="transport">The network: the product's <see cref="SlackSocketModeWebApi"/>, or a test's scripted one.</param>
    /// <param name="appToken">The opened app-level token, read at each connect.</param>
    /// <param name="botToken">The opened bot token, read for <c>auth.test</c>.</param>
    /// <param name="routes">The live routes: a channel is owned when a route's <see cref="NotificationRoute.SlackBotChannel"/> names it, or
    /// <paramref name="storeChannels"/> does.</param>
    /// <param name="handlers">Where verified payloads go.</param>
    /// <param name="status">The counters the host logs and writes.</param>
    /// <param name="logger">The log.</param>
    /// <param name="connections">How many connections to hold; <see cref="DefaultConnections"/> in the product.</param>
    /// <param name="queueCapacity">The queue's bound; <see cref="DefaultQueueCapacity"/> in the product.</param>
    /// <param name="backoff">The wait before connect attempt <c>n</c> (1-based) after a failure; doubling to <see cref="MaxBackoff"/> by default.</param>
    /// <param name="delay">How the wait is taken; <see cref="Task.Delay(TimeSpan, CancellationToken)"/> in the product, a fake clock in a test.</param>
    /// <param name="nowUtc">The clock for the rate-limited warning and the channel reads; a fake clock in a test.</param>
    /// <param name="storeChannels">Reads the channels that hold a thread or a card of this store. They stay owned after a route moved.</param>
    public SlackSocketModeListener(
        ISlackSocketModeTransport transport,
        Func<string> appToken,
        Func<string> botToken,
        Func<IReadOnlyList<NotificationRoute>> routes,
        ISlackEventHandlers handlers,
        SlackListenerStatus status,
        ILogger logger,
        int connections = DefaultConnections,
        int queueCapacity = DefaultQueueCapacity,
        Func<int, TimeSpan>? backoff = null,
        Func<TimeSpan, CancellationToken, Task>? delay = null,
        Func<DateTime>? nowUtc = null,
        Func<CancellationToken, Task<IReadOnlyCollection<string>>>? storeChannels = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(appToken);
        ArgumentNullException.ThrowIfNull(botToken);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(handlers);
        ArgumentNullException.ThrowIfNull(status);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentOutOfRangeException.ThrowIfLessThan(connections, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(queueCapacity, 1);
        _transport = transport;
        _appToken = appToken;
        _botToken = botToken;
        _routes = routes;
        _handlers = handlers;
        _status = status;
        _logger = logger;
        Connections = connections;
        _open = new bool[connections];
        _backoff = backoff ?? DefaultBackoff;
        _delay = delay ?? (static (wait, ct) => Task.Delay(wait, ct));
        _now = nowUtc ?? (static () => DateTime.UtcNow);
        _readStoreChannels = storeChannels;
        _queue = Channel.CreateBounded<QueuedEnvelope>(
            new BoundedChannelOptions(queueCapacity) { FullMode = BoundedChannelFullMode.DropOldest, SingleReader = true, SingleWriter = false },
            _ => _status.QueueDropped());
        _status.QueueDepthSource = () => _queue.Reader.Count;
    }

    /// <summary>How many connections this listener holds.</summary>
    public int Connections { get; }

    /// <summary>The workspace id learned from <c>auth.test</c>; null until the connect learned it.</summary>
    public string? TeamId => Volatile.Read(ref _teamId);

    /// <summary>The app id learned from the first <c>hello</c>; null until a connection opened.</summary>
    public string? AppId => Volatile.Read(ref _appId);

    /// <summary>The bot's user id from <c>auth.test</c>, for the mention detection a later child adds.</summary>
    public string? BotUserId { get; private set; }

    /// <summary>The bot's bot id from <c>auth.test</c>.</summary>
    public string? BotId { get; private set; }

    /// <summary>PURE: the default wait before connect attempt <paramref name="attempt"/>: 2, 4, 8, 16, 32 seconds, then <see cref="MaxBackoff"/>.</summary>
    public static TimeSpan DefaultBackoff(int attempt)
    {
        var n = attempt < 1 ? 1 : attempt;
        var seconds = Math.Pow(2, Math.Min(n, 6));
        return seconds >= MaxBackoff.TotalSeconds ? MaxBackoff : TimeSpan.FromSeconds(seconds);
    }

    /// <summary>PURE: the acknowledgement frame for <paramref name="envelopeId"/>.</summary>
    public static string AckFrame(string envelopeId) =>
        JsonSerializer.Serialize(new Dictionary<string, string>(StringComparer.Ordinal) { ["envelope_id"] = envelopeId });

    /// <summary>Runs the connections and the consumer until <paramref name="cancellationToken"/> is cancelled, then closes every
    /// socket and returns. Never throws for a cancel.</summary>
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        _status.Started(Connections);
        _logger.LogInformation("Slack listener starting with {Connections} Socket Mode connections", Connections);
        var consumer = ConsumeAsync(cancellationToken);
        var loops = Enumerable.Range(0, Connections).Select(i => ConnectionLoopAsync(i, cancellationToken)).ToArray();
        try
        {
            await Task.WhenAll(loops);
        }
        finally
        {
            _queue.Writer.TryComplete();
            try
            {
                await consumer;
            }
            catch (OperationCanceledException)
            {
                /* The consumer ends with the token. */
            }

            _status.Stopped();
            _logger.LogInformation("Slack listener stopped: {Status}", SlackListenerStatus.Describe(_status.Read()));
        }
    }

    private async Task ConnectionLoopAsync(int index, CancellationToken cancellationToken)
    {
        var attempt = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            ISlackSocket? socket = null;
            try
            {
                if (!await EnsureIdsAsync(cancellationToken))
                {
                    attempt++;
                    await _delay(_backoff(attempt), cancellationToken);
                    continue;
                }

                var open = await _transport.OpenConnectionAsync(_appToken(), cancellationToken);
                if (!open.Ok || open.Url is null)
                {
                    var error = open.Error ?? "apps.connections.open failed";
                    _status.ConnectFailed(error);
                    attempt++;
                    _logger.LogWarning("Slack listener connection {Index} could not open: {Error}; next attempt in {Wait}", index, error, _backoff(attempt));
                    await _delay(_backoff(attempt), cancellationToken);
                    continue;
                }

                socket = await _transport.ConnectAsync(open.Url, cancellationToken);
                var reason = await ReceiveLoopAsync(socket, index, cancellationToken);
                var wasOpen = CloseAccounting(index, reason);
                if (wasOpen)
                {
                    /* The connection was healthy (it received hello), so the next retry starts the backoff over. */
                    attempt = 0;
                }

                if (reason.IsDisconnect)
                {
                    /* Slack's own disconnect: reconnect at once. */
                    attempt = 0;
                    _logger.LogInformation("Slack listener connection {Index} received disconnect ({Reason}); reconnecting", index, reason.Text);
                    continue;
                }

                attempt++;
                _logger.LogWarning("Slack listener connection {Index} closed ({Reason}, was open: {WasOpen}); next attempt in {Wait}", index, reason.Text, wasOpen, _backoff(attempt));
                await _delay(_backoff(attempt), cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                CloseAccounting(index, new CloseReason("stopped", false));
                break;
            }
            catch (Exception ex)
            {
                var error = SlackBotClient.Redact(SlackBotClient.Redact(ex.GetBaseException().Message, _appToken() ?? ""), _botToken() ?? "");
                if (!CloseAccounting(index, new CloseReason(error, false)))
                {
                    _status.ConnectFailed(error);
                }

                attempt++;
                _logger.LogWarning("Slack listener connection {Index} failed: {Error}; next attempt in {Wait}", index, error, _backoff(attempt));
                try
                {
                    await _delay(_backoff(attempt), cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
            finally
            {
                if (socket is not null)
                {
                    await CloseQuietlyAsync(socket);
                    socket.Dispose();
                }
            }
        }
    }

    private readonly record struct CloseReason(string Text, bool IsDisconnect);

    /// <summary>Marks connection <paramref name="index"/> closed in the status when it was open. Returns whether it was.</summary>
    private bool CloseAccounting(int index, CloseReason reason)
    {
        lock (_open)
        {
            if (!_open[index])
            {
                return false;
            }

            _open[index] = false;
        }

        _status.ConnectionClosed(reason.Text);
        return true;
    }

    private async Task<bool> EnsureIdsAsync(CancellationToken cancellationToken)
    {
        if (TeamId is not null)
        {
            return true;
        }

        /* One auth.test at a time: the connection loops share the call in flight rather than each making its own. */
        Task<bool> inFlight;
        lock (_idsLock)
        {
            _idsInFlight ??= LearnIdsAsync(cancellationToken);
            inFlight = _idsInFlight;
        }

        try
        {
            return await inFlight.WaitAsync(cancellationToken);
        }
        finally
        {
            lock (_idsLock)
            {
                if (ReferenceEquals(_idsInFlight, inFlight) && inFlight.IsCompleted)
                {
                    _idsInFlight = null;
                }
            }
        }
    }

    private async Task<bool> LearnIdsAsync(CancellationToken cancellationToken)
    {
        var auth = await _transport.AuthTestAsync(_botToken(), cancellationToken);
        if (!auth.Ok || string.IsNullOrWhiteSpace(auth.TeamId))
        {
            var error = "auth.test: " + (auth.Error ?? (auth.Ok ? "no team_id in the answer" : "not ok"));
            _status.ConnectFailed(error);
            _logger.LogWarning("Slack listener could not learn the workspace id ({Error}); no connection opens until it can", error);
            return false;
        }

        BotUserId = auth.UserId;
        BotId = auth.BotId;
        Volatile.Write(ref _teamId, auth.TeamId);
        if (AppId is not null)
        {
            _status.IdsLearned();
        }

        _logger.LogInformation("Slack listener learned the workspace id from auth.test");
        return true;
    }

    private async Task<CloseReason> ReceiveLoopAsync(ISlackSocket socket, int index, CancellationToken cancellationToken)
    {
        while (true)
        {
            var text = await socket.ReceiveAsync(cancellationToken);
            if (text is null)
            {
                return new CloseReason("closed by peer", false);
            }

            _status.Received();
            JsonObject? envelope;
            try
            {
                envelope = JsonNode.Parse(text) as JsonObject;
            }
            catch (JsonException)
            {
                envelope = null;
            }

            if (envelope is null)
            {
                _status.Dropped(SlackEnvelopeFilter.Name(SlackEnvelopeVerdict.DropMalformed));
                continue;
            }

            var type = Text(envelope, "type");
            if (string.Equals(type, "hello", StringComparison.Ordinal))
            {
                LearnAppId(envelope);
                MarkOpen(index);
                continue;
            }

            if (string.Equals(type, "disconnect", StringComparison.Ordinal))
            {
                return new CloseReason(Text(envelope, "reason") ?? "disconnect", true);
            }

            /* The acknowledgement goes first, before the payload is looked at. */
            var envelopeId = Text(envelope, "envelope_id");
            if (!string.IsNullOrEmpty(envelopeId))
            {
                await socket.SendAsync(AckFrame(envelopeId), cancellationToken);
                _status.Acked();
            }

            if (envelope["payload"] is not JsonObject payload)
            {
                _status.Dropped(SlackEnvelopeFilter.Name(SlackEnvelopeVerdict.DropMalformed));
                continue;
            }

            _queue.Writer.TryWrite(new QueuedEnvelope(type ?? "", payload, index));
        }
    }

    private void MarkOpen(int index)
    {
        lock (_open)
        {
            if (_open[index])
            {
                return;
            }

            _open[index] = true;
        }

        _status.ConnectionOpened();
        _logger.LogInformation("Slack listener connection {Index} is open", index);
    }

    private void LearnAppId(JsonObject hello)
    {
        var appId = hello["connection_info"] is JsonObject info ? Text(info, "app_id") : null;
        if (string.IsNullOrWhiteSpace(appId))
        {
            return;
        }

        var known = AppId;
        if (known is null)
        {
            Volatile.Write(ref _appId, appId);
            if (TeamId is not null)
            {
                _status.IdsLearned();
            }

            return;
        }

        if (!string.Equals(known, appId, StringComparison.Ordinal))
        {
            _logger.LogWarning("Slack listener: a connection's hello named a different app id than the first; the first is kept and payloads of the other are dropped");
        }
    }

    private async Task ConsumeAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var item in _queue.Reader.ReadAllAsync(cancellationToken))
            {
                if (item.Mention is not null)
                {
                    await HandleMentionAsync(item, item.Mention, cancellationToken);
                    continue;
                }

                var verdict = SlackEnvelopeFilter.Judge(item.Type, item.Payload, TeamId, AppId, ChannelOwned, out var inboundEvent, out var interaction);
                if (verdict == SlackEnvelopeVerdict.DropChannel && await RefreshStoreChannelsAsync(cancellationToken))
                {
                    verdict = SlackEnvelopeFilter.Judge(item.Type, item.Payload, TeamId, AppId, ChannelOwned, out inboundEvent, out interaction);
                }

                if (verdict == SlackEnvelopeVerdict.Accept && inboundEvent is not null && _dedupe.Seen(SlackEventDedupe.KeyOf(inboundEvent)))
                {
                    verdict = SlackEnvelopeVerdict.DropDuplicate;
                }

                if (verdict != SlackEnvelopeVerdict.Accept)
                {
                    var name = SlackEnvelopeFilter.Name(verdict);
                    _status.Dropped(name);
                    LogDrop(verdict, name, item.Connection);
                    continue;
                }

                _status.Dispatched();
                try
                {
                    if (inboundEvent is not null)
                    {
                        /* The bot's own user id rides with the event (#7659), so the mention handler can tell this bot's token from any other. */
                        inboundEvent = inboundEvent with { BotUserId = BotUserId };
                        if (SlackMentionHandler.IsMention(inboundEvent.EventType, Text(inboundEvent.Event, "text"), inboundEvent.BotUserId))
                        {
                            await HandleMentionAsync(item, inboundEvent, cancellationToken);
                        }
                        else
                        {
                            await _handlers.HandleEventAsync(inboundEvent, cancellationToken);
                        }
                    }
                    else if (interaction is not null)
                    {
                        await _handlers.HandleInteractiveAsync(interaction, cancellationToken);
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Slack listener: a handler failed; the payload is dropped");
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Stopped. */
        }
    }

    /* One try of a mention. The wait for the next one is not awaited here, and the mention comes back through the queue, so two mentions of one
       thread never run at the same time and open two requests. */
    private async Task HandleMentionAsync(QueuedEnvelope item, SlackInboundEvent mention, CancellationToken cancellationToken)
    {
        try
        {
            await _handlers.HandleEventAsync(mention, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (IsStoreAway(ex) && item.Retries < MentionRetryWaits.Count)
        {
            var wait = MentionRetryWaits[item.Retries];
            _logger.LogWarning(ex, "Slack listener: the store could not be reached for a mention; it is handled again in {Wait}", wait);
            _ = QueueAgainAsync(item with { Mention = mention, Retries = item.Retries + 1 }, wait, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Slack listener: a mention failed after {Retries} more tries; it is dropped", item.Retries);
            if (IsStoreAway(ex))
            {
                await TellMentionLostAsync(mention, cancellationToken);
            }
        }
    }

    private async Task TellMentionLostAsync(SlackInboundEvent mention, CancellationToken cancellationToken)
    {
        if (_lostMentions.Seen(mention.Channel + "|" + mention.Ts))
        {
            return;
        }

        try
        {
            await _handlers.HandleLostMentionAsync(mention, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            _logger.LogError(ex, "Slack listener: the answer to a dropped mention could not be sent");
        }
    }

    private async Task QueueAgainAsync(QueuedEnvelope item, TimeSpan wait, CancellationToken cancellationToken)
    {
        try
        {
            await _delay(wait, cancellationToken);
            _queue.Writer.TryWrite(item);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Stopped. */
        }
    }

    /* 57P03 is a store that is starting or shutting down: it answers, but takes no connection. */
    private static bool IsStoreAway(Exception exception) =>
        PostgresTransportFault.IsTransportFault(exception) || PostgresTransportFault.IsConnectionGone(exception)
        || exception is PostgresException { SqlState: PostgresErrorCodes.CannotConnectNow };

    private void LogDrop(SlackEnvelopeVerdict verdict, string name, int connection)
    {
        if (verdict == SlackEnvelopeVerdict.DropChannel)
        {
            NoteUnownedChannel();
        }

        if (verdict is SlackEnvelopeVerdict.DropTeam or SlackEnvelopeVerdict.DropApp or SlackEnvelopeVerdict.DropUserTeam)
        {
            bool first;
            lock (_warnLock)
            {
                first = _warnedDrops.Add(name);
            }

            if (first)
            {
                _logger.LogWarning("Slack listener dropped a payload on connection {Index} by the {Filter} filter; later drops of this kind log at Debug", connection, name);
                return;
            }
        }

        _logger.LogDebug("Slack listener dropped a payload on connection {Index} by the {Filter} filter", connection, name);
    }

    /// <summary>One Information line per <see cref="UnownedChannelWarningWindow"/> when events arrive for channels no route of this store owns,
    /// with the count since the last line. Expected in the shared setup: the bot is a member of every posting store's channel and the app
    /// subscribes to messages, so people's replies there reach this listener and are dropped. The line also names the one case that is a
    /// problem, another store with this app's app-level token set. The window is measured on the injected clock, so a test pins it.</summary>
    private void NoteUnownedChannel()
    {
        long count;
        lock (_warnLock)
        {
            _unownedSinceWarning++;
            var now = _now();
            if (_lastUnownedWarningUtc is DateTime last && now - last < UnownedChannelWarningWindow)
            {
                return;
            }

            count = _unownedSinceWarning;
            _unownedSinceWarning = 0;
            _lastUnownedWarningUtc = now;
        }

        _logger.LogInformation(
            "Slack listener dropped {Count} event(s) from channels no route of this store owns. This is expected when other stores share the app only to post: the bot is in their channels and the app subscribes to messages there. But if another store also has this app's app-level token set, the two lose each other's button presses and mentions, and each listening store needs its own Slack app. The next line of this kind comes after {Window}",
            count, UnownedChannelWarningWindow);
    }

    private bool ChannelOwned(string channel) => _storeChannels.Contains(channel) || RouteChannels().Contains(channel);

    private HashSet<string> RouteChannels()
    {
        try
        {
            return (_routes() ?? []).Select(r => (r.SlackBotChannel ?? "").Trim()).ToHashSet(StringComparer.Ordinal);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Slack listener could not read the routes; no channel is treated as a route's");
            return new HashSet<string>(StringComparer.Ordinal);
        }
    }

    /// <summary>Reads the store's channels when the last read is <see cref="StoreChannelsRefresh"/> old, or when the routes' channels changed
    /// since then: a thread posted after that read can be in the channel a route just left. True when a read succeeded. A failed read counts
    /// as one and keeps the old set.</summary>
    private async Task<bool> RefreshStoreChannelsAsync(CancellationToken cancellationToken)
    {
        var routeChannels = RouteChannels();
        var now = _now();
        if (_readStoreChannels is null
            || (_routeChannelsAtRead is not null && _routeChannelsAtRead.SetEquals(routeChannels) && now - _storeChannelsReadUtc < StoreChannelsRefresh))
        {
            return false;
        }

        _routeChannelsAtRead = routeChannels;
        _storeChannelsReadUtc = now;
        try
        {
            _storeChannels = new HashSet<string>(await _readStoreChannels(cancellationToken), StringComparer.Ordinal);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Slack listener could not read the channels of this store's threads and cards; the last known ones stay");
            return false;
        }
    }

    private static async Task CloseQuietlyAsync(ISlackSocket socket)
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await socket.CloseAsync(timeout.Token);
        }
        catch (Exception)
        {
            /* The socket is disposed next either way. */
        }
    }

    private static string? Text(JsonObject node, string name) =>
        node[name] is JsonValue value && value.TryGetValue<string>(out var text) ? text : null;
}
