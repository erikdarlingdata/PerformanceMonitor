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
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Resolves a user-given server name over the <c>servers</c> registry with Lite's <c>ServerResolver</c> rules: enabled only,
/// a sole server auto-selected, exact beats partial, several matches refused with candidates (an Azure host name matches
/// every one of its databases, so it must not pick the first).
/// <para>Matching is <see cref="DarlingMcpServerAdminTools.ResolveForRemoval"/>, so reads and writes see the same candidates.
/// When one server's storage name is another's display name (#6230), a read keeps the storage name winning and a state
/// change passes <see cref="NameClash.Refuse"/>.</para>
/// <para>A miss discloses declared peer stores (#2339) and is the <c>invalid</c> envelope (#3739, #7077) starting "Could not
/// resolve server.", which callers match. A registry read failure stays a bare sentence: it is not the caller's fault.</para>
/// </summary>
internal static class DarlingServerResolver
{
    private static readonly AsyncLocal<int?> WebServerId = new();
    private static readonly AsyncLocal<(int ServerId, string ServerName, string DisplayName)?> WebPinnedServer = new();
    private static readonly AsyncLocal<(IReadOnlyList<int> Ids, IReadOnlyList<int> Tags)?> WebScope = new();

    internal static IReadOnlyList<int>? WebAllowedServerIds => WebScope.Value?.Ids;
    internal static IReadOnlyList<int>? WebAllowedTagIds => WebScope.Value?.Tags;

    internal static async Task<T> ReadWebScopeAsync<T>(IReadOnlyList<int> ids, IReadOnlyList<int> tags, Func<Task<T>> read)
    {
        var previous = WebScope.Value;
        WebScope.Value = (ids, tags);
        try
        {
            return await read();
        }
        finally
        {
            WebScope.Value = previous;
        }
    }

    /// <summary>Keep every resolution in an authorized web read on the same server, and answer the exact canonical name from this row
    /// without a registry read.</summary>
    internal static async Task<T> ReadWebServerAsync<T>((int ServerId, string ServerName, string DisplayName) server, Func<Task<T>> read)
    {
        var previous = WebPinnedServer.Value;
        WebPinnedServer.Value = server;
        try
        {
            return await ReadWebServerAsync(server.ServerId, read);
        }
        finally
        {
            WebPinnedServer.Value = previous;
        }
    }

    /// <summary>Keep every resolution in an authorized web read on the same server ID.</summary>
    internal static async Task<T> ReadWebServerAsync<T>(int serverId, Func<Task<T>> read)
    {
        var previous = WebServerId.Value;
        WebServerId.Value = serverId;
        try
        {
            return await read();
        }
        finally
        {
            WebServerId.Value = previous;
        }
    }

    /// <summary>The registry-read fault sentence's fixed prefix (#4283 H2) — a constant so the web surface's
    /// <see cref="PerformanceMonitor.Darling.Service.DarlingWebEndpoints.ClassifyToolResponse"/> and the
    /// triage note/card can recognize this specific store fault and route it through <c>ServerErrorResult</c>
    /// instead of leaving it a bare 400 string, without the two sides drifting on the literal text.</summary>
    internal const string RegistryReadFaultPrefix = "Could not read the servers registry from the Postgres store: ";

    /// <summary>
    /// The registry read. A const so Darling.Tests can pin the dialect ungated ($-free: no parameters, no bare now(), no N'' literals,
    /// the DarlingAlertReadAdapter pattern). ORDER BY keeps the listing deterministic.
    /// </summary>
    public const string LoadEnabledServersSql = @"
SELECT server_id, server_name, display_name, created_date
FROM servers
WHERE is_enabled
ORDER BY server_name";

    /// <summary>
    /// Resolves a server name against the enabled registry rows, returning the resolved (server_id, storage name) or a ready-to-return error string listing the
    /// available servers, Lite's <c>ServerResolver.ResolveOrError</c> shape: <c>var (resolved, error) = await ...; if (error != null) return error;</c>.
    /// resolved is default whenever error is non-null, so bail on error first. Unlike Lite's in-memory resolution this one reads the registry, so a store failure
    /// becomes an error string and the tools' always-return-a-string contract holds instead of surfacing the MCP SDK's generic invocation error.
    /// </summary>
    #pragma warning disable CA1068 // #6230: nameClash trails the token on purpose; putting it before would shift every positional caller.
    public static async Task<((int ServerId, string ServerName, string DisplayName) resolved, string? error)> ResolveOrErrorAsync(
        NpgsqlDataSource postgres,
        string? serverName,
        CancellationToken cancellationToken = default,
        NameClash nameClash = NameClash.StoredNameWins)
    #pragma warning restore CA1068
    {
        /* An authorized web read already resolved this exact name against the registry: answer from that row instead of reading it again. */
        if (WebPinnedServer.Value is { } pinned && WebServerId.Value == pinned.ServerId && pinned.ServerName.Length > 0
            && string.Equals(serverName?.Trim(), pinned.ServerName, StringComparison.OrdinalIgnoreCase))
        {
            return (pinned, null);
        }

        var (servers, fault) = await LoadEnabledOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            return (default, fault);
        }

        var answer = ResolveOrErrorForAnswer(servers, serverName, nameClash);
        if ((WebServerId.Value is int authorizedId &&
             (answer.error is not null || answer.resolved.ServerId != authorizedId)) ||
            (WebAllowedServerIds is { } allowedIds &&
             (answer.error is not null || !allowedIds.Contains(answer.resolved.ServerId))))
        {
            return (default, McpHelpers.Refusal("server_name", "Server data is unavailable to this token."));
        }
        if (answer.error is null)
        {
            /* #5097: the slow-read record names the server a read resolved. */
            ReadScope.NoteServer(answer.resolved.ServerId, servers.Find(s => s.ServerId == answer.resolved.ServerId)?.AddedUtc, answer.resolved.DisplayName);
            DarlingWebFailureLog.NoteResolvedServer(answer.resolved.ServerName);
        }

        return answer;
    }

    /// <summary>
    /// The enabled server a web page names by id (#14262). A server outside the caller's web grant or pin answers as one that does not exist.
    /// </summary>
    internal static async Task<((int ServerId, string ServerName, string DisplayName) resolved, string? error)> ResolveIdOrErrorAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        var (servers, fault) = await LoadEnabledOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            return (default, fault);
        }

        var row = servers.Find(s => s.ServerId == serverId);
        return row is null
            || (WebServerId.Value is int pinnedId && pinnedId != serverId)
            || (WebAllowedServerIds is { } allowedIds && !allowedIds.Contains(serverId))
            ? (default, McpHelpers.Refusal("server_id", $"Could not resolve server. No monitored server has the id {serverId}."))
            : ((row.ServerId, row.ServerName, AnswerNameOf(servers, row)), null);
    }

    /// <summary>
    /// The resolution an alert or triage link takes (#12681). The product writes full names into its links, so a partial match is a miss here.
    /// A name a person types keeps <see cref="ResolveOrErrorAsync"/>, which accepts a part of one (#8741).
    /// </summary>
    internal static async Task<((int ServerId, string ServerName, string DisplayName) resolved, string? error)> ResolveLinkAsync(
        NpgsqlDataSource postgres, string linkServer, CancellationToken cancellationToken = default)
    {
        var answer = await ResolveOrErrorAsync(postgres, linkServer, cancellationToken);
        return answer.error is null && !IsFullName(linkServer, answer.resolved.ServerName, answer.resolved.DisplayName)
            ? (default, McpHelpers.Refusal("server_name", $"Could not resolve server. No monitored server is named '{linkServer.Trim()}'."))
            : answer;
    }

    /// <summary>Whether <paramref name="name"/> is the whole registry name or display name, under the exact step's case rule.</summary>
    internal static bool IsFullName(string name, string serverName, string? displayName) =>
        string.Equals(name.Trim(), serverName.Trim(), StringComparison.OrdinalIgnoreCase)
        || string.Equals(name.Trim(), displayName?.Trim(), StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The ReadOnlyIntent partner (<c>X:RO</c> or its primary, #8784) of a resolved server, by exact storage name, or null.
    /// <para><see cref="ResolveOrErrorAsync"/> cannot answer on the web, where a scoped read is pinned to its server, so the
    /// grant is checked here: a scoped reader gets the partner only when its allowed ids hold it, and a pinned read with no
    /// grant list stays put. A registry fault reads as "no partner".</para>
    /// </summary>
    internal static async Task<(int ServerId, string ServerName, string DisplayName)?> ResolvePairedServerAsync(
        NpgsqlDataSource postgres, string exactServerName, CancellationToken cancellationToken = default)
    {
        var (servers, fault) = await LoadEnabledOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            return null;
        }

        var row = servers.FirstOrDefault(s => string.Equals(s.ServerName, exactServerName, StringComparison.OrdinalIgnoreCase));
        return row is not null && PairedServerAllowed(row.ServerId, WebAllowedServerIds, WebServerId.Value)
            ? (row.ServerId, row.ServerName, AnswerNameOf(servers, row))
            : null;
    }

    /// <summary>Whether a read may also read the paired registration <paramref name="serverId"/>: inside the grant when there is one,
    /// otherwise only when the read is not pinned to a different server.</summary>
    internal static bool PairedServerAllowed(int serverId, IReadOnlyList<int>? allowedServerIds, int? pinnedServerId) =>
        allowedServerIds is not null ? allowedServerIds.Contains(serverId) : pinnedServerId is null || pinnedServerId == serverId;

    /// <summary>
    /// <see cref="ResolveOrErrorAsync"/> that also hands back the server's display name (#6130), for a read whose answer names the server. <c>ServerName</c> stays
    /// the storage name (<c>host:database:pg</c> on a PostgreSQL target), which the collectors stamp on rows and the window probes match. The answer's <c>server</c>
    /// field and sentences use <c>DisplayName</c>, as <c>list_servers</c> does. A row with no display name falls back to the storage name.
    /// </summary>
    public static Task<((int ServerId, string ServerName, string DisplayName) resolved, string? error)> ResolveOrErrorForAnswerAsync(
        NpgsqlDataSource postgres,
        string? serverName,
        CancellationToken cancellationToken = default) =>
        ResolveOrErrorAsync(postgres, serverName, cancellationToken);

    /// <summary>The pure half of <see cref="ResolveOrErrorForAnswerAsync"/>, over an already-read registry.</summary>
    internal static ((int ServerId, string ServerName, string DisplayName) resolved, string? error) ResolveOrErrorForAnswer(
        IReadOnlyList<RegisteredServer> servers, string? serverName, NameClash nameClash = NameClash.StoredNameWins)
    {
        var (resolved, error) = ResolveOrError(servers, serverName, nameClash);
        if (error != null)
        {
            return (default, error);
        }

        var row = servers.FirstOrDefault(s => s.ServerId == resolved.ServerId);
        return ((resolved.ServerId, resolved.ServerName, AnswerNameOf(servers, row)), null);
    }

    /// <summary>
    /// The name an answer shows for a server (#6179): the display name when a read with that name reaches this same server (<see cref="ServerNameMatcher"/> decides), otherwise the connection key.
    /// Two registrations can share a display name (a blank name falls back to the host, so two Azure SQL Database entries on one logical server both read as the host),
    /// and the key names exactly one of them, so a caller who passes the answer's <c>server</c> back as <c>server_name</c> reaches that server rather than the
    /// "matches N monitored servers" refusal. A row with no display name, or with the reserved fleet name as its display name, shows its key.
    /// </summary>
    internal static string AnswerNameOf(IReadOnlyList<RegisteredServer> servers, RegisteredServer? row)
    {
        if (row is null)
        {
            return string.Empty;
        }

        /* The Collection Log read takes the reserved fleet name before it looks at the registry. */
        if (string.IsNullOrWhiteSpace(row.DisplayName) || IsFleetSentinelName(row.DisplayName))
        {
            return row.ServerName;
        }

        var display = row.DisplayName!;
        var match = ServerNameMatcher.Match(servers, display, storageNameIgnoresCase: true, nameClash: NameClash.StoredNameWins);
        return match.Candidates.Count == 1 && match.Candidates[0].ServerId == row.ServerId ? display : row.ServerName;
    }

    /// <summary>
    /// The registry read behind every resolving entry point, with its failure as a sentence rather than a throw, so the tools' always-return-a-string contract
    /// holds instead of surfacing the MCP SDK's generic invocation error. It is not the <c>invalid</c> envelope or <c>FormatError</c>: it is a store fault, not
    /// the caller's request, and this seam knows no tool name for <c>hints.operation</c>. It maps to the web surface's bare-string arm.
    /// <para>Internal (#4734) so a write that reads the registry itself (<c>mute_analysis_finding</c>) reports a registry-read fault as this same sentence.</para>
    /// </summary>
    internal static async Task<(List<RegisteredServer> Servers, string? Fault)> LoadEnabledOrFaultAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        try
        {
            return (await LoadEnabledAsync(postgres, cancellationToken), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4203: an abandoned request's cancellation must reach the caller as OperationCanceledException,
               not be folded into a fault sentence here — the web handler's own catch tells the two apart to
               decide whether this is a quiet abandonment or a real registry-read failure.

               #5678: the caller's cancelled token decides it, not the type of the exception. Npgsql throws a connect
               timeout (an NpgsqlException wrapping a TimeoutException) rather than OperationCanceledException when the
               connect budget runs out before it looks at the token, so a cancelled caller on a stalled machine would
               otherwise be told the registry could not be read. */
            return FaultOrCancel(ex, cancellationToken);
        }
    }

    /// <summary>#5678: what a failed registry read becomes. A caller whose token has fired gets the cancellation, whatever type
    /// the failure had; any other caller gets the fault sentence. Its own method so the rule is tested on a hand-built exception
    /// and token, with no connection attempt whose timing the test would depend on.</summary>
    internal static (List<RegisteredServer> Servers, string? Fault) FaultOrCancel(Exception ex, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return (new List<RegisteredServer>(), $"{RegistryReadFaultPrefix}{ex.Message}");
    }

    /// <summary>
    /// The one-line disclosure appended to a miss from <see cref="ResolveOrErrorWithFleetSentinelAsync"/>. A const so a pin can assert that the read
    /// which accepts the sentinel tells a caller the name exists.
    /// </summary>
    internal const string FleetSentinelDisclosure =
        "The reserved name (fleet) is also accepted by this read: it returns the FLEET-MAINTENANCE "
        + "run-records - data_retention for the daily purge, oversized_plan_sweep for the fifteen-minute "
        + "oversized-plan backlog drain - rather than a monitored server's collector runs.";

    /// <summary>
    /// Also accepts the fleet sentinel (#3399): <c>server_id = 0</c>, <c>(fleet)</c>, which fleet maintenance writes run records
    /// under and <c>collect.servers</c> lacks. Only the collection log reads it. Exact match only, never partial or
    /// auto-selected.
    /// </summary>
    public static async Task<((int ServerId, string ServerName, string DisplayName) resolved, string? error)>
        ResolveOrErrorWithFleetSentinelAsync(
            NpgsqlDataSource postgres,
            string? serverName,
            CancellationToken cancellationToken = default)
    {
        /* BEFORE the registry read, and the order is the correctness rather than a saved round trip. The
           fallback below matches partially, so a registry row whose name merely CONTAINED the sentinel's
           would shadow it on the other ordering — and the shadowing would be silent, because a resolved
           real server is a perfectly ordinary answer. */
        if (IsFleetSentinelName(serverName))
        {
            return ((DarlingObservability.FleetServerId, DarlingObservability.FleetServerName, DarlingObservability.FleetServerName), null);
        }

        var (resolved, error) = await ResolveOrErrorAsync(postgres, serverName, cancellationToken).ConfigureAwait(false);
        if (error is null)
        {
            return (resolved, null);
        }

        /* The disclosure is appended to the SENTENCE, not to the string: since #3739 a miss is the `invalid`
           envelope, and text appended to JSON lands outside its closing brace. So the sentence is read out,
           the disclosure joined to it, and the envelope rebuilt around the whole — while a store fault, which is
           a bare sentence (see LoadEnabledOrFaultAsync), carries the disclosure as text exactly as it did before,
           so a caller who could not be answered still learns the name exists. */
        var withDisclosure = $"{McpHelpers.ErrorMessageOf(error)}{Environment.NewLine}{Environment.NewLine}{FleetSentinelDisclosure}";
        return (default, McpHelpers.IsRefusalEnvelope(error) ? McpHelpers.Refusal("server_name", withDisclosure) : withDisclosure);
    }

    /// <summary>
    /// Whether a caller named the fleet sentinel. Exact, trimmed, case-insensitive. Never the <c>Contains</c> match
    /// <see cref="ResolveOrError(IReadOnlyList{RegisteredServer}, string, DarlingPeerDirectory.Snapshot)"/> falls back to, which would make the reserved name
    /// reachable by a typo.
    /// </summary>
    internal static bool IsFleetSentinelName(string? serverName) =>
        serverName is not null
        && string.Equals(serverName.Trim(), DarlingObservability.FleetServerName, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The pure matching half: Lite's semantics over materialized registry rows, apart from the Postgres read so the rules unit-test without a live store.
    /// Reads the ambient peer declaration (#2339) for the miss message. The overload below takes it explicitly.
    /// </summary>
    internal static ((int ServerId, string ServerName) resolved, string? error) ResolveOrError(
        IReadOnlyList<RegisteredServer> servers,
        string? serverName,
        NameClash nameClash = NameClash.StoredNameWins) =>
        ResolveOrError(servers, serverName, DarlingPeerDirectory.Current, nameClash);

    /// <summary>
    /// The resolution rules over an explicit peer declaration, so peer disclosure is testable. The disclosure is appended, not
    /// substituted (#2339): a sibling store whose coverage matches is named, and the local listing stays for typos. It travels
    /// as the <c>message</c> of the <c>invalid</c> envelope (#3739, <see cref="McpHelpers.Refusal"/>).
    /// </summary>
    internal static ((int ServerId, string ServerName) resolved, string? error) ResolveOrError(
        IReadOnlyList<RegisteredServer> servers,
        string? serverName,
        DarlingPeerDirectory.Snapshot peers,
        NameClash nameClash = NameClash.StoredNameWins)
    {
        if (WebServerId.Value is not null || WebAllowedServerIds is not null)
        {
            servers = servers.Where(server =>
                (WebServerId.Value is null || server.ServerId == WebServerId.Value) &&
                (WebAllowedServerIds is null || WebAllowedServerIds.Contains(server.ServerId))).ToList();
        }

        if (string.IsNullOrWhiteSpace(serverName))
        {
            /* No name: the only server there is, or nothing to choose from. */
            return servers.Count == 1
                ? ((servers[0].ServerId, servers[0].ServerName), null)
                : (default, McpHelpers.Refusal("server_name", MissSentence(servers, serverName, peers)));
        }

        var match = ServerNameMatcher.Match(servers, serverName, storageNameIgnoresCase: true, nameClash: nameClash);

        if (match.Candidates.Count == 1)
        {
            var only = match.Candidates[0];
            return ((only.ServerId, only.ServerName), null);
        }

        if (match.Candidates.Count == 0)
        {
            return (default, McpHelpers.Refusal("server_name", MissSentence(servers, serverName, peers)));
        }

        return (default, McpHelpers.Refusal("server_name", ServerNameMatcher.AmbiguitySentence(serverName, match)));
    }

    /// <summary>
    /// The miss sentence (the local listing plus the #2339 peer disclosure when one applies) as text.
    /// <see cref="ResolveOrError(IReadOnlyList{RegisteredServer}, string, DarlingPeerDirectory.Snapshot)"/> wraps it in the <c>invalid</c> envelope, and
    /// <see cref="ResolveOrErrorWithFleetSentinelAsync"/> reads it back through <see cref="McpHelpers.ErrorMessageOf"/> to append its own disclosure.
    /// </summary>
    internal static string MissSentence(
        IReadOnlyList<RegisteredServer> servers,
        string? serverName,
        DarlingPeerDirectory.Snapshot peers)
    {
        if (WebServerId.Value is not null || WebAllowedServerIds is not null)
        {
            return "Server data is unavailable to this token.";
        }

        var message = $"{McpHelpers.ServerMissOpening(serverName, servers.Count)} Available servers:\n{ListAvailableServers(servers)}";
        var disclosure = DarlingPeerDirectory.ResolutionMissDisclosure(peers, serverName);

        return disclosure.Length == 0 ? message : $"{message}\n\n{disclosure}";
    }

    /// <summary>
    /// The server name the alert path hashes into a fingerprint (#1140, #2159): not the storage name but
    /// <c>DarlingConfig.DisplayName</c>'s, or a reader recomputing it silently finds no incident for renamed, database or
    /// read-only registrations. A blank <c>display_name</c> falls back to the storage name.
    /// <para>A display name shared by enabled registrations hashes as <c>name#server_id</c>
    /// (<see cref="PerformanceMonitor.Notifications.AlertFingerprint.ServerIdentity"/>), with <paramref name="shared"/> from
    /// <see cref="SharedNamesOf"/>, the population the worker uses.</para>
    /// </summary>
    public static string FingerprintNameOf(RegisteredServer server, IReadOnlySet<string> shared)
    {
        var name = PlainFingerprintNameOf(server);
        return PerformanceMonitor.Notifications.AlertFingerprint.ServerIdentity(
            name, server.ServerId, shared.Contains(name));
    }

    /// <summary>
    /// The shared display names over a registry read: names more than one enabled registration carries. The population is <see cref="LoadEnabledServersSql"/>,
    /// and the name is the <c>display_name</c> <c>DarlingObservability.UpsertServerAsync</c> writes from <c>Config.DisplayName</c> (blank falls back to the storage name,
    /// as in <see cref="PlainFingerprintNameOf"/>). The worker counts its registry's enabled servers and <c>SyncServerEnabledStatesAsync</c> mirrors that flag onto this
    /// table on every reload, so the two agree once a reload has run.
    /// </summary>
    public static IReadOnlySet<string> SharedNamesOf(IEnumerable<RegisteredServer> servers) =>
        PerformanceMonitor.Notifications.AlertFingerprint.SharedDisplayNames(servers.Select(PlainFingerprintNameOf));

    /// <summary>The other form of this server's dedup-key name, which the filter matches as well: the plain name
    /// when <see cref="FingerprintNameOf"/> carries the store id, else <c>name#server_id</c>.
    /// <para>The plain form is what a key from before a second registration took the same name was hashed with, so a key pasted from an older ticket still finds
    /// its incident. The suffixed form covers the populations disagreeing: the worker counts its registry and this filter counts <c>servers</c>, whose row is written
    /// at first connect. A same-named registration that has not connected makes the engine suffix its sibling while this count does not.
    /// A name no one shares has no other key the suffixed form could match, so accepting it costs nothing.</para></summary>
    public static string? LegacyFingerprintNameOf(RegisteredServer server, IReadOnlySet<string> shared)
    {
        var plain = PlainFingerprintNameOf(server);
        var used = FingerprintNameOf(server, shared);
        return string.Equals(plain, used, StringComparison.Ordinal)
            ? PerformanceMonitor.Notifications.AlertFingerprint.ServerIdentity(plain, server.ServerId, nameIsShared: true)
            : plain;
    }

    private static string PlainFingerprintNameOf(RegisteredServer server) =>
        string.IsNullOrWhiteSpace(server.DisplayName) ? server.ServerName : server.DisplayName!;

    /// <summary>
    /// Resolves a server AND the fingerprint name for it, in one registry read — the incident readers that
    /// accept a <c>dedup_key</c> need both, and reading the registry twice could disagree with itself.
    /// </summary>
    public static async Task<((int ServerId, string ServerName, string FingerprintName, string? LegacyFingerprintName, string DisplayName) resolved, string? error)>
        ResolveWithFingerprintNameAsync(NpgsqlDataSource postgres, string? serverName, CancellationToken cancellationToken = default)
    {
        var (servers, fault) = await LoadEnabledOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            return (default, fault);
        }

        var answer = ResolveWithFingerprintName(servers, serverName);
        if ((WebServerId.Value is int authorizedId &&
             (answer.error is not null || answer.resolved.ServerId != authorizedId)) ||
            (WebAllowedServerIds is { } allowedIds &&
             (answer.error is not null || !allowedIds.Contains(answer.resolved.ServerId))))
        {
            return (default, McpHelpers.Refusal("server_name", "Server data is unavailable to this token."));
        }

        if (answer.error is null)
        {
            /* #14514: the offline answer and the slow-read record both name the server from this note. */
            ReadScope.NoteServer(answer.resolved.ServerId, servers.Find(s => s.ServerId == answer.resolved.ServerId)?.AddedUtc, answer.resolved.DisplayName);
        }

        return answer;
    }

    /// <summary>The pure half of <see cref="ResolveWithFingerprintNameAsync"/>, over an already-read registry.</summary>
    internal static ((int ServerId, string ServerName, string FingerprintName, string? LegacyFingerprintName, string DisplayName) resolved, string? error)
        ResolveWithFingerprintName(IReadOnlyList<RegisteredServer> servers, string? serverName)
    {
        var (resolved, error) = ResolveOrError(servers, serverName);
        if (error != null)
        {
            return (default, error);
        }

        /* Re-find the row by the id just resolved rather than re-running the name match, so the fingerprint
           name always comes from the very row the answer names. */
        var row = servers.FirstOrDefault(s => s.ServerId == resolved.ServerId);
        var shared = SharedNamesOf(servers);
        var fingerprintName = row is null ? resolved.ServerName : FingerprintNameOf(row, shared);
        var legacyFingerprintName = row is null ? null : LegacyFingerprintNameOf(row, shared);

        return ((resolved.ServerId, resolved.ServerName, fingerprintName, legacyFingerprintName, AnswerNameOf(servers, row)), null);
    }

    /// <summary>Reads the enabled rows from the servers registry.</summary>
    internal static async Task<List<RegisteredServer>> LoadEnabledAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        var servers = new List<RegisteredServer>();

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        using var command = new NpgsqlCommand(LoadEnabledServersSql, connection);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            servers.Add(new RegisteredServer(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)));
        }

        return servers;
    }

    private static string ListAvailableServers(IReadOnlyList<RegisteredServer> servers)
    {
        if (servers.Count == 0)
        {
            /* Headless deviation from Lite's "No servers are configured.": the registry is
               populated by the worker on each server's FIRST successful connect, so an empty
               registry usually means the service just started or nothing has connected yet. */
            return "No servers are registered yet. The service registers each monitored server on its first successful connection.";
        }

        var lines = servers.Select(s =>
        {
            /* ReadOnlyIntent is encoded in the storage name (host[:database][:RO]) —
               Lite's [Read-Only] tag, derived from the registry's identity encoding. */
            var roTag = s.ServerName.EndsWith(":RO", StringComparison.Ordinal) ? " [Read-Only]" : "";
            return string.IsNullOrEmpty(s.DisplayName) || s.DisplayName == s.ServerName
                ? $"{s.ServerName}{roTag}"
                : $"{s.DisplayName} ({s.ServerName}){roTag}";
        });

        return string.Join("\n", lines);
    }
}
