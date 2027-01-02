using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// Resolves a user-provided server name to a server_id for data queries.
/// Supports partial matching, case-insensitive, against ServerName and DisplayName.
/// </summary>
internal static class ServerResolver
{
    /// <summary>
    /// What a read tool's server name comes to over the enabled servers: the one server it names, or a refusal.
    /// The name goes through <see cref="MatchCandidates"/>, so an ambiguous name is refused with the candidates listed. Azure SQL Database
    /// databases on one host share a host name, so it alone cannot pick one. A candidate's <c>server</c> value (storage name) selects exactly that one.
    /// </summary>
    internal static ((int ServerId, string ServerName, string DisplayName) resolved, string? error) ResolveIn(
        IReadOnlyList<ServerConnection> servers,
        string? serverName)
    {
        if (string.IsNullOrWhiteSpace(serverName))
        {
            /* No name: the only server there is, or nothing to pick from. */
            if (servers.Count == 1)
            {
                var s = servers[0];
                var storageName = RemoteCollectorService.GetServerNameForStorage(s);
                return ((RemoteCollectorService.GetDeterministicHashCode(storageName), storageName, AnswerNameOf(servers, s, storageName)), null);
            }

            return (default, Miss(servers, serverName));
        }

        var match = MatchCandidates(servers, serverName, storageNameIgnoresCase: true);

        if (match.Candidates.Count == 1)
        {
            var only = match.Candidates[0];
            return ((only.ServerId, only.ServerName, AnswerNameOf(servers, servers.FirstOrDefault(x => RemoteCollectorService.GetServerNameForStorage(x) == only.ServerName), only.ServerName)), null);
        }

        if (match.Candidates.Count == 0)
        {
            return (default, Miss(servers, serverName));
        }

        return (default, McpHelpers.Refusal(
            "server_name",
            $"'{serverName.Trim()}' matches {match.Candidates.Count} monitored servers" +
            (match.MatchedBy == "exact" ? " (several registrations share that name)" : " (as part of their names)") +
            ". Pass one server's full name from this list:\n" + ListCandidates(match.Candidates)));
    }

    /// <summary>
    /// The name an answer shows for a server (#6179): its display name when a read with that name reaches this same server (<see cref="MatchCandidates"/> decides), otherwise its
    /// storage name (<c>host:database</c> for Azure SQL Database). The storage name is the one value that picks one registration when
    /// passed back as <c>server_name</c>. Mirrors Darling's <c>DarlingServerResolver.AnswerNameOf</c>.
    /// </summary>
    internal static string AnswerNameOf(IReadOnlyList<ServerConnection> servers, ServerConnection? server, string storageName)
    {
        var display = server?.DisplayName;
        if (string.IsNullOrWhiteSpace(display))
        {
            return storageName;
        }

        var match = MatchCandidates(servers, display, storageNameIgnoresCase: true);
        return match.Candidates.Count == 1 && match.Candidates[0].ServerName == storageName ? display : storageName;
    }

    /// <summary>
    /// The one list entry a resolved storage name picks, or the refusal to return (#9640). Two entries can share a storage name
    /// (a pair saved before #4789) or one <c>Id</c>, and the credential, schedule and collection state key on that, so a duplicate refuses the call.
    /// </summary>
    internal static (ServerConnection? Server, string? Error) PickByStorageName(IReadOnlyList<ServerConnection> servers, string storageName)
    {
        var named = servers.Where(s => RemoteCollectorService.GetServerNameForStorage(s) == storageName).ToList();
        if (named.Count == 0)
        {
            return (null, McpHelpers.Refusal("server_name", $"'{storageName}' is no longer in the server list. Nothing was changed."));
        }

        var picked = named[0];
        var sharesName = named.Count > 1;
        if (!sharesName && servers.Count(s => string.Equals(s.Id, picked.Id, StringComparison.Ordinal)) <= 1)
        {
            return (picked, null);
        }

        var what = sharesName ? "more than one entry in the server list holds the storage name" : "another entry in the server list shares the id of";
        return (null, McpHelpers.Refusal(
            "server_name",
            $"Nothing was changed: {what} '{storageName}', so Lite cannot tell which one this call means. " +
            "The duplicate entries must be fixed in the Lite window (Manage Servers) first."));
    }

    private static string Miss(IReadOnlyList<ServerConnection> servers, string? serverName) =>
        McpHelpers.Refusal("server_name", MissSentence(servers, serverName));

    /// <summary>The miss sentence (#7077): it names the server name the caller sent, or says a name is needed, then lists the servers.
    /// Mirrors Darling's <c>DarlingServerResolver.MissSentence</c>, minus the peer disclosure Lite does not have.</summary>
    internal static string MissSentence(IReadOnlyList<ServerConnection> servers, string? serverName) =>
        $"{McpHelpers.ServerMissOpening(serverName, servers.Count)} Available servers:\n{ListAvailableServers(servers)}";

    private static string ListCandidates(IReadOnlyList<ServerCandidate> candidates) =>
        string.Join("\n", candidates.Select(c =>
            string.IsNullOrEmpty(c.DisplayName) || c.DisplayName == c.ServerName
                ? $"{c.ServerName} [{c.Kind}]"
                : $"{c.ServerName} [{c.Kind}] ({c.DisplayName})"));

    /// <summary>
    /// Resolves a server name, or returns an error listing the servers (bail on <c>error</c> first: <c>resolved</c> is then
    /// meaningless). The miss is the <c>invalid</c> envelope (<see cref="McpHelpers.Refusal"/>, #3739), byte for byte
    /// Darling's. Read the sentence back through <see cref="McpHelpers.ErrorMessageOf"/>.
    /// </summary>
    public static ((int ServerId, string ServerName, string DisplayName) resolved, string? error) ResolveOrError(
        ServerManager serverManager,
        string? serverName)
    {
        var answer = ResolveIn(serverManager.GetEnabledServers(), serverName);
        if (answer.error is null)
        {
            /* #14514: the offline step asks which server the call resolved. */
            StoreReadScope.NoteServer(answer.resolved.ServerId);
        }

        return answer;
    }

    /// <summary>
    /// One server a name answers to, for a write that must not guess which one the caller meant (#4734).
    /// <paramref name="ServerName"/> is the storage name (<see cref="RemoteCollectorService.GetServerNameForStorage"/>), which
    /// <paramref name="ServerId"/> is hashed from and which a caller can pass back to pick this registration.
    /// <paramref name="Kind"/> is plain, read-only or per-database (<see cref="PerformanceMonitor.Common.ServerIdHelper.DescribeKind"/>).
    /// </summary>
    internal sealed record ServerCandidate(int ServerId, string ServerName, string DisplayName, string Kind);

    /// <summary>
    /// What <see cref="MatchCandidates"/> found: every server the name answers to, and the rule that found them
    /// (<c>exact</c>, <c>partial</c>, or <c>none</c> when there are no candidates).
    /// </summary>
    internal sealed record CandidateMatch(IReadOnlyList<ServerCandidate> Candidates, string MatchedBy);

    /// <summary>
    /// Every enabled server a name answers to, by Darling's <c>mute_analysis_finding</c> rule (#4734). Tiers, first hit wins:
    /// the one registration whose storage name equals it (case-sensitive), then every exact match (any case) on server, display
    /// or storage name, then every partial match on server or display name. Only the read tools pass
    /// <paramref name="storageNameIgnoresCase"/>.
    /// <para>The first tier exists because a plain registration's storage name is the machine name its read-only and
    /// per-database siblings share as <c>ServerName</c>. Entries sharing a storage name hash to one server_id and count once.
    /// A null or blank name has no candidates.</para>
    /// </summary>
    internal static CandidateMatch MatchCandidates(
        IReadOnlyList<ServerConnection> servers, string? serverName, bool storageNameIgnoresCase = false)
    {
        var name = (serverName ?? string.Empty).Trim();
        if (name.Length == 0)
        {
            return new CandidateMatch(Array.Empty<ServerCandidate>(), "none");
        }

        /* The storage name is the one key that is unique, so a single match on it picks that registration: exact case
           first (a candidate's own `server` value picks it even beside a registration whose name differs only in
           case), then, for a read only, ignoring case. Anything other than one match falls through to the tiers
           below. */
        var comparisons = storageNameIgnoresCase
            ? new[] { StringComparison.Ordinal, StringComparison.OrdinalIgnoreCase }
            : new[] { StringComparison.Ordinal };
        foreach (var comparison in comparisons)
        {
            var byStorageName = DistinctByStorageName(servers.Where(s =>
                string.Equals(RemoteCollectorService.GetServerNameForStorage(s), name, comparison)));
            if (byStorageName.Count == 1)
            {
                return new CandidateMatch(byStorageName, "exact");
            }
        }

        var exact = DistinctByStorageName(servers.Where(s =>
            string.Equals(s.ServerName, name, StringComparison.OrdinalIgnoreCase) ||
            string.Equals(s.DisplayName, name, StringComparison.OrdinalIgnoreCase) ||
            string.Equals(RemoteCollectorService.GetServerNameForStorage(s), name, StringComparison.OrdinalIgnoreCase)));

        if (exact.Count > 0)
        {
            return new CandidateMatch(exact, "exact");
        }

        var partial = DistinctByStorageName(servers.Where(s =>
            s.ServerName.Contains(name, StringComparison.OrdinalIgnoreCase) ||
            (s.DisplayName?.Contains(name, StringComparison.OrdinalIgnoreCase) ?? false)));

        return new CandidateMatch(partial, partial.Count == 0 ? "none" : "partial");
    }

    /// <summary>The word before a server's id in a name that picks a server by its id, as in <c>id:42</c> (#9693).</summary>
    internal const string ServerIdNamePrefix = "id:";

    /// <summary>
    /// The registrations a name answers to for <c>edit_server</c> (#9693), by the rule of Darling's <c>ResolveForEdit</c>:
    /// display, host or storage name (any case), or <c>id:&lt;server_id&gt;</c> (always one). Two or more are all returned as
    /// <c>exact</c> and the caller refuses, because an edit can change where a saved password is sent, so unlike
    /// <see cref="MatchCandidates"/> a storage name does not win. No match falls back to part of a host or display name,
    /// except the id form.
    /// </summary>
    internal static CandidateMatch MatchForEdit(IReadOnlyList<ServerConnection> servers, string? serverName)
    {
        var name = (serverName ?? string.Empty).Trim();
        if (name.Length == 0)
        {
            return new CandidateMatch(Array.Empty<ServerCandidate>(), "none");
        }

        int? id = name.StartsWith(ServerIdNamePrefix, StringComparison.OrdinalIgnoreCase)
            && int.TryParse(name.AsSpan(ServerIdNamePrefix.Length), System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : null;
        var exact = DistinctByStorageName(servers.Where(s =>
        {
            var storageName = RemoteCollectorService.GetServerNameForStorage(s);
            return RemoteCollectorService.GetDeterministicHashCode(storageName) == id
                || string.Equals(s.ServerName, name, StringComparison.OrdinalIgnoreCase)
                || string.Equals(s.DisplayName, name, StringComparison.OrdinalIgnoreCase)
                || string.Equals(storageName, name, StringComparison.OrdinalIgnoreCase);
        }));
        if (exact.Count > 0)
        {
            return new CandidateMatch(exact, "exact");
        }

        if (id is not null)
        {
            return new CandidateMatch(Array.Empty<ServerCandidate>(), "none");
        }

        var partial = DistinctByStorageName(servers.Where(s =>
            s.ServerName.Contains(name, StringComparison.OrdinalIgnoreCase) ||
            (s.DisplayName?.Contains(name, StringComparison.OrdinalIgnoreCase) ?? false)));
        return new CandidateMatch(partial, partial.Count == 0 ? "none" : "partial");
    }

    /// <summary>One candidate per distinct storage name, in the order the enabled-server list holds them.</summary>
    private static List<ServerCandidate> DistinctByStorageName(IEnumerable<ServerConnection> matches)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var candidates = new List<ServerCandidate>();
        foreach (var server in matches)
        {
            var storageName = RemoteCollectorService.GetServerNameForStorage(server);
            if (seen.Add(storageName))
            {
                candidates.Add(new ServerCandidate(
                    RemoteCollectorService.GetDeterministicHashCode(storageName),
                    storageName,
                    server.DisplayName,
                    PerformanceMonitor.Common.ServerIdHelper.DescribeKind(server.DatabaseName, server.ReadOnlyIntent)));
            }
        }

        return candidates;
    }

    /// <summary>
    /// When the enabled server with storage identity <paramref name="serverId"/> was added (<see cref="Models.ServerConnection.RegisteredAtUtc"/>),
    /// or null when none matches (#3967). The summary read needs it so its band agrees with the Overview card.
    /// </summary>
    internal static DateTime? RegisteredAtUtc(ServerManager serverManager, int serverId) =>
        serverManager.GetEnabledServers()
            .Where(s => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == serverId)
            .Select(s => (DateTime?)s.RegisteredAtUtc)
            .FirstOrDefault();

    /// <summary>
    /// #7167: the display name of the enabled server whose storage identity is <paramref name="serverId"/> (its server name when it has none),
    /// or null when none matches. It is how the offline answer names the server, as Darling's does.
    /// </summary>
    internal static string? DisplayNameByStorageId(ServerManager serverManager, int serverId) =>
        serverManager.GetEnabledServers()
            .Where(s => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == serverId)
            .Select(s => string.IsNullOrEmpty(s.DisplayName) ? s.ServerName : s.DisplayName)
            .FirstOrDefault();

    /// <summary>
    /// #7167: sets the lookups an empty or offline answer reads off a <see cref="LocalDataService"/>: when each server was added, its name and its engine.
    /// Every service an MCP empty-answer path builds calls this, so a read answers the same on any of them.
    /// </summary>
    internal static void WireOfflineLookups(LocalDataService dataService, ServerManager serverManager)
    {
        dataService.RegisteredAtUtcLookup = serverId => RegisteredAtUtc(serverManager, serverId);
        dataService.EngineGatedLookup = (serverId, collector) => McpEngineCapability.IsEngineGated(serverManager, serverId, collector);
        dataService.LiveEngineEditionLookup = serverId => McpEngineCapability.LiveEngineEditionOf(serverManager, serverId);
        dataService.ServerDisplayNameLookup = serverId => DisplayNameByStorageId(serverManager, serverId);
    }

    /// <summary>
    /// The listing a miss carries, over a list the caller already holds. <c>internal</c> so <c>mute_analysis_finding</c>'s
    /// <c>not_found</c> answer (#4734) uses the same words without a second registry read.
    /// </summary>
    internal static string ListAvailableServers(IReadOnlyList<ServerConnection> servers)
    {
        if (servers.Count == 0)
        {
            return "No servers are configured.";
        }

        var lines = servers.Select(s =>
        {
            var roTag = s.ReadOnlyIntent ? " [Read-Only]" : "";
            return string.IsNullOrEmpty(s.DisplayName) || s.DisplayName == s.ServerName
                ? $"{s.ServerName}{roTag}"
                : $"{s.DisplayName} ({s.ServerName}){roTag}";
        });

        return string.Join("\n", lines);
    }
}
