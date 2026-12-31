/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Investigations;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// What the Agent Identities tab shows and does (#14085), without WPF. A null list is not read yet, so the tab shows it as loading and
/// never as empty.
/// </summary>
internal sealed class AgentIdentitiesViewModel(
    AgentIdentityStore store, Func<Task<List<AgentIdentityServer>>> readServers, Func<Dictionary<int, string>> readNames)
{
    internal const int MaxIdentities = 100;
    internal const int MaxGrants = 1000;
    internal const int MaxRows = 200;
    internal const string MarkedBy = "Lite window";

    /// <summary>The kinds a suggestion can be marked as. The first is the one the picker starts at.</summary>
    internal static readonly IReadOnlyList<string> MarkKinds = [AgentIdentity.Login, AgentIdentity.ContainedUser];

    internal static readonly AgentIdentityServer AllServers = new(0, "All servers");

    private readonly ReloadOrder _order = new();

    /// <summary>Raised after the lists, the picker or the status changed.</summary>
    internal event Action? Changed;

    internal IReadOnlyList<AgentIdentityServer> Servers { get; private set; } = [AllServers];

    internal AgentIdentityServer Picked { get; private set; } = AllServers;

    internal IReadOnlyList<AgentIdentityViewRow>? Identities { get; private set; }

    internal IReadOnlyList<AgentGrantViewRow>? Grants { get; private set; }

    internal IReadOnlyList<AgentGrantChangeViewRow>? Changes { get; private set; }

    internal IReadOnlyList<AgentIdentityAlertViewRow>? Alerts { get; private set; }

    internal IReadOnlyList<SuggestedLoginViewRow>? Suggestions { get; private set; }

    /// <summary>True when the last read failed and no rows are on the screen.</summary>
    internal bool Failed { get; private set; }

    internal string Status { get; private set; } = "";

    /// <summary>What the lists leave out, or empty when they are whole.</summary>
    internal string CutText { get; private set; } = "";

    internal string IdentitiesEmptyText { get; private set; } = "";

    internal string GrantsEmptyText { get; private set; } = "";

    internal string ChangesEmptyText { get; private set; } = "";

    internal const string AlertsEmptyText = "No agent identity alert in the last 30 days, not counting dismissed ones.";

    internal string SuggestionsEmptyText => ReferenceEquals(Picked, AllServers)
        ? "Pick one server to see its suggested logins."
        : "No unmarked login with an agent-like program name was sampled in the last 7 days.";

    /// <summary>Takes the rows of the last picked server off the screen first, so a read that is slow or fails leaves none under the new name.</summary>
    internal Task PickAsync(AgentIdentityServer server)
    {
        Picked = server;
        (Identities, Grants, Changes, Alerts, Suggestions) = (null, null, null, null, null);
        CutText = "";
        Status = "";
        Failed = false;
        Changed?.Invoke();
        return LoadAsync();
    }

    internal async Task LoadAsync()
    {
        var load = _order.Begin();
        var picked = Picked;
        try
        {
            var read = await Task.Run(() => ReadAsync(ReferenceEquals(picked, AllServers) ? null : picked.ServerId));
            if (!_order.IsNewest(load))
            {
                return;
            }

            /* By id, because a rename keeps the server. */
            var current = ReferenceEquals(picked, AllServers) ? AllServers : read.Servers.FirstOrDefault(s => s.ServerId == picked.ServerId);
            if (current is null)
            {
                var all = PickAsync(AllServers);
                Status = $"{NotCollected(picked.ServerName)} All servers are shown.";
                Changed?.Invoke();
                await all;
                return;
            }

            Picked = current;
            Show(read, current);
        }
        catch (Exception ex)
        {
            AppLogger.Error("AgentIdentities", $"Could not read the agent identities: {ex.Message}", ex);
            if (!_order.IsNewest(load))
            {
                return;
            }

            Failed = Identities is null;
            Status = "Could not read the agent identities: " + ex.Message;
        }

        Changed?.Invoke();
    }

    /// <summary>
    /// Marks a suggestion on the picked server as one of <see cref="MarkKinds"/> and reads the lists again. The samples hold no sid, so a
    /// contained user needs the one the operator typed.
    /// </summary>
    internal Task MarkAsync(SuggestedLoginViewRow login, string kind, string sid)
    {
        var server = Picked.ServerName;
        return WriteAsync(async () =>
        {
            byte[]? sidBytes = null;
            if (kind != AgentIdentity.Login && !AgentIdentityStore.TryParseSid(sid.Trim(), out sidBytes))
            {
                throw new ArgumentException("A contained user needs its sid from sys.database_principals, as 0x and hexadecimal digits.");
            }

            if (!(await readServers()).Any(s => s.ServerId == login.ServerId))
            {
                throw new InvalidOperationException(NotCollected(server));
            }

            await store.MarkAsync(login.ServerId, login.Login, kind, sidBytes, MarkedBy, null);
            return $"Marked {login.Login}. Its first capture is stored within the hour.";
        });
    }

    private static string NotCollected(string server) => $"{server} is removed, disabled or not covered, so Lite does not read its agent identities.";

    internal Task UnmarkAsync(AgentIdentityViewRow identity) => WriteAsync(
        async () => await store.UnmarkAsync(identity.Id)
            ? $"Unmarked {identity.Identity}."
            : $"{identity.Identity} was already unmarked.");

    /// <summary>The question before an unmark. A mark for every server is one mark, so removing it stops the captures everywhere.</summary>
    internal static string UnmarkQuestion(AgentIdentityViewRow identity) =>
        $"Unmark {identity.Identity} on {(identity.EveryServer ? "every server" : identity.Server)}? Lite stops its captures and alerts. Captures and changes already stored stay until their retention ends.";

    /// <summary>The result is shown only while the server it was for is still picked. The lists are read again either way, as a fleet mark is on every server.</summary>
    private async Task WriteAsync(Func<Task<string>> write)
    {
        var serverId = Picked.ServerId;
        string done;
        try
        {
            done = await Task.Run(write);
        }
        catch (Exception ex)
        {
            AppLogger.Error("AgentIdentities", $"Could not change the agent identity: {ex.Message}", ex);
            if (Picked.ServerId == serverId)
            {
                Status = "Nothing was changed: " + ex.Message;
                Changed?.Invoke();
            }

            return;
        }

        if (Picked.ServerId == serverId)
        {
            Status = done;
        }

        await LoadAsync();
    }

    private sealed record Read(
        IReadOnlyList<AgentIdentityServer> Servers, AgentPermissionsRead Permissions, List<AgentPermissionChangeRow> Changes, List<AgentAlertRow> Alerts,
        List<SuggestedAgentLogin> Suggestions);

    private async Task<Read> ReadAsync(int? serverId)
    {
        var end = DateTime.UtcNow;
        var start = end.AddDays(-30);
        var servers = await readServers();
        var names = readNames();
        var scope = serverId is null ? servers : servers.Where(s => s.ServerId == serverId).ToList();
        return new Read(
            servers,
            await store.ReadPermissionsAsync(scope, serverId, MaxIdentities, MaxGrants),
            await store.ReadChangesAsync(names, serverId, null, start, end, null, MaxRows + 1),
            await store.ReadAlertsAsync(names, serverId, start, end, MaxRows + 1),
            serverId is { } id ? await store.SuggestAsync(id, end.AddDays(-7)) : []);
    }

    private void Show(Read read, AgentIdentityServer picked)
    {
        Servers = [AllServers, .. read.Servers];
        var permissions = read.Permissions;
        Identities = permissions.Identities.Select(static i => new AgentIdentityViewRow(i)).ToList();
        Grants = permissions.Identities.SelectMany(static i => i.Grants.Select(g => new AgentGrantViewRow(i, g))).ToList();
        Changes = read.Changes.Take(MaxRows).Select(static c => new AgentGrantChangeViewRow(c)).ToList();
        Alerts = read.Alerts.Take(MaxRows).Select(static a => new AgentIdentityAlertViewRow(a)).ToList();
        Suggestions = read.Suggestions.Select(s => new SuggestedLoginViewRow(picked.ServerId, s)).ToList();
        if (Failed || Status.StartsWith("Could not read", StringComparison.Ordinal))
        {
            Status = "";
        }

        Failed = false;
        var cutIdentities = permissions.IdentityCount > permissions.Identities.Count;
        CutText = Cut(read, cutIdentities);
        var noMark = ReferenceEquals(picked, AllServers) ? "No agent identity is marked." : $"No agent identity is marked on {picked.ServerName}.";
        IdentitiesEmptyText = permissions.MarkCount > 0 ? "No marked identity applies to a SQL Server that Lite reads." : noMark;
        /* An identity past the cut can hold grants, so a cut list speaks only for the ones it shows. */
        GrantsEmptyText = cutIdentities ? "No grant is stored for the identities shown." : "No grant is stored.";
        ChangesEmptyText = NoChanges(permissions, cutIdentities, noMark);
    }

    /// <summary>Why the change list has no rows. Without a capture nothing was compared, so it is not an all-clear.</summary>
    private static string NoChanges(AgentPermissionsRead permissions, bool cutIdentities, string noMark) =>
        permissions.MarkCount == 0 ? noMark
        : !permissions.Captured ? "No capture is stored yet, so changes are unknown."
        : "No grant change is recorded in the last 30 days."
            + (cutIdentities ? " An identity with no capture yet is not covered, and only the identities shown were checked for one."
                : permissions.Identities.Any(static i => i.CaptureTimeUtc is null) ? " An identity with no capture yet is not covered." : "");

    private static string Cut(Read read, bool cutIdentities)
    {
        var cut = new List<string>();
        if (cutIdentities)
        {
            cut.Add($"the first {read.Permissions.Identities.Count} of {read.Permissions.IdentityCount} identities");
        }

        if (read.Permissions.Identities.Any(static i => i.GrantsTruncated))
        {
            cut.Add("only part of the grants");
        }
        else if (read.Permissions.Identities.Any(static i => i.RowsTruncated))
        {
            cut.Add("only part of the login and user rows");
        }

        if (read.Changes.Count > MaxRows)
        {
            cut.Add($"the newest {MaxRows} changes");
        }

        if (read.Alerts.Count > MaxRows)
        {
            cut.Add($"the newest {MaxRows} alerts");
        }

        return cut.Count == 0 ? "" : "Shows " + string.Join(", ", cut) + ". Pick one server to see more.";
    }
}

/// <summary>One choice of the kind picker. The picker shows <see cref="ToString"/>.</summary>
internal sealed record MarkKindChoice(string Kind)
{
    public override string ToString() => AgentIdentityViewRow.KindLabel(Kind);
}

public sealed class AgentIdentityViewRow(AgentIdentityPermissions row)
{
    internal long Id => row.Mark.Identity.IdentityId;
    internal bool EveryServer => row.Mark.ServerId is null;
    public string Server => row.ServerName;
    public string Identity => row.Mark.Identity.PrincipalName;
    public long IdentityId => row.Mark.Identity.IdentityId;
    public string Kind => KindLabel(row.Mark.Identity.Kind);
    public string Scope => EveryServer ? "every server" : "this server";
    public string State => row.CaptureTimeUtc is null ? "No capture yet" : row.Absent ? "Not in the catalog" : "Captured";
    public DateTime? CapturedAtUtc => row.CaptureTimeUtc;
    public string CapturedDisplay => Time(row.CaptureTimeUtc);
    public int? Grants => row.CaptureTimeUtc is null ? null : row.GrantCount;
    public string Administrative => string.Join(", ", row.Grants.Where(static g => g.IsAdministrative).Select(static g => g.Describe()));

    /// <summary>A carried scope still shows its earlier grants. What any other unread scope grants is unknown.</summary>
    public string Unread => string.Join(", ", row.Unread.Select(static u =>
        (u.DatabaseName.Length == 0 ? "server permissions" : u.DatabaseName) + (u.Carried ? " (earlier grants shown)" : " (never read)")));

    public string Note => row.Mark.Note ?? "";

    /// <summary>The words for a stored kind. A user without a login and a contained user are different principals.</summary>
    internal static string KindLabel(string kind) => kind switch
    {
        AgentIdentity.Login => "Login",
        AgentIdentity.UserWithoutLogin => "User without login",
        AgentIdentity.ContainedUser => "Contained user",
        _ => kind,
    };

    internal static string Time(DateTime? utc) => utc is { } t ? InvestigationPanelReader.LocalText(t) : "";
}

public sealed class AgentGrantViewRow(AgentIdentityPermissions row, AgentGrant grant)
{
    public string Server => row.ServerName;
    public string Identity => row.Mark.Identity.PrincipalName;
    public long IdentityId => row.Mark.Identity.IdentityId;
    public string Database => grant.DatabaseName;
    public string Grant => grant.Describe();
    public string Administrative => grant.IsAdministrative ? "Yes" : "";
}

public sealed class AgentGrantChangeViewRow(AgentPermissionChangeRow row)
{
    public DateTime SeenAtUtc => row.CaptureTimeUtc;
    public string SeenDisplay => AgentIdentityViewRow.Time(row.CaptureTimeUtc);
    public DateTime? PreviousAtUtc => row.PreviousCaptureTimeUtc;
    public string PreviousDisplay => AgentIdentityViewRow.Time(row.PreviousCaptureTimeUtc);
    public string Server => row.ServerName;
    public string Identity => row.PrincipalName;
    public long IdentityId => row.IdentityId;
    public string Change => row.Change.Appeared ? "Appeared" : "Vanished";
    public string Grant => row.Change.Grant.Describe();
    public string Administrative => row.Change.Grant.IsAdministrative ? "Yes" : "";
}

public sealed class AgentIdentityAlertViewRow(AgentAlertRow row)
{
    public DateTime AlertAtUtc => row.AlertTimeUtc;
    public string WhenDisplay => AgentIdentityViewRow.Time(row.AlertTimeUtc);
    public string Server => row.ServerName;
    public string Alert => row.MetricName;
    public string Detail => row.DetailText ?? "";
    public string Delivery => row.Muted ? "Muted" : row.Sent ? "Sent" : "Not sent";
}

public sealed class SuggestedLoginViewRow(int serverId, SuggestedAgentLogin login)
{
    internal int ServerId => serverId;
    public string Login => login.LoginName;
    public string Program => login.ProgramName;
    public DateTime LastSeenAtUtc => login.LastSeenUtc;
    public string LastSeenDisplay => AgentIdentityViewRow.Time(login.LastSeenUtc);
    public string Database => login.DatabaseName ?? "";
}
