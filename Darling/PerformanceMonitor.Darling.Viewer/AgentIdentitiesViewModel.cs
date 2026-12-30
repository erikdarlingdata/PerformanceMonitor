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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>Everything the Agent Identities tab shows (#14040).</summary>
public sealed record AgentIdentitiesRead(
    IReadOnlyList<AgentIdentityServer> Servers, AgentPermissionsRead Permissions, IReadOnlyList<AgentPermissionChangeRow> Changes, IReadOnlyList<AgentAlertRow> Alerts,
    IReadOnlyList<AgentActivityRow> Activity, AgentActivityFilter ActivityFilter)
{
    /// <summary>What the lists' Server columns show for a name two servers share (#14157).</summary>
    public SharedServerNames Names { get; } = SharedServerNames.Of(Servers.Select(static s => (s.ServerId, s.ServerName, s.Address)));

    public IReadOnlyList<AgentActivityViewRow> ActivityRows => Activity.Select(a => new AgentActivityViewRow(a, Names)).ToList();

    /// <summary>Names the picked server, or none for all servers: a mark on another server is no part of that answer (#14135).</summary>
    public static string NoMarkText(string? pickedServer) =>
        pickedServer is null ? DarlingAgentActivityReader.NoMarkText : $"No agent identity is marked on {pickedServer}.";

    /// <summary>Why the activity list has no rows (#14086). Without a mark nothing is captured.</summary>
    public string ActivityEmptyText(string? pickedServer) =>
        (Permissions.MarkCount == 0 ? NoMarkText(pickedServer) + " " : "") + DarlingAgentActivityReader.NothingStoredText(ActivityFilter, endsNow: true) + ".";

    /// <summary>Why the change list has no rows. Without a capture nothing was compared, so it is not an all-clear.</summary>
    public string ChangesEmptyText(string? pickedServer) =>
        Permissions.MarkCount == 0 ? NoMarkText(pickedServer)
        : !Permissions.Captured ? "No capture is stored yet, so changes are unknown."
        : "No grant change is recorded in the last 30 days."
            + (Permissions.IdentityCount > Permissions.Identities.Count ? " An identity with no capture yet is not covered, and only the identities shown were checked for one."
                : Permissions.Identities.Any(static i => i.CaptureTimeUtc is null) ? " An identity with no capture yet is not covered." : "");

    /// <summary>What the lists leave out, or empty when they are whole.</summary>
    public string CutText
    {
        get
        {
            var cut = new List<string>();
            if (Permissions.IdentityCount > Permissions.Identities.Count)
                cut.Add($"the first {Permissions.Identities.Count} of {Permissions.IdentityCount} identities");
            if (Permissions.Identities.Any(static i => i.GrantsTruncated))
                cut.Add("only part of the grants");
            else if (Permissions.Identities.Any(static i => i.RowsTruncated))
                cut.Add("only part of the login and user rows");
            if (Changes.Count >= ViewerDataService.AgentIdentityRows)
                cut.Add($"at most the newest {ViewerDataService.AgentIdentityRows} changes");
            if (Alerts.Count >= ViewerDataService.AgentIdentityRows)
                cut.Add($"at most the newest {ViewerDataService.AgentIdentityRows} alerts");
            if (Activity.Count >= ViewerDataService.AgentIdentityRows)
                cut.Add($"at most the newest {ViewerDataService.AgentIdentityRows} activity rows");
            return cut.Count == 0 ? "" : "Shows " + string.Join(", ", cut) + ". Pick one server to see more.";
        }
    }
}

public sealed partial class ViewerDataService
{
    internal const int AgentIdentityRows = 200;

    /// <summary>The marks with their newest captures, 30 days of changes and alerts, and 7 days of activity, for one server or all of them.</summary>
    public async Task<AgentIdentitiesRead> ReadAgentIdentitiesAsync(int? serverId, CancellationToken cancellationToken = default)
    {
        var timeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        var end = DateTime.UtcNow;
        var start = end.AddDays(-30);
        var activity = new AgentActivityFilter(serverId, end.AddHours(-DarlingAgentActivityReader.PageHoursBack), end);
        return new AgentIdentitiesRead(
            await DarlingAgentPermissionReader.ReadServersAsync(_dataSource, timeout, cancellationToken),
            await DarlingAgentPermissionReader.ReadPermissionsAsync(_dataSource, serverId, 100, 1000, timeout, cancellationToken),
            await DarlingAgentPermissionReader.ReadChangesAsync(_dataSource, serverId, null, start, end, null, AgentIdentityRows, timeout, cancellationToken),
            await DarlingAgentPermissionReader.ReadAlertsAsync(_dataSource, serverId, start, end, AgentIdentityRows, timeout, cancellationToken),
            await DarlingAgentActivityReader.ReadPageAsync(_dataSource, activity, null, AgentIdentityRows, timeout, cancellationToken), activity);
    }
}

public sealed class AgentIdentityViewRow(AgentIdentityPermissions row, SharedServerNames names)
{
    public string Server => names.LabelOf(row.ServerId, row.ServerName);
    public string Identity => row.Identity.PrincipalName;
    public long IdentityId => row.Identity.IdentityId;
    public string Kind => KindLabel(row.Identity.Kind);
    public string Scope => row.EveryServer ? "every server" : "this server";
    public string State => row.CaptureTimeUtc is null ? "No capture yet" : row.Absent ? "Not in the catalog" : "Captured";
    public DateTime? CapturedAtUtc => row.CaptureTimeUtc;
    public string CapturedDisplay => AgentGrantViewRow.Time(row.CaptureTimeUtc);
    public long? Grants => row.CaptureTimeUtc is null ? null : row.GrantCount;
    public string Administrative => string.Join(", ", row.Grants.Where(static g => g.IsAdministrative).Select(static g => g.Describe()));

    /// <summary>A carried scope still shows its earlier grants. What any other unread scope grants is unknown.</summary>
    public string Unread => string.Join(", ", row.Unread.Select(static u =>
        (u.DatabaseName.Length == 0 ? "server permissions" : u.DatabaseName) + (u.Carried ? " (earlier grants shown)" : " (never read)")));

    public string Note => row.Note ?? "";

    /// <summary>The words for a stored kind. A user without a login and a contained user are different principals.</summary>
    internal static string KindLabel(string kind) => kind switch
    {
        AgentIdentity.Login => "Login",
        AgentIdentity.UserWithoutLogin => "User without login",
        AgentIdentity.ContainedUser => "Contained user",
        _ => kind,
    };
}

public sealed class AgentGrantViewRow(AgentIdentityPermissions row, AgentGrant grant, SharedServerNames names)
{
    public string Server => names.LabelOf(row.ServerId, row.ServerName);
    public string Identity => row.Identity.PrincipalName;
    public long IdentityId => row.Identity.IdentityId;
    public string Database => grant.DatabaseName;
    public string Grant => grant.Describe();
    public string Administrative => grant.IsAdministrative ? "Yes" : "";

    internal static string Time(DateTime? utc) => utc is { } t ? ViewerTimeHelper.FormatFleetWide(t, "yyyy-MM-dd HH:mm") : "";
}

public sealed class AgentGrantChangeViewRow(AgentPermissionChangeRow row, SharedServerNames names)
{
    public DateTime SeenAtUtc => row.CaptureTimeUtc;
    public string SeenDisplay => AgentGrantViewRow.Time(row.CaptureTimeUtc);
    public DateTime? PreviousAtUtc => row.PreviousCaptureTimeUtc;
    public string PreviousDisplay => AgentGrantViewRow.Time(row.PreviousCaptureTimeUtc);
    public string Server => names.LabelOf(row.ServerId, row.ServerName);
    public string Identity => row.PrincipalName;
    public long IdentityId => row.IdentityId;
    public string Change => row.Change.Appeared ? "Appeared" : "Vanished";
    public string Grant => row.Change.Grant.Describe();
    public string Administrative => row.Change.Grant.IsAdministrative ? "Yes" : "";
}

public sealed class AgentActivityViewRow(AgentActivityRow row, SharedServerNames names)
{
    public DateTime EventAtUtc => row.EventTimeUtc;
    public string WhenDisplay => AgentGrantViewRow.Time(row.EventTimeUtc);
    public string Server => names.LabelOf(row.ServerId, row.ServerName);
    public string Identity => row.PrincipalName ?? "";
    public long IdentityId => row.IdentityId;
    public string Database => row.DatabaseName ?? "";
    public string Type => row.EventType;
    public string Application => row.ClientAppName ?? "";
    public string RequestTag => row.RequestTag ?? "";
    public double? DurationMs => row.DurationMicroseconds / 1000.0;
    public long? Rows => row.RowCount;
    public string Text => row.StatementText ?? row.ObjectName ?? "";
    public string TextLine => string.Join(' ', Text.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
}

public sealed class AgentIdentityAlertViewRow(AgentAlertRow row, SharedServerNames names)
{
    public DateTime AlertAtUtc => row.AlertTimeUtc;
    public string WhenDisplay => AgentGrantViewRow.Time(row.AlertTimeUtc);
    public string Server => names.LabelOf(row.ServerId, row.ServerName);
    public string Alert => row.MetricName;
    public string Detail => row.DetailText ?? "";
    public string Delivery => row.Muted ? "Muted" : row.Sent ? "Sent" : "Not sent";
}
