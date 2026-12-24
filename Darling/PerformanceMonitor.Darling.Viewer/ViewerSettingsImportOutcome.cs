/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What one Import Settings run did, and the closing message that reports it (#12973).</summary>
internal sealed record ViewerSettingsImportOutcome
{
    public int Imported { get; init; }
    public int Skipped { get; init; }
    public int Refused { get; init; }
    public int ProfilesImported { get; init; }
    public int ProfilesSkipped { get; init; }
    public int ProfilesRefused { get; init; }

    /// <summary>Why no credential profile was imported, or null when viewer-profiles.json was read or is absent.</summary>
    public string? ProfilesProblem { get; init; }

    /// <summary>Servers that name a credential profile this viewer does not have.</summary>
    public int ServersMissingProfile { get; init; }
    public ViewerServerImportResult Store { get; init; }

    /// <summary>Why adding the servers to the monitored store stopped, or null when it ran to its end.</summary>
    public string? StoreProblem { get; init; }
    public int Copied { get; init; }
    public IReadOnlyList<string> NotCopied { get; init; } = [];

    /// <summary>True when something was refused or failed, so the message is a warning.</summary>
    public bool HasProblems => Refused > 0 || ProfilesRefused > 0 || ProfilesProblem is not null || ServersMissingProfile > 0
        || Store.Collided > 0 || Store.Refused > 0 || StoreProblem is not null || NotCopied.Count > 0;

    /// <summary>What was imported, what was there already, and what was refused or failed, each on its own line.</summary>
    public string ClosingMessage()
    {
        var message = $"Imported {CountText.Plural(Imported, "server definition")}.";
        if (Skipped > 0)
        {
            message += $"\nSkipped {CountText.Plural(Skipped, "already-configured server")}.";
        }
        if (Refused > 0)
        {
            message += $"\n{Refused} not imported: the host is not allowed, or the entry has no server name (see the viewer log).";
        }
        if (ProfilesImported > 0)
        {
            message += $"\nImported {CountText.Plural(ProfilesImported, "credential profile")}.";
        }
        if (ProfilesSkipped > 0)
        {
            message += $"\nSkipped {CountText.Plural(ProfilesSkipped, "credential profile")} (same id or name already here).";
        }
        if (ProfilesRefused > 0)
        {
            message += $"\n{CountText.Plural(ProfilesRefused, "credential profile")} not imported: the sign-in type is not allowed, or the entry is incomplete (see the viewer log).";
        }
        if (ProfilesProblem is not null)
        {
            message += $"\nNo credential profile was imported: viewer-profiles.json could not be imported ({ProfilesProblem}).";
        }
        if (ServersMissingProfile > 0)
        {
            message += $"\n{CountText.Plural(ServersMissingProfile, "server")} here {(ServersMissingProfile == 1 ? "names" : "name")} a credential profile that is missing. Choose another in Manage Servers.";
        }
        if (Store.Imported > 0)
        {
            message += $"\nAdded {Store.Imported} to the monitored store (the service will collect them on its next reload).";
        }
        if (Store.Collided > 0)
        {
            message += $"\n{Store.Collided} not added to the monitored store: the id matches a different server already there (see the viewer log).";
        }
        if (Store.Refused > 0)
        {
            message += $"\n{Store.Refused} not added to the monitored store: the host is a named pipe, admin or path-style one, or a name, host, database or login holds a control character, which is not accepted (see the viewer log).";
        }
        if (StoreProblem is not null)
        {
            message += $"\nNot every server could be added to the monitored store: {StoreProblem}";
        }
        if (Copied > 0)
        {
            message += $"\nCopied {CountText.Plural(Copied, "settings file")}. Restart the viewer to apply {(Copied == 1 ? "it" : "them")}.";
        }
        if (NotCopied.Count > 0)
        {
            message += $"\nNot copied: {string.Join(", ", NotCopied)} (see the viewer log).";
        }

        return message + "\n\nServer credentials are NOT importable (they live only in Windows Credential Manager, "
            + "per user). Re-enter any SQL/service-principal secret in Manage Servers.";
    }
}
