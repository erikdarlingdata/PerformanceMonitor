/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// What the Settings window's Save button is entitled to say (#2433).
/// </summary>
public enum SettingsSaveOutcome
{
    /// <summary>settings.json could not be written. Nothing on the page reached disk.</summary>
    NothingWritten,

    /// <summary>The document was written, but a writer rejected some of what was typed and has already
    /// said so in its own dialog naming the values it refused.</summary>
    WrittenWithObjections,

    /// <summary>Everything reached disk and every writer was happy.</summary>
    Saved,

    /// <summary>As <see cref="Saved"/>, plus the MCP server's enablement or port changed, which the
    /// running process cannot pick up.</summary>
    SavedAndMcpNeedsRestart
}

/// <summary>
/// The rule the Settings window's toast follows, a pure function so it can be pinned without a UI thread (#2433).
/// <see cref="SettingsSaveOutcome.NothingWritten"/> outranks the validation objections: a writer that rejected a value has
/// already raised its own dialog, but the user has not been told that none of it was saved.
/// </summary>
public static class SettingsSaveReport
{
    /// <param name="documentWritten">Whether the one write of settings.json succeeded.</param>
    /// <param name="mcpChanged">Whether the MCP enablement or port changed, needing a restart.</param>
    /// <param name="alertsValid">Whether every alert box validated.</param>
    /// <param name="mcpValid">Whether the MCP port validated and could be bound.</param>
    /// <param name="webhooksValid">Whether the generic webhook configuration validated.</param>
    /// <param name="memoryLimitValid">Whether the DuckDB memory limit box was inside its range (#5457).</param>
    /// <param name="credentialsSaved">Whether every password, webhook URL and routing key reached Windows Credential Manager
    /// (#5772). Those writes bypass settings.json, so a failure is separate from <paramref name="documentWritten"/> and is
    /// reported by <see cref="CredentialFailureText"/>.</param>
    public static SettingsSaveOutcome Classify(
        bool documentWritten,
        bool mcpChanged,
        bool alertsValid,
        bool mcpValid,
        bool webhooksValid,
        bool memoryLimitValid = true,
        bool credentialsSaved = true)
    {
        if (!documentWritten)
        {
            return SettingsSaveOutcome.NothingWritten;
        }

        if (!alertsValid || !mcpValid || !webhooksValid || !memoryLimitValid || !credentialsSaved)
        {
            return SettingsSaveOutcome.WrittenWithObjections;
        }

        return mcpChanged ? SettingsSaveOutcome.SavedAndMcpNeedsRestart : SettingsSaveOutcome.Saved;
    }

    /// <summary>What the dialog says when settings.json could not be written and nothing else needs saying.</summary>
    public const string NothingWrittenText =
        "Your settings could not be written to settings.json, so nothing was saved and the "
        + "changes on this page will be gone when the window closes. The application log says why.";

    /// <summary>
    /// The one dialog text for a Save where a password, webhook URL or routing key could not be stored in Windows Credential
    /// Manager (#5772), or null when none failed. Built after the settings.json write is known, so it says the rest of the
    /// page was saved only when the document was written.
    /// </summary>
    /// <param name="documentWritten">Whether the one write of settings.json succeeded.</param>
    /// <param name="failures">One sentence per value that was not stored, each naming the value and the reason.</param>
    /// <param name="webhookValueHeld">Whether a failed value is one Lite holds in memory for this run, so the
    /// note about what Lite uses until it restarts applies.</param>
    public static string? CredentialFailureText(bool documentWritten, IReadOnlyList<string> failures, bool webhookValueHeld)
    {
        if (failures == null || failures.Count == 0)
        {
            return null;
        }

        var list = string.Join("\n\n", failures);
        var note = webhookValueHeld
            ? " Lite keeps using the value you typed until it restarts, then goes back to the value saved before, if there was one."
            : "";

        return documentWritten
            ? list + "\n\nThe rest of this page was saved." + note
            : list + "\n\n" + NothingWrittenText + note;
    }
}
