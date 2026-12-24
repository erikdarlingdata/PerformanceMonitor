/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// What Import Settings copies from a previous install's folder, as named lists a test can read.
/// <see cref="InstallIdStore.FileName"/> is never on them (#4961): two installs sharing an id would share Extended
/// Events session names and drop each other's sessions.
///
/// <para>MCP settings that loosen access are never imported: the import folder can be written by other people, and
/// a copied file must not turn the token check off or the write tools on.</para>
/// </summary>
internal static class SettingsImport
{
    /// <summary>Files copied from the previous install's <c>config</c> folder into this install's.</summary>
    internal static readonly string[] ConfigFiles = ["settings.json", "collection_schedule.json", "ignored_wait_types.json"];

    /// <summary>Files copied from the previous install's data root into this install's.</summary>
    internal static readonly string[] RootFiles = ["alert_state.json"];

    /// <summary>The <c>settings.json</c> keys that loosen the MCP server's checks. They are dropped from an imported file.</summary>
    internal static readonly string[] McpGateKeys = ["mcp_allow_tokenless_loopback", "mcp_allow_writes", "mcp_allow_server_admin", "mcp_allow_windows_auth_over_unverified_tls", "mcp_allow_investigations"];

    private const string SettingsFileName = "settings.json";

    /// <summary>
    /// Copies each listed file the previous install has and this one does not, and returns how many it copied. A
    /// file this install already has is kept as it is. A file that could not be copied is logged and named in
    /// <paramref name="failed"/> (#12973).
    /// </summary>
    internal static int CopyMissing(string oldConfigDir, string oldRootDir, string newConfigDir, string newRootDir, List<string>? failed = null) =>
        CopyEach(ConfigFiles, oldConfigDir, newConfigDir, failed) + CopyEach(RootFiles, oldRootDir, newRootDir, failed);

    private static int CopyEach(string[] fileNames, string fromDir, string toDir, List<string>? failed)
    {
        var copied = 0;
        foreach (var fileName in fileNames)
        {
            var source = Path.Combine(fromDir, fileName);
            var target = Path.Combine(toDir, fileName);

            if (File.Exists(source) && !File.Exists(target))
            {
                try
                {
                    if (fileName == SettingsFileName)
                    {
                        // Read it the way the MCP settings reader does (File.ReadAllText takes a byte-order mark or UTF-16), so a
                        // file the reader accepts is one the strip can read. A file that is not a JSON object is not copied.
                        var cleaned = WithoutMcpGateKeys(File.ReadAllText(source));
                        if (cleaned is null)
                        {
                            AppLogger.Warn("Import", "Import Settings skipped settings.json: it is not a readable JSON object.");
                            failed?.Add(fileName);
                            continue;
                        }

                        File.WriteAllText(target, cleaned);
                    }
                    else
                    {
                        File.Copy(source, target);
                    }
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    AppLogger.Warn("Import", $"Import Settings could not copy {fileName}: {ex.Message}");
                    failed?.Add(fileName);
                    continue;
                }

                copied++;
            }
        }

        return copied;
    }

    /// <summary>What one Import Settings run did, as its closing message reports it (#12973).</summary>
    internal sealed record Outcome
    {
        public int Imported { get; init; }
        public int Skipped { get; init; }
        public int Collided { get; init; }
        public int Refused { get; init; }
        public int ProfilesImported { get; init; }
        public int ProfilesSkipped { get; init; }
        public int ProfilesRefused { get; init; }

        /// <summary>Why no credential profile was imported, or null when profiles.json was read or is absent.</summary>
        public string? ProfilesProblem { get; init; }

        /// <summary>Servers that name a credential profile this install does not have.</summary>
        public int ServersMissingProfile { get; init; }
        public int SettingsCopied { get; init; }
        public IReadOnlyList<string> SettingsFailed { get; init; } = [];

        /// <summary>True when something was refused or failed, so the message is a warning.</summary>
        public bool HasProblems => Collided > 0 || Refused > 0 || ProfilesRefused > 0 || ProfilesProblem is not null
            || ServersMissingProfile > 0 || SettingsFailed.Count > 0;
    }

    /// <summary>The closing message: what was imported, what was there already, and what was refused or failed (#12973).</summary>
    internal static string ClosingMessage(Outcome o)
    {
        var message = $"Imported {CountText.Plural(o.Imported, "server connection")}.";
        if (o.Skipped > 0)
            message += $"\nSkipped {CountText.Plural(o.Skipped, "duplicate")} (already configured).";
        if (o.Collided > 0)
            message += $"\n{o.Collided} collided: not imported because the server's id matches a different server already configured (see the log).";
        if (o.Refused > 0)
            message += $"\n{o.Refused} not imported: the host, name, database or Query Store replica is not allowed, or the entry is incomplete (see the log).";
        if (o.ProfilesImported > 0)
            message += $"\nImported {CountText.Plural(o.ProfilesImported, "credential profile")}.";
        if (o.ProfilesSkipped > 0)
            message += $"\nSkipped {CountText.Plural(o.ProfilesSkipped, "credential profile")} (same id or name already here).";
        if (o.ProfilesRefused > 0)
            message += $"\n{CountText.Plural(o.ProfilesRefused, "credential profile")} not imported: the sign-in type is not allowed, or the entry is incomplete (see the log).";
        if (o.ProfilesProblem is not null)
            message += $"\nNo credential profile was imported: profiles.json could not be imported ({o.ProfilesProblem}).";
        if (o.ServersMissingProfile > 0)
            message += $"\n{CountText.Plural(o.ServersMissingProfile, "server")} here {(o.ServersMissingProfile == 1 ? "names" : "name")} a credential profile that is missing. Choose another in Manage Servers.";
        if (o.SettingsCopied > 0)
            message += $"\nCopied {CountText.Plural(o.SettingsCopied, "settings file")}.";
        if (o.SettingsFailed.Count > 0)
            message += $"\nNot copied: {string.Join(", ", o.SettingsFailed)} (see the log).";
        if (o.Imported > 0)
            message += "\n\nCredentials from the previous install are preserved.\nIf any connections fail to authenticate, re-enter the password in Manage Servers.";
        if (o.ProfilesImported > 0)
            message += "\n\nCredential profile secrets are NOT importable (they live only in Windows Credential Manager, per user).\nEdit each imported profile once in Manage Servers → Credential Profiles to re-enter its secret.";
        if (o.SettingsCopied > 0)
            message += "\n\nRestart the application to apply imported settings.";
        return message;
    }

    /// <summary>
    /// The settings file's text without the keys in <see cref="McpGateKeys"/>, or null when the text is not a JSON object. A file
    /// the MCP settings reader refuses is not worth copying, so the caller skips it.
    /// </summary>
    internal static string? WithoutMcpGateKeys(string settingsJson)
    {
        try
        {
            using var document = JsonDocument.Parse(settingsJson);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            if (!root.EnumerateObject().Any(p => McpGateKeys.Contains(p.Name)))
            {
                return settingsJson;
            }

            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(stream, new JsonWriterOptions { Indented = true }))
            {
                writer.WriteStartObject();
                foreach (var property in root.EnumerateObject().Where(p => !McpGateKeys.Contains(p.Name)))
                {
                    property.WriteTo(writer);
                }

                writer.WriteEndObject();
            }

            AppLogger.Info("Import", "Import Settings left out the MCP settings that loosen who can use the MCP server ("
                + string.Join(", ", McpGateKeys) + "); they keep this user's values.");
            return System.Text.Encoding.UTF8.GetString(stream.ToArray());
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
