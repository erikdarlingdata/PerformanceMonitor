/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/* #11725: the host command that approves an env:/file: reference a stored server row holds. */
public static partial class DarlingCliCommands
{
    /// <summary>The verb <see cref="AllowSecretRefAsync"/> handles: <c>--allow-secret-ref &lt;reference&gt;</c>.</summary>
    public static bool IsAllowSecretRefVerb(string arg) =>
        string.Equals(arg, DarlingSecretReferenceAllowList.ApproveVerb, StringComparison.OrdinalIgnoreCase);

    public static string AllowSecretRefUsageText() =>
        "Usage:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --allow-secret-ref <reference> [--config <path to darling.json>]" + Environment.NewLine +
        Environment.NewLine +
        "Approves one env:NAME or file:path reference, written exactly as a monitored server's password slot in the store holds it, so the" + Environment.NewLine +
        "service may resolve it and send the value as that server's password. The service resolves a reference held in the store only when" + Environment.NewLine +
        "darling.json declares it or it is approved here. --add-server approves a reference it stores on its own. The approved references are" + Environment.NewLine +
        "kept in a file beside the service's key files, owner-only; the file holds the reference text and never a value." + Environment.NewLine +
        Environment.NewLine +
        "Approve a reference only when you wrote it, or someone you trust to read that variable or file did. It works while the service runs;" + Environment.NewLine +
        "no restart is needed." + Environment.NewLine +
        Environment.NewLine +
        "Example:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --allow-secret-ref env:SQL01_PASSWORD";

    /// <summary>Parses the arguments after <c>--allow-secret-ref</c>: the reference, and an optional <c>--config &lt;path&gt;</c>.</summary>
    internal static bool TryParseAllowSecretRefArgs(string[] rest, out string? reference, out string? configPath, out string? errorMessage)
    {
        reference = null;
        configPath = null;
        errorMessage = null;
        for (var i = 0; i < rest.Length; i++)
        {
            if (string.Equals(rest[i], "--config", StringComparison.OrdinalIgnoreCase) && i + 1 < rest.Length && configPath is null)
            {
                configPath = rest[++i];
            }
            else if (reference is null && !ReadsAsAnOption(rest[i]))
            {
                reference = rest[i];
            }
            else
            {
                errorMessage = "--allow-secret-ref takes one reference and an optional --config <path>." + Environment.NewLine + Environment.NewLine + AllowSecretRefUsageText();
                return false;
            }
        }

        if (reference is null)
        {
            errorMessage = "--allow-secret-ref needs the reference to approve." + Environment.NewLine + Environment.NewLine + AllowSecretRefUsageText();
            return false;
        }

        if (!DarlingSecretReferenceAllowList.IsStorable(reference))
        {
            errorMessage = "That is not an env:NAME or file:path reference (one line, starting env: or file:)." + Environment.NewLine + Environment.NewLine + AllowSecretRefUsageText();
            return false;
        }

        return true;
    }

    /// <summary>Runs <c>--allow-secret-ref</c>: puts the reference on the approved list beside the service's key files. Never prints a value.</summary>
    public static int AllowSecretRef(string[] rest, TextWriter output, TextWriter error)
    {
        if (!TryParseAllowSecretRefArgs(rest, out var reference, out var configPath, out var problem))
        {
            error.WriteLine(problem);
            return 1;
        }

        string directory;
        try
        {
            directory = DarlingLogHashKeyFile.DirectoryFor(DarlingConfig.Load(configPath), DarlingConfig.ResolveConfigPath(configPath));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        return ApproveReferences(directory, [reference!], output, error);
    }

    /// <summary>Puts <paramref name="references"/> on the approved list in <paramref name="directory"/> and says so; the exit code is 0 when it is on the list.</summary>
    internal static int ApproveReferences(string directory, IEnumerable<string> references, TextWriter output, TextWriter error)
    {
        var (added, failure) = DarlingSecretReferenceAllowList.Add(directory, references, NullLogger.Instance);
        if (failure is not null)
        {
            error.WriteLine($"The reference was not approved: {failure}");
            return 1;
        }

        output.WriteLine(added > 0
            ? $"Approved {added} secret reference(s). The service uses them without a restart."
            : "That reference was already approved.");
        return 0;
    }

    /// <summary>The <c>env:</c>/<c>file:</c> references the passwords of an add-server request hold (#11725), exactly as the store will keep them.</summary>
    internal static IReadOnlyList<string> SecretReferencesIn(string? serversJson)
    {
        try
        {
            return JsonNode.Parse(serversJson ?? string.Empty) is JsonArray array
                ? array.OfType<JsonObject>()
                    .Select(o => o["password"] is JsonValue v && v.TryGetValue<string>(out var s) ? s : null)
                    .Where(DarlingSecretReferenceAllowList.IsStorable)
                    .Select(s => s!)
                    .ToList()
                : [];
        }
        catch (System.Text.Json.JsonException)
        {
            return [];
        }
    }
}
