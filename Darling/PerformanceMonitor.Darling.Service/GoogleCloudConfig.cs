/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.IO;
using System.Text.Json.Serialization;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The <c>googleCloud</c> block of darling.json (#13213): the credential the service reads Google Cloud Monitoring and the operations of
/// Cloud SQL and AlloyDB with, and the projects it may read. File-only, read at start. The default is Google's application default
/// credentials and no project, which allows no resource name from the web or MCP.
/// </summary>
public sealed class GoogleCloudConfig
{
    /// <summary>The refusal for a key written into the file.</summary>
    public const string CredentialFilePathMessage =
        "googleCloud.credentialFile must be the full path of a Google credential file. A key written into darling.json is refused.";

    /// <summary>The full path of a service account key or a workload identity file. Null uses Google's application default credentials:
    /// <c>GOOGLE_APPLICATION_CREDENTIALS</c>, then the service account of the Google virtual machine.</summary>
    [JsonPropertyName("credentialFile")]
    public string? CredentialFile { get; set; }

    /// <summary>The project ids the web and MCP may point a server's Google resource name at. A <c>servers[]</c> entry naming a
    /// <c>googleResourceName</c> counts as listed.</summary>
    [JsonPropertyName("allowedProjects")]
    public List<string> AllowedProjects { get; set; } = new();

    /// <summary>The block's problems, empty when it is valid.</summary>
    public static IReadOnlyList<string> Validate(GoogleCloudConfig? config)
    {
        var problems = new List<string>();
        if (config is null)
        {
            return problems;
        }

        /* The text is never repeated: it could be the key. */
        if (!string.IsNullOrWhiteSpace(config.CredentialFile) && !Path.IsPathFullyQualified(config.CredentialFile.Trim()))
        {
            problems.Add(CredentialFilePathMessage);
        }

        for (var i = 0; i < (config.AllowedProjects?.Count ?? 0); i++)
        {
            if (Targets.GoogleProjectAllowlist.ValidateEntry(config.AllowedProjects![i]) is { } entryProblem)
            {
                problems.Add($"googleCloud.allowedProjects[{i}]: {entryProblem}");
            }
        }

        return problems;
    }
}
