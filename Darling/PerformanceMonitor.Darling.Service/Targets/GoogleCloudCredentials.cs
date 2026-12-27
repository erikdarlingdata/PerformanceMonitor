/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// A read of Google Cloud that cannot run until an operator fixes a setting (#13213): the resource name fails its checks, its project left
/// the allow list, the credential is missing or lacks a role, or the name is of no project. The worker records it as PERMISSIONS. The
/// message never carries a token or a piece of the credential file.
/// </summary>
internal sealed class GoogleCloudPreconditionException : Exception
{
    public GoogleCloudPreconditionException(string message) : base(message)
    {
    }
}

/// <summary>A run's token or requests used up the run's time limit. The worker records ERROR and tries the collector less often while it
/// repeats. Not a <see cref="TimeoutException"/>: that type is read as a fault of the monitored server's connection.</summary>
internal sealed class GoogleCloudTimeoutException : Exception
{
    public GoogleCloudTimeoutException(string message) : base(message)
    {
    }
}

/// <summary>
/// The one credential the service reads Google Cloud with (#13213), built from the <c>googleCloud</c> block of darling.json on the first
/// read and kept, since the package caches and renews tokens inside it. A failed build is a precondition for that run, and the next run
/// tries again.
/// </summary>
internal sealed class GoogleCloudCredentials
{
    /// <summary>The scopes of the token. The Cloud SQL and AlloyDB APIs list no read-only scope, and AlloyDB lists only cloud-platform, so the
    /// roles of the service account set the limit on what the token may do.</summary>
    internal static readonly string[] Scopes =
    [
        "https://www.googleapis.com/auth/monitoring.read",
        "https://www.googleapis.com/auth/logging.read",
        "https://www.googleapis.com/auth/sqlservice.admin",
        "https://www.googleapis.com/auth/cloud-platform",
    ];

    /// <summary>The credential in use, set once by the worker from darling.json next to <see cref="GoogleProjectAllowlist.Current"/>.</summary>
    internal static GoogleCloudCredentials Current { get; set; } = new(null);

    private readonly GoogleCloudConfig? _config;
    private volatile ITokenAccess? _credential;

    public GoogleCloudCredentials(GoogleCloudConfig? config) => _config = config;

    /// <summary>The credential, built on the first call. Throws <see cref="GoogleCloudPreconditionException"/> when there is none to use.</summary>
    public async Task<ITokenAccess> GetAsync() => _credential ??= await BuildAsync(_config);

    internal static async Task<ITokenAccess> BuildAsync(GoogleCloudConfig? config)
    {
        if (!string.IsNullOrWhiteSpace(config?.CredentialFile))
        {
            return FromFile(config.CredentialFile.Trim());
        }

        try
        {
            return (await GoogleCredential.GetApplicationDefaultAsync()).CreateScoped(Scopes);
        }
        catch (Exception ex) when (ex is InvalidOperationException or IOException or UnauthorizedAccessException or JsonException)
        {
            /* The package keeps a failed search for the life of the process, so a fix needs a restart. Its text can quote a file. */
            throw new GoogleCloudPreconditionException(
                "No Google default credentials were found. Set googleCloud.credentialFile in darling.json to a credential file, or run the service "
                + "on a Google virtual machine with a service account, then restart the service.");
        }
    }

    private static GoogleCredential FromFile(string path)
    {
        try
        {
            /* The factory wants the kind of credential named, and the file names its own. Only an operator can set the path. */
            using var document = JsonDocument.Parse(File.ReadAllText(path));
            var type = document.RootElement.GetProperty("type").GetString() ?? "";
            return CredentialFactory.FromFile(path, type).CreateScoped(Scopes);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            throw new GoogleCloudPreconditionException("The file that googleCloud.credentialFile names does not exist.");
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            /* Only the type is carried: a parser's text can quote the key. */
            throw new GoogleCloudPreconditionException(
                $"The file that googleCloud.credentialFile names could not be read as a Google credential ({ex.GetType().Name}).");
        }
    }
}
