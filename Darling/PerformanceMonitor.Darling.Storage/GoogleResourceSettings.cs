/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>A parsed Google resource name (#13213). <see cref="Location"/> and <see cref="Cluster"/> are null for Cloud SQL.</summary>
public sealed record GoogleResourceName(string Project, string? Location, string? Cluster, string Instance)
{
    /// <summary>True for an AlloyDB instance, false for a Cloud SQL one.</summary>
    public bool IsAlloyDb => Cluster is not null;
}

/// <summary>
/// The rules for a server's Google resource name (#13213), whose Google Cloud Monitoring metrics and operations the service reads.
/// A Google server is reached by an IP address or by a name the operator chose, so the name cannot be compared with the host as
/// <see cref="AzureResourceSettings"/> does. The project allow list is the guard, and <see cref="ValidateEngineKind"/> refuses the other service's name.
/// </summary>
public static class GoogleResourceSettings
{
    /// <summary>The longest resource name accepted, in characters.</summary>
    public const int ResourceNameMaxLength = 400;

    /// <summary>The resource name is malformed.</summary>
    public const string InvalidResourceNameMessage =
        "The Google resource name must look like projects/{project id}/instances/{instance} for Cloud SQL, or projects/{project id}/locations/{region}/clusters/{cluster}/instances/{instance} for AlloyDB.";

    /// <summary>An AlloyDB name was given for a SQL Server target.</summary>
    public const string AlloyDbNeedsPostgresMessage =
        "An AlloyDB resource name is for PostgreSQL. A SQL Server target takes projects/{project id}/instances/{instance}.";

    /// <summary>The name is of the other Google service than the server that answered.</summary>
    public const string WrongServiceMessage =
        "The Google resource name is of the other service. Cloud SQL uses projects/{project id}/instances/{instance}, and AlloyDB uses projects/{project id}/locations/{region}/clusters/{cluster}/instances/{instance}.";

    /// <summary>The project is not on the allow list.</summary>
    public const string ProjectNotAllowedMessage =
        "That Google Cloud project is not on the list of projects the service may read. Add it to googleCloud.allowedProjects in darling.json and restart the service.";

    /// <summary>No project is listed, so no name can be set from the web or MCP.</summary>
    public const string NoProjectListMessage =
        "A Google resource name cannot be set until darling.json lists the projects the service may read. Add googleCloud.allowedProjects to darling.json, then restart the service.";

    /* An older project can carry its organization's domain, such as example.com:my-project. */
    internal const string ProjectPattern = @"([a-z0-9][a-z0-9.-]{0,99}:)?[a-z][a-z0-9-]{4,28}[a-z0-9]";

    private static readonly Regex NamePattern = new(
        "^projects/(?<project>" + ProjectPattern + @")/(locations/(?<location>[a-z0-9-]{1,63})/clusters/(?<cluster>[a-z][a-z0-9-]{0,62})/)?instances/(?<instance>[a-z][a-z0-9-]{0,97})\z",
        RegexOptions.CultureInvariant | RegexOptions.ExplicitCapture, TimeSpan.FromSeconds(1));

    private static readonly Regex ProjectOnly = new("^" + ProjectPattern + @"\z", RegexOptions.CultureInvariant | RegexOptions.ExplicitCapture, TimeSpan.FromSeconds(1));

    /// <summary>Trims a value and one leading slash, and turns a blank one into null ("not set").</summary>
    public static string? Normalize(string? value)
    {
        var trimmed = value?.Trim();
        if (trimmed is { Length: > 1 } && trimmed[0] == '/')
        {
            trimmed = trimmed[1..];
        }

        return string.IsNullOrEmpty(trimmed) ? null : trimmed;
    }

    /// <summary>The parts of a valid name, or null when it is not valid or not set.</summary>
    public static GoogleResourceName? Parse(string? resourceName)
    {
        var value = Normalize(resourceName);
        if (value is null || value.Length > ResourceNameMaxLength || NamePattern.Match(value) is not { Success: true } match)
        {
            return null;
        }

        return new GoogleResourceName(
            match.Groups["project"].Value,
            match.Groups["location"].Success ? match.Groups["location"].Value : null,
            match.Groups["cluster"].Success ? match.Groups["cluster"].Value : null,
            match.Groups["instance"].Value);
    }

    /// <summary>The project of a valid name, or null.</summary>
    public static string? ProjectOf(string? resourceName) => Parse(resourceName)?.Project;

    /// <summary>True for a usable project id.</summary>
    public static bool IsProjectId(string? value) => value is not null && ProjectOnly.IsMatch(value);

    /// <summary>
    /// The first error in a name set on a target, or null when fine or not set: the name's shape, then no AlloyDB name on a SQL Server. Pass the name
    /// through <see cref="Normalize"/> first. The caller checks the project allow list.
    /// </summary>
    public static string? Validate(string? resourceName, bool isPostgres)
    {
        if (resourceName is null)
        {
            return null;
        }

        return Parse(resourceName) is not { } name ? InvalidResourceNameMessage : name.IsAlloyDb && !isPostgres ? AlloyDbNeedsPostgresMessage : null;
    }

    /// <summary>The error for a valid name of the other Google service than the connected server, or null when it fits.</summary>
    public static string? ValidateEngineKind(GoogleResourceName name, bool isAlloyDb)
    {
        ArgumentNullException.ThrowIfNull(name);
        return name.IsAlloyDb == isAlloyDb ? null : WrongServiceMessage;
    }
}
