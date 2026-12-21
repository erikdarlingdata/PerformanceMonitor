/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Whether a server's remediation credential can drive the targeted plan-cache eviction, and the named reason when it cannot (#2138
/// phase 1).
/// <para>Two facts, kept separate because an operator fixes them differently: the engine has the statement or not (no grant
/// changes that), and the credential holds <c>ALTER SERVER STATE</c> or not.</para>
/// <para>Neither is predicted from a per-platform table, which would claim a managed service's grant set and go stale.
/// <see cref="StatementSupported"/> comes from the engine edition the registration upsert stamps, and
/// <see cref="CredentialHoldsAlterServerState"/> from a read-only <c>has_perms_by_name</c> probe run as the remediation credential.</para>
/// </summary>
/// <param name="StatementSupported">The engine edition has <c>DBCC FREEPROCCACHE</c> at all.</param>
/// <param name="CredentialHoldsAlterServerState">The probe said this credential may run it. Null means the probe has not run,
/// which is distinct from false.</param>
public sealed record EvictCapability(bool StatementSupported, bool? CredentialHoldsAlterServerState)
{
    /// <summary>Nothing known yet — the shape before any probe has run.</summary>
    public static EvictCapability Unprobed { get; } = new(true, null);
}

/// <summary>
/// The named reasons evict-first is unavailable. Consumer-API strings like the alert fact names and
/// <see cref="ForcePlanBotPolicy"/>'s reasons: add new ones freely, never redefine an existing one.
/// </summary>
public static class EvictDegradeReasons
{
    /// <summary><c>DBCC FREEPROCCACHE</c> is not a statement this engine edition has (Azure SQL Database).
    /// Not a permission problem and no grant fixes it.</summary>
    public const string UnsupportedOnPlatform = "evict_unsupported_on_platform";

    /// <summary>The remediation credential lacks <c>ALTER SERVER STATE</c>. A grant fixes this one, which is
    /// why it is not the same reason as <see cref="UnsupportedOnPlatform"/>.</summary>
    public const string PermissionDenied = "evict_permission_denied";

    /// <summary>The capability probe has not run yet, so evict-first is not offered — refusing to guess
    /// rather than attempting a write to find out.</summary>
    public const string CapabilityUnknown = "evict_capability_unknown";
}

/// <summary>
/// What an operator may do to one force-plan target on one server. Absent (null from <see cref="OperatorRemediationGate.SurfaceFor"/>)
/// rather than a value carrying a disabled flag.
/// </summary>
/// <param name="EvictFirstOffered">The evict-then-observe path is available. When false,
/// <see cref="EvictUnavailableReason"/> names why and the force is offered on its own.</param>
/// <param name="EvictUnavailableReason">One of <see cref="EvictDegradeReasons"/>, or null when evict-first is offered. The degrade
/// always carries its reason.</param>
public sealed record OperatorRemediationSurface(bool EvictFirstOffered, string? EvictUnavailableReason);

/// <summary>
/// The #2138 phase-1 arming gate: does an operator get an action surface for this force-plan target, and which levers.
/// <para>Eligibility comes from <see cref="StructuredForcePlanTarget.Eligible"/> and <see cref="StructuredForcePlanTarget.Blockers"/>,
/// the fields <c>FactRemediation.BuildStructuredRemediation</c> fills, the same output an MCP consumer reads. Nothing here asks an
/// evidence question of its own, which would be a second policy path.</para>
/// <para>The return is nullable rather than an "enabled" flag: a server with no remediation credential has no surface, not a greyed-out
/// button. A view binding <c>Visibility</c> to null-ness cannot draw a disabled control.</para>
/// <para>Pure and static, like <see cref="ForcePlanBotPolicy"/>, so both SKUs' view models agree.</para>
/// </summary>
public static class OperatorRemediationGate
{
    /// <summary>
    /// The surface for one target, or <b>null</b> for no surface at all.
    /// </summary>
    /// <param name="target">The verdict object, as an MCP consumer would read it.</param>
    /// <param name="remediationCredentialConfigured">This server has an opt-in remediation credential. There is no default and no
    /// fallback to the monitoring credential, which stays read-only.</param>
    /// <param name="evict">What the eviction lever can do here, see <see cref="EvictCapability"/>.</param>
    public static OperatorRemediationSurface? SurfaceFor(
        StructuredForcePlanTarget target,
        bool remediationCredentialConfigured,
        EvictCapability evict)
    {
        if (target is null)
        {
            return null;
        }

        /* No credential, no surface. First check on purpose: an operator who has not armed this server
           should not be able to tell an eligible target from an ineligible one through the presence of a
           control, because that is how a surface starts existing "just to explain itself". */
        if (!remediationCredentialConfigured)
        {
            return null;
        }

        /* Both halves of the verdict, and disagreement REFUSES. Eligible is defined as
           blockers.Count == 0 where the projection is built, so on any object that projection produced the
           two agree and the second read is free. It is not free on an object assembled anywhere else —
           a hand-built or deserialized target with Eligible true and a blocker listed would arm on the
           flag alone. Reading both means the only way to get a surface is for both to say so, and the
           direction a mismatch fails in is "no surface", which is the safe one. */
        if (!target.Eligible)
        {
            return null;
        }

        if (target.Blockers is { Count: > 0 })
        {
            return null;
        }

        var reason = EvictUnavailableReason(evict);
        return reason is null
            ? new OperatorRemediationSurface(EvictFirstOffered: true, EvictUnavailableReason: null)
            : new OperatorRemediationSurface(EvictFirstOffered: false, EvictUnavailableReason: reason);
    }

    /// <summary>
    /// Why evict-first is unavailable, or null when it is available.
    /// <para>Platform is checked before permission: on an engine with no <c>DBCC FREEPROCCACHE</c>, reporting
    /// <see cref="EvictDegradeReasons.PermissionDenied"/> would send an operator to ask for a grant that changes nothing.</para>
    /// </summary>
    public static string? EvictUnavailableReason(EvictCapability evict)
    {
        if (evict is null)
        {
            return EvictDegradeReasons.CapabilityUnknown;
        }

        if (!evict.StatementSupported)
        {
            return EvictDegradeReasons.UnsupportedOnPlatform;
        }

        return evict.CredentialHoldsAlterServerState switch
        {
            null => EvictDegradeReasons.CapabilityUnknown,
            false => EvictDegradeReasons.PermissionDenied,
            true => null,
        };
    }

    /// <summary>
    /// The read-only probe behind <see cref="EvictCapability.CredentialHoldsAlterServerState"/>, run as the remediation credential.
    /// <c>has_perms_by_name(NULL, NULL, ...)</c> answers for the login's effective permissions, whether the grant came through a server
    /// role, <c>CONTROL SERVER</c> or directly. It is a SELECT, so probing is safe, unlike attempting the eviction.
    /// </summary>
    public const string AlterServerStateProbeSql =
        "SELECT has_alter_server_state = has_perms_by_name(NULL, NULL, 'ALTER SERVER STATE');";
}
