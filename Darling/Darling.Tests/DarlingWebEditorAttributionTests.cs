/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Http;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Custom-view writes over the web HTTP surface stamp <c>updated_by</c> with the requesting seat's own
/// <see cref="DarlingWebSeat.EditorPrincipal"/>: the authenticated OIDC subject when the seat has one, the
/// <c>web</c> constant when it does not (#2550). This class holds that resolution over real
/// <see cref="HttpContext"/> instances, the stored spelling of the constants, the fixture values of the live
/// round trip in <c>DarlingCustomViewsLiveTests</c>, and the web composers' two read-only notices.
/// </summary>
public sealed class DarlingWebEditorAttributionTests
{
    private const string LiveTestsPath = "Darling/Darling.Tests/DarlingCustomViewsLiveTests.cs";
    private const string WebRoot = "Darling/PerformanceMonitor.Darling.Service/wwwroot/js";
    private const string SessionClientPath = "Darling/PerformanceMonitor.Darling.Service/wwwroot/js/views-api.js";

    /* =====================================================================================================
       R3 / R6 — the resolution itself, over real HttpContext instances.
       ===================================================================================================== */

    /// <summary>
    /// The stamp a request resolves to, read the way the endpoints read it. Both directions matter and they
    /// fail independently: an OIDC seat must stamp the PERSON (the whole point of #2550), and a subjectless
    /// seat must still stamp <c>web</c> — the shared token is the default deployment, so a change that named
    /// OIDC users while breaking the constant would regress every install that has not configured an IdP.
    /// </summary>
    [Fact]
    public void EditorPrincipal_IsTheSubject_ElseWebForASubjectlessSeat()
    {
        /* An OIDC admin: the subject IS the stamp. */
        var admin = Carrying(new DarlingWebSeat("placeholder-admin@example.invalid", CanEdit: true));
        Assert.Equal("placeholder-admin@example.invalid", DarlingWebSeat.FromContext(admin).EditorPrincipal);

        /* An OIDC viewer is named too. It cannot reach a write today (the middleware refuses the method), but
           the stamp must not depend on the ROLE — a role-shaped fallback would stamp `web` the moment a
           read-only seat is ever granted a write. */
        var viewer = Carrying(new DarlingWebSeat("placeholder-viewer@example.invalid", CanEdit: false));
        Assert.Equal("placeholder-viewer@example.invalid", DarlingWebSeat.FromContext(viewer).EditorPrincipal);

        /* The shared token, and the loopback pipeline that publishes no seat at all: the honest constant. */
        Assert.Equal(
            DarlingWebEndpoints.WebEditorPrincipal,
            DarlingWebSeat.FromContext(Carrying(DarlingWebSeat.SharedToken)).EditorPrincipal);
        Assert.Equal(
            DarlingWebEndpoints.WebEditorPrincipal,
            DarlingWebSeat.FromContext(new DefaultHttpContext()).EditorPrincipal);
    }

    /// <summary>
    /// The constant is still exactly <c>web</c>. Stored rows carry it, so changing the spelling would split
    /// one provenance marker into two that nothing reconciles — the value is data, not a label.
    /// </summary>
    [Fact]
    public void TheSubjectlessStamp_IsStillTheStoredSpelling()
    {
        Assert.Equal("web", DarlingWebEndpoints.WebEditorPrincipal);
        Assert.Equal("mcp", DarlingWebEndpoints.McpEditorPrincipal);
    }

    /* =====================================================================================================
       R2 — the live round-trip's fixture has to be able to fail.
       ===================================================================================================== */

    /// <summary>
    /// The live store round-trip's principals are distinct from each other AND from the <c>web</c> constant.
    /// This pins the only property that makes that round-trip a falsifier rather than a formality. Passing
    /// <c>"web"</c> and asserting <c>"web"</c> comes back is satisfied by a store that drops the argument and
    /// writes the constant, so such a fixture cannot tell a bound parameter from a hardcoded one. Distinct
    /// values also separate the create's stamp from the update's, which is what makes the update's <c>$5</c>
    /// binding provable at all.
    ///
    /// <para>Here rather than in the live class because it must run WITHOUT a Postgres: the live test skips
    /// when <c>DARLING_TEST_PG</c> is unset, and a guard that skips alongside the thing it guards protects
    /// nothing on the runs where it is needed most. Reads the fixture's values rather than restating them —
    /// a copy would agree with itself while the fixture drifted.</para>
    /// </summary>
    [Fact]
    public void LiveRoundTripPrincipals_CanDiscriminateAHardcodedStamp()
    {
        var source = RepoFile.ReadRepoFile(LiveTestsPath);

        var create = ConstantValue(source, "CreatePrincipal");
        var update = ConstantValue(source, "UpdatePrincipal");

        Assert.NotEqual(DarlingWebEndpoints.WebEditorPrincipal, create);
        Assert.NotEqual(DarlingWebEndpoints.WebEditorPrincipal, update);
        Assert.NotEqual(create, update);
    }

    /* =====================================================================================================
       R9 — the seat the honest answer newly makes reachable has to be told the truth.
       ===================================================================================================== */

    /// <summary>
    /// Every composer that refuses on <c>!session.can_edit</c> distinguishes a READ-ONLY SEAT from a FAILED
    /// PROBE, and the client's fail-closed default is what makes them distinguishable.
    ///
    /// <para>This is the consequence of <c>/api/session</c> answering honestly. Both situations deny editing
    /// and both arrive as <c>can_edit: false</c>, so a single message has to be wrong for one of them — and the
    /// wrong one is the viewer, who gets told to reload a page whose reload can never grant edit rights. The
    /// server's answer never carries <c>probe_failed</c>; only the transport-failure default the client builds
    /// for itself does, which is why the distinction is available client-side at all.</para>
    ///
    /// <para>The composers are DISCOVERED by their refusal gate rather than listed, so a third one added later
    /// is held to the same rule. Files that read <c>can_edit</c> only to hide affordances are correctly outside
    /// the population: hiding a button needs no words, so it has nothing to get wrong.</para>
    /// </summary>
    [Fact]
    public void EveryComposerRefusal_SeparatesAReadOnlySeatFromAFailedProbe()
    {
        /* The flag has to be set by the session probe's BODY. Asserting it appears anywhere in the file is
           satisfied by this very mechanism's own doc comment — which it was, and stripping the flag from the
           default left the check green. Prose about a mechanism is not the mechanism. */
        var api = RepoFile.ReadRepoFile(SessionClientPath);
        var probe = api.IndexOf("export function getSession()", StringComparison.Ordinal);
        Assert.True(probe >= 0, $"getSession is gone from {SessionClientPath}; this pin is reading nothing.");

        var probeBody = CSharpSourceWalker.BraceBalanced(api, api.IndexOf('{', probe));

        Assert.True(
            probeBody.Contains("probe_failed", StringComparison.Ordinal),
            "getSession's fail-closed default does not mark itself with probe_failed, so a transport failure is "
          + "indistinguishable from a read-only seat and every composer's notice takes the wrong arm for one of "
          + "them. Only this default can carry the flag — the server's answer never does.");

        var composers = Directory
            .EnumerateFiles(RepoFile.PathTo(WebRoot), "*.js", SearchOption.AllDirectories)
            .Where(path => File.ReadAllText(path).Contains("if (!session.can_edit)", StringComparison.Ordinal))
            .OrderBy(path => path, StringComparer.Ordinal)
            .ToList();

        Assert.True(
            composers.Count >= 2,
            $"Discovered {composers.Count} composer(s) refusing on !session.can_edit under {WebRoot}; expected "
          + "at least the dashboard and the notebook composer. Below the floor this pin checks nothing.");

        var offenders = composers
            .Where(path => !RefusalBranchesOnTheProbe(File.ReadAllText(path)))
            .Select(path => Path.GetRelativePath(RepoFile.Root, path))
            .ToList();

        Assert.True(
            offenders.Count == 0,
            "These composers render ONE read-only notice for both a failed session probe and a read-only OIDC "
          + "seat. The viewer is the one it is wrong for: they are correctly signed in, and the copy tells them "
          + "to reload to edit, which their role will never allow. Branch the notice on session.probe_failed, "
          + "which only the client's fail-closed default sets:\n  " + string.Join("\n  ", offenders));
    }

    /* ── helpers ── */

    /// <summary>Whether a composer's <c>!session.can_edit</c> refusal reads <c>probe_failed</c>, i.e. whether it
    /// can say two different things. Scoped to the refusal block, not the file: a mention anywhere would be
    /// satisfied by a comment about the flag beside a notice that still ignores it.</summary>
    private static bool RefusalBranchesOnTheProbe(string source)
    {
        var gate = source.IndexOf("if (!session.can_edit)", StringComparison.Ordinal);
        if (gate < 0)
        {
            return false;
        }

        var block = CSharpSourceWalker.BraceBalanced(source, source.IndexOf('{', gate));
        return block.Contains("probe_failed", StringComparison.Ordinal);
    }

    private static DefaultHttpContext Carrying(DarlingWebSeat seat)
    {
        var context = new DefaultHttpContext();
        context.Items[DarlingWebSeat.HttpContextItemKey] = seat;
        return context;
    }

    /// <summary>The literal a named <c>private const string</c> is declared with, read from the source so a
    /// pin over a fixture's VALUE cannot drift apart from the fixture.</summary>
    private static string ConstantValue(string source, string name)
    {
        var match = Regex.Match(source, @"const\s+string\s+" + Regex.Escape(name) + @"\s*=\s*""([^""]*)""");
        Assert.True(match.Success, $"No `const string {name} = \"...\"` declaration found; this pin is reading nothing.");
        return match.Groups[1].Value;
    }
}
