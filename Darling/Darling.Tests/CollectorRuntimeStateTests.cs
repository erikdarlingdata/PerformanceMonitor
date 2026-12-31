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
using System.Net;
using System.Reflection;
using System.Text.Json;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2953: the collector's startup verdict, and the one health surface that reports it without reading the
/// store. Three things are pinned, in ascending order of how much they matter.
///
/// <para>The SEAM (<see cref="CollectorRuntimeState"/>) behaves like its two siblings — null until published,
/// then one coherent immutable snapshot.</para>
///
/// <para>The MAPPING (<see cref="DarlingWebEndpoints.DescribePing"/>) turns that verdict into a status code
/// and a body, four states, no state answering healthy that is not.</para>
///
/// <para>The CENSUS is the pin that actually protects the fix. A stand-down in the worker's startup path
/// <c>return</c>s, which completes the worker task successfully — the host stays up, both Kestrel hosts keep
/// serving, and on Windows the service keeps reporting Running — so a collection-blocking exit that forgets
/// to publish is invisible on every automated surface and silently restores the exact defect this closes.
/// The compiler cannot catch that, so it is asserted structurally over the source.</para>
/// </summary>
public sealed class CollectorRuntimeStateTests
{
    // ── The seam ──────────────────────────────────────────────────────────────────────────

    [Fact]
    public void CollectorRuntimeState_UnpublishedReadsNull_ThenLatestCoherentSnapshot()
    {
        var state = new CollectorRuntimeState();

        /* Pre-publish: the worker has not reached a verdict, which a reader renders as "starting" rather
           than as either healthy or broken. */
        Assert.Null(state.Read());

        state.PublishRetrying(CollectorRuntimeState.StartupStep.Store, attempt: 3, attempts: 25);
        var retrying = state.Read();
        Assert.NotNull(retrying);
        Assert.Equal(CollectorRuntimeState.CollectorPhase.Retrying, retrying!.Phase);
        Assert.Equal(CollectorRuntimeState.StartupStep.Store, retrying.Step);
        Assert.Equal(CollectorRuntimeState.FailureDetailFor(CollectorRuntimeState.StartupStep.Store), retrying.Detail);
        Assert.Equal(3, retrying.Attempt);
        Assert.Equal(25, retrying.Attempts);

        /* Each publish swaps ONE immutable snapshot reference, so a reader can never see a phase from one
           publish carrying an attempt count from another. */
        state.PublishStopped(CollectorRuntimeState.StartupStep.Store);
        var stopped = state.Read();
        Assert.NotNull(stopped);
        Assert.NotSame(retrying, stopped);
        Assert.Equal(CollectorRuntimeState.CollectorPhase.Stopped, stopped!.Phase);
        Assert.Equal(CollectorRuntimeState.FailureDetailFor(CollectorRuntimeState.StartupStep.Store), stopped.Detail);
        /* The attempt fields carry nothing outside Retrying rather than the last retry's numbers — a
           terminal verdict that reported "attempt 3 of 25" would read as still trying. */
        Assert.Equal(0, stopped.Attempt);
        Assert.Equal(0, stopped.Attempts);

        state.PublishCollecting();
        var collecting = state.Read();
        Assert.NotNull(collecting);
        Assert.Equal(CollectorRuntimeState.CollectorPhase.Collecting, collecting!.Phase);
        Assert.Null(collecting.Step);
        Assert.Null(collecting.Detail);
    }

    /// <summary>
    /// #4508: once a retry is sustained, the ping body carries the attempt in flight but omits the cap
    /// entirely — not zero, which reads as "attempt 30 of 0", a cap as wrong as the old "attempt 30 of 25".
    /// The fast form is unchanged: the cap is still reported while it still bounds anything.
    /// </summary>
    [Fact]
    public void DescribePing_OmitsAttemptsOnceSustained_ButKeepsItWhileFast()
    {
        var sustained = DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
            CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.Store,
            "Connection refused \u2014 retrying every 60s, attempt 30 (past the 120s fast budget)",
            Attempt: 30, Attempts: 0, AsOfUtc: DateTime.UtcNow, Sustained: true));
        Assert.Equal(503, sustained.HttpStatus);
        Assert.Equal("degraded", sustained.Status);
        Assert.Equal(30, sustained.Attempt);
        Assert.Null(sustained.Attempts);

        var sustainedBody = JsonSerializer.Serialize(sustained, DarlingWebEndpoints.PingJsonOptions);
        Assert.Contains("\"attempt\":30", sustainedBody, StringComparison.Ordinal);
        Assert.DoesNotContain("\"attempts\"", sustainedBody, StringComparison.Ordinal);
        Assert.Contains("\"sustained\":true", sustainedBody, StringComparison.Ordinal);
        Assert.Contains("\"retryEverySeconds\":60", sustainedBody, StringComparison.Ordinal);
        Assert.Contains("retrying every 60s, attempt 30 (past the 120s fast budget)", sustained.Detail, StringComparison.Ordinal);

        var fast = DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
            CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.Store,
            "Connection refused", Attempt: 7, Attempts: 25, AsOfUtc: DateTime.UtcNow, Sustained: false));
        Assert.Equal(25, fast.Attempts);

        var fastBody = JsonSerializer.Serialize(fast, DarlingWebEndpoints.PingJsonOptions);
        Assert.Contains("\"attempts\":25", fastBody, StringComparison.Ordinal);
        Assert.DoesNotContain("\"sustained\"", fastBody, StringComparison.Ordinal);
        Assert.DoesNotContain("\"retryEverySeconds\"", fastBody, StringComparison.Ordinal);
        Assert.DoesNotContain("retrying every", fast.Detail, StringComparison.Ordinal);
    }

    /// <summary>#4508: <c>PublishRetrying(..., sustained: true)</c> appends the sustained-retry phrase to the
    /// snapshot's <c>Detail</c>, so the MCP/Viewer readers of <c>Detail</c> see the same text the ping body's
    /// <c>detail</c> field carries.</summary>
    [Fact]
    public void PublishRetrying_Sustained_AppendsRetryPhraseToDetail()
    {
        var state = new CollectorRuntimeState();
        state.PublishRetrying(CollectorRuntimeState.StartupStep.Store, attempt: 30, attempts: 25, sustained: true);
        var snapshot = state.Read();
        Assert.NotNull(snapshot);
        Assert.EndsWith("retrying every 60s, attempt 30 (past the 120s fast budget)", snapshot!.Detail, StringComparison.Ordinal);
    }

    /// <summary>Every publish stamps UTC, because the ping body reports it as an instant and a local-time
    /// stamp serialized with an offset (or worse, without one) is a wrong instant to whoever reads it.</summary>
    [Fact]
    public void EveryPublish_StampsUtc()
    {
        var state = new CollectorRuntimeState();

        foreach (var publish in new Action[]
        {
            () => state.PublishRetrying(CollectorRuntimeState.StartupStep.Configuration, 1, 25),
            () => state.PublishStopped(CollectorRuntimeState.StartupStep.Configuration),
            state.PublishCollecting,
        })
        {
            publish();
            Assert.Equal(DateTimeKind.Utc, state.Read()!.AsOfUtc.Kind);
        }
    }

    /// <summary>
    /// A configuration problem reaches the ping body as ONE line, capped. PostgreSQL answers a rung that
    /// cannot apply with the message, a blank line, then a character offset into SQL the reader of a health
    /// probe cannot see; and this text is the only part of the critical log line that leaves the
    /// ACL-protected file log for an HTTP response, so what an unbounded driver or server message can put in
    /// that body is worth bounding. Truncation is marked, so a shortened message is distinguishable from a
    /// complete one.
    ///
    /// <para>#4316 round 2 L1-r2 a: <see cref="CollectorRuntimeState.PublishConfigurationProblems"/> now
    /// takes the <see cref="DarlingConfig"/> itself, not a problem list, so the CR-trim/first-line/cap
    /// reduction and the semicolon join are pinned here through the two pure helpers that back it \u2014
    /// <see cref="CollectorRuntimeState.FirstLineOf"/> and
    /// <see cref="CollectorRuntimeState.ConfigurationProblemsDetail"/> \u2014 and the last case drives the
    /// public method end to end, through a real invalid config, to pin that the two are actually wired
    /// together.</para>
    /// </summary>
    [Fact]
    public void ConfigurationProblems_ArriveAsOneCappedLine_JoinedWithSemicolons()
    {
        /* The exact shape a failing rung produced against PostgreSQL 17.11. */
        Assert.Equal(
            "3F000: no schema has been selected to create in",
            CollectorRuntimeState.FirstLineOf("3F000: no schema has been selected to create in\n\nPOSITION: 30"));

        /* CRLF too, not just LF - the working copies of this repo are CRLF. */
        Assert.Equal("Failed to connect", CollectorRuntimeState.FirstLineOf("Failed to connect\r\ndetail"));

        var long_ = new string('x', CollectorRuntimeState.MaxDetailLength + 50);
        var capped = CollectorRuntimeState.FirstLineOf(long_);
        Assert.Equal(CollectorRuntimeState.MaxDetailLength + 1, capped.Length);
        Assert.EndsWith("\u2026", capped, StringComparison.Ordinal);

        /* A message already inside the cap is passed through whole - the cap must not cost the ordinary case
           its last character. */
        Assert.Equal(
            "Failed to connect to 127.0.0.1:5953",
            CollectorRuntimeState.FirstLineOf("Failed to connect to 127.0.0.1:5953"));

        /* Every problem, not just the first - Validate is all-fatal and joining with "; " means a ping body
           carrying one of several does not send an operator to fix a config that still would not start. */
        Assert.Equal(
            "problem one; problem two",
            CollectorRuntimeState.ConfigurationProblemsDetail(["problem one", "problem two"]));

        /* End to end, through a real invalid config: PublishConfigurationProblems calls Validate itself and
           wires the two helpers above into the published snapshot. The only problem is the Postgres-section gate: an empty
           server list is not a problem (#6468), and this one is isolated. */
        var state = new CollectorRuntimeState();
        state.PublishConfigurationProblems(new DarlingConfig
        {
            Postgres = null!,
            Servers = [new MonitoredServer { Host = "test-host" }],
        });
        var snapshot = state.Read()!;
        Assert.Equal(CollectorRuntimeState.CollectorPhase.Stopped, snapshot.Phase);
        Assert.Equal(CollectorRuntimeState.StartupStep.Configuration, snapshot.Step);
        Assert.Equal("postgres section is required.", snapshot.Detail);
    }

    // ── The mapping ───────────────────────────────────────────────────────────────────────

    /// <summary>
    /// The whole four-state table, code and word together. The pairing is the point: the CODE is what a load
    /// balancer or uptime check reads without parsing a body, so a state that is not collecting and answers
    /// 200 is the original defect however good its body is.
    /// </summary>
    [Fact]
    public void DescribePing_CoversTheWholeTable()
    {
        /* Unpublished — the ordinary first seconds of a start. 200, because a check that alarmed here would
           alarm on every service restart, and this state is bounded: a terminal stand-down publishes
           Stopped before it returns, so a dead collector cannot come to rest here. */
        var starting = DarlingWebEndpoints.DescribePing(null);
        Assert.Equal(200, starting.HttpStatus);
        Assert.Equal("starting", starting.Status);
        Assert.False(starting.Collecting);
        Assert.Null(starting.SinceUtc);

        var collectingAt = new DateTime(2026, 9, 4, 20, 11, 3, DateTimeKind.Utc);
        var collecting = DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
            CollectorRuntimeState.CollectorPhase.Collecting, null, null, 0, 0, collectingAt));
        Assert.Equal(200, collecting.HttpStatus);
        Assert.Equal("ok", collecting.Status);
        Assert.True(collecting.Collecting);
        Assert.Equal(collectingAt, collecting.SinceUtc);
        Assert.Null(collecting.Step);
        Assert.Null(collecting.Attempt);
        Assert.Null(collecting.Detail);

        var retrying = DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
            CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.Store,
            "Connection refused", 3, 25, DateTime.UtcNow));
        Assert.Equal(503, retrying.HttpStatus);
        Assert.Equal("degraded", retrying.Status);
        Assert.False(retrying.Collecting);
        Assert.Equal("store", retrying.Step);
        Assert.Equal(3, retrying.Attempt);
        Assert.Equal(25, retrying.Attempts);
        Assert.Equal("Connection refused", retrying.Detail);

        var stopped = DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
            CollectorRuntimeState.CollectorPhase.Stopped, CollectorRuntimeState.StartupStep.Store,
            "42P01: relation does not exist", 0, 0, DateTime.UtcNow));
        Assert.Equal(503, stopped.HttpStatus);
        Assert.Equal("stopped", stopped.Status);
        Assert.False(stopped.Collecting);
        Assert.Equal("store", stopped.Step);
        Assert.Equal("42P01: relation does not exist", stopped.Detail);
        /* No attempt fields on a terminal verdict — see the seam pin above. */
        Assert.Null(stopped.Attempt);
        Assert.Null(stopped.Attempts);
    }

    /// <summary>The two non-collecting phases are the ones the issue is about, and NEITHER may answer 200 for
    /// any step — a per-step exemption is how "the store is down" would quietly become healthy again.</summary>
    [Theory]
    [InlineData(CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.Configuration, "configuration")]
    [InlineData(CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.ManagedStore, "managed_store")]
    [InlineData(CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.Store, "store")]
    [InlineData(CollectorRuntimeState.CollectorPhase.Retrying, CollectorRuntimeState.StartupStep.Settings, "settings")]
    [InlineData(CollectorRuntimeState.CollectorPhase.Stopped, CollectorRuntimeState.StartupStep.Configuration, "configuration")]
    [InlineData(CollectorRuntimeState.CollectorPhase.Stopped, CollectorRuntimeState.StartupStep.ManagedStore, "managed_store")]
    [InlineData(CollectorRuntimeState.CollectorPhase.Stopped, CollectorRuntimeState.StartupStep.Store, "store")]
    public void NoNonCollectingPhase_EverAnswersHealthy(
        CollectorRuntimeState.CollectorPhase phase, CollectorRuntimeState.StartupStep step, string wireStep)
    {
        var report = DarlingWebEndpoints.DescribePing(
            new CollectorRuntimeState.Snapshot(phase, step, "why", 1, 25, DateTime.UtcNow));

        Assert.Equal(503, report.HttpStatus);
        Assert.False(report.Collecting);
        Assert.NotEqual("ok", report.Status);
        Assert.Equal(wireStep, report.Step);
    }

    /// <summary>
    /// The healthy body still says <c>status: ok</c>, and the states that have no attempt count or no failure
    /// omit those fields rather than sending nulls a check has to know to ignore. Both halves are the
    /// compatibility contract: an existing check asserting <c>status: ok</c> keeps passing, and only stops
    /// passing when collection genuinely is not running.
    /// </summary>
    [Fact]
    public void TheBody_KeepsStatusOkForHealthy_AndOmitsWhatDoesNotApply()
    {
        var healthy = JsonSerializer.Serialize(
            DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
                CollectorRuntimeState.CollectorPhase.Collecting, null, null, 0, 0, DateTime.UtcNow)),
            DarlingWebEndpoints.PingJsonOptions);

        Assert.Contains("\"status\":\"ok\"", healthy, StringComparison.Ordinal);
        Assert.Contains("\"collecting\":true", healthy, StringComparison.Ordinal);
        Assert.DoesNotContain("\"step\"", healthy, StringComparison.Ordinal);
        Assert.DoesNotContain("\"attempt\"", healthy, StringComparison.Ordinal);
        Assert.DoesNotContain("\"detail\"", healthy, StringComparison.Ordinal);
        /* HttpStatus is the verdict in the status LINE; repeating it in the body would invite a check to
           read one and ignore the other. */
        Assert.DoesNotContain("HttpStatus", healthy, StringComparison.Ordinal);
        Assert.DoesNotContain("\"httpStatus\"", healthy, StringComparison.Ordinal);

        var down = JsonSerializer.Serialize(
            DarlingWebEndpoints.DescribePing(new CollectorRuntimeState.Snapshot(
                CollectorRuntimeState.CollectorPhase.Stopped, CollectorRuntimeState.StartupStep.Store,
                "Connection refused", 0, 0, DateTime.UtcNow)),
            DarlingWebEndpoints.PingJsonOptions);

        Assert.Contains("\"status\":\"stopped\"", down, StringComparison.Ordinal);
        Assert.Contains("\"collecting\":false", down, StringComparison.Ordinal);
        Assert.Contains("\"step\":\"store\"", down, StringComparison.Ordinal);
        Assert.Contains("\"detail\":\"Connection refused\"", down, StringComparison.Ordinal);
        Assert.DoesNotContain("\"attempt\"", down, StringComparison.Ordinal);

        /* The instant is serialized as UTC with its Z, so a monitor's "how long has this been down" is not
           read against the service host's local offset. */
        Assert.Contains("Z\"", down, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>/api/ping</c> sits INSIDE the network-mode auth gate. This is the premise the response payload
    /// rests on, so it is pinned rather than reasoned about: <c>detail</c> carries a store failure's message —
    /// which can name the store host, port, username and database — and that is defensible only because no
    /// uncredentialed network caller ever receives it.
    ///
    /// <para><b>The exemption this forbids is the natural one.</b> Health endpoints are routinely allowlisted
    /// past auth so a load balancer can poll them without a credential, and this route is exactly the
    /// candidate. <see cref="DarlingWebHostService.IsAuthFlowPath"/> is the only path-based bypass in the
    /// gate; adding <c>/api/ping</c> to it would make the message readable by anyone who can reach the port,
    /// and nothing else in the build would notice. If that is ever wanted, the payload has to be coarsened in
    /// the same change — keep <c>status</c>, <c>step</c>, <c>attempt</c> and <c>attempts</c>, which is what a
    /// probe actually needs, and drop <c>detail</c>.</para>
    ///
    /// <para>Loopback-only mode is out of scope here and unchanged: the caller registers this gate inside
    /// <c>if (networkMode)</c>, so a dashboard with no <c>web.network</c> block is tokenless on every route
    /// and reachable only from the host itself.</para>
    /// </summary>
    [Fact]
    public void ThePingRoute_IsInsideTheNetworkModeAuthGate_WhichIsWhatLetsItCarryAFailureMessage()
    {
        /* Not one of the three literal auth-flow paths, with OIDC either way. */
        Assert.False(DarlingWebHostService.IsAuthFlowPath("/api/ping", oidcEnabled: false));
        Assert.False(DarlingWebHostService.IsAuthFlowPath("/api/ping", oidcEnabled: true));

        var cidr = IPNetwork.Parse("192.168.1.0/24");

        /* Outside the CIDR: refused outright, the CIDR being outermost. */
        Assert.Equal(
            DarlingWebHostService.WebRequestAction.Forbid,
            DarlingWebHostService.DecideWebRequest(
                IPAddress.Parse("203.0.113.9"), cidr, isAuthFlowRoute: false, hasValidCookie: false));

        /* Inside the CIDR but uncredentialed: the login page, NOT this route's body. */
        Assert.Equal(
            DarlingWebHostService.WebRequestAction.ShowLogin,
            DarlingWebHostService.DecideWebRequest(
                IPAddress.Parse("192.168.1.50"), cidr, isAuthFlowRoute: false, hasValidCookie: false));

        /* And loopback too, in network mode — #1649 removed the tokenless local pass. */
        Assert.Equal(
            DarlingWebHostService.WebRequestAction.ShowLogin,
            DarlingWebHostService.DecideWebRequest(
                IPAddress.Loopback, cidr, isAuthFlowRoute: false, hasValidCookie: false));

        /* Only a credential reaches the route. */
        Assert.Equal(
            DarlingWebHostService.WebRequestAction.Allow,
            DarlingWebHostService.DecideWebRequest(
                IPAddress.Parse("192.168.1.50"), cidr, isAuthFlowRoute: false, hasValidCookie: true));
    }

    // ── The census ────────────────────────────────────────────────────────────────────────



    /// <summary>
    /// #4316 round 1 B1, widened round 2 L1-r2 a: the census above (and the one the redaction tests used to
    /// run over each publish call site) is no longer the thing actually protecting this. A grep census only
    /// catches the literal spellings someone thought to check for — <c>ex.Message</c>, not
    /// <c>ex.ToString()</c>, not <c>$"{ex}"</c>, not a variable named <c>e</c>. This is the enforcement that
    /// cannot be routed around: no <c>Publish*</c> method on <see cref="CollectorRuntimeState"/> that is not
    /// PRIVATE — public, internal, or protected internal, instance or static — takes a parameter of any type
    /// but <see cref="CollectorRuntimeState.StartupStep"/>, <see cref="int"/>, or <see cref="DarlingConfig"/>, so there is no seat
    /// left, at any accessibility, for a caller to hand it a bare string or a problem list.
    /// <see cref="CollectorRuntimeState.PublishConfigurationProblems"/> used to be the one exception (an
    /// <c>IReadOnlyList&lt;string&gt;</c> the old reflection alone could not flag); round 2 L1-r2 a closed
    /// that by giving it a <see cref="DarlingConfig"/> parameter instead, so it calls <c>Validate</c> itself.
    /// <see cref="CollectorRuntimeState.PublishStoppedCore"/>, the one method that still takes a raw
    /// <c>string</c> detail, is checked separately below and must stay private — the only sanctioned way to
    /// reach it is through <c>FailureDetailFor</c> or <see cref="CollectorRuntimeState.ConfigurationProblemsDetail"/>.
    /// </summary>
    [Fact]
    public void NoNonPrivatePublishMethod_TakesAParameterOutsideTheApprovedTypes()
    {
        /* bool joined the allowlist for #4508's sustained flag on PublishRetrying — it can only ever be true
           or false, so unlike a string or a list it has no seat for exception text or a problem list to hide
           in. */
        var approvedParameterTypes = new[]
        {
            typeof(CollectorRuntimeState.StartupStep), typeof(int), typeof(DarlingConfig), typeof(bool),
            // #8141: carries only a path, two user ids and the fixed chown text.
            typeof(ComposeCredentialDirectoryRefusal),
        };

        var publishMethods = typeof(CollectorRuntimeState)
            .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly)
            .Where(m => m.Name.StartsWith("Publish", StringComparison.Ordinal) && !m.IsPrivate)
            .ToList();

        Assert.True(publishMethods.Count >= 5, $"expected at least the five Publish* methods; found {publishMethods.Count}.");

        foreach (var method in publishMethods)
        {
            Assert.True(
                method.GetParameters().All(p => approvedParameterTypes.Contains(p.ParameterType)),
                $"{method.Name} takes a parameter of type "
                + $"{string.Join(", ", method.GetParameters().Select(p => p.ParameterType.Name))} — a seat a "
                + "caller could put exception text (or a problem list) into, which is exactly what #4316 "
                + "closes. Build the detail from FailureDetailFor(step), ConfigurationProblemsDetail, or a "
                + "fixed sentence instead.");
        }

        var stoppedCore = typeof(CollectorRuntimeState).GetMethod(
            "PublishStoppedCore", BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.DeclaredOnly);
        Assert.NotNull(stoppedCore);
        Assert.True(
            stoppedCore!.IsPrivate,
            "PublishStoppedCore must stay private — it is the one Publish* method that still takes a raw "
            + "string detail, and every other publish must keep reaching it only through FailureDetailFor "
            + "or ConfigurationProblemsDetail, not directly.");
    }

    // ── helpers ───────────────────────────────────────────────────────────────────────────





}
