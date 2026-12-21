/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The opt-in network-endpoint primitives (darling-network-endpoints), all PURE + ungated: the
/// non-loopback classifier, the role normalizer (single and LIST, #2665), the pg_ctl <c>-o</c> arg-gen
/// (listen/ssl), the <c>ReconcilePgHba</c> marked-block reconcile, the firewall command builders, and the
/// store loopback-degrade decision (<c>ResolveNetworkExposure</c>). The live round-trips (an exposed
/// cluster actually accepts a TLS verify-full client, an off-CIDR client is refused, the mcp role is
/// denied the secret columns) are validated against a live service and in the gated
/// <see cref="DarlingSecuritySplitLiveTests"/>.
/// </summary>
public sealed class DarlingNetworkTests
{
    /* ---- non-loopback classifier (DarlingNetwork.IsExposedListenAddress) ---- */

    [Theory]
    [InlineData("192.168.1.205", true)]  // a real LAN IP
    [InlineData("10.0.0.5", true)]
    [InlineData("0.0.0.0", true)]         // all interfaces
    [InlineData("::", true)]              // IPv6 all interfaces
    [InlineData("::1", true)]             // IPv6 loopback — the store's loopback handling is IPv4-127 only
    [InlineData("*", true)]               // not an IP -> exposed (store bind will degrade)
    [InlineData("localhost", true)]       // a name, not an IP -> exposed
    [InlineData("db.lan", true)]          // a hostname -> exposed
    [InlineData("127.0.0.1", false)]      // the canonical loopback = NOT exposed
    [InlineData("127.0.0.5", false)]      // anywhere in 127.0.0.0/8 = NOT exposed
    [InlineData("", false)]               // absent = the default loopback-only store
    [InlineData("   ", false)]
    [InlineData(null, false)]
    public void IsExposedListenAddress_TreatsAnythingButIpv4Loopback_AsExposed(string? listen, bool expected)
        => Assert.Equal(expected, DarlingNetwork.IsExposedListenAddress(listen));

    /* ---- role normalizer (DarlingNetwork.NormalizeNetworkRole) ---- */

    [Theory]
    [InlineData(null, "viewer")]   // absent -> the secure read-only default (D7)
    [InlineData("", "viewer")]
    [InlineData("   ", "viewer")]
    [InlineData("viewer", "viewer")]
    [InlineData("VIEWER", "viewer")]
    [InlineData(" Admin ", "admin")]
    [InlineData("admin", "admin")]
    public void NormalizeNetworkRole_DefaultsViewer_AcceptsAdminCaseInsensitively(string? role, string expected)
        => Assert.Equal(expected, DarlingNetwork.NormalizeNetworkRole(role));

    [Theory]
    [InlineData("darling")]     // NEVER the superuser
    [InlineData("postgres")]
    [InlineData("superuser")]
    [InlineData("root")]
    public void NormalizeNetworkRole_RejectsAnythingElse_ToNull(string role)
        => Assert.Null(DarlingNetwork.NormalizeNetworkRole(role));

    [Fact]
    public void NormalizeNetworkRole_AnswersAdmin_WhenBothRolesAreAdmitted()
    {
        /* The singular overload survives #2665 to answer a yes/no question — "is write-capable access
           reachable from the network" (DarlingWorker's D7 startup warning). With both admitted it is, so it
           must say admin; answering 'viewer' because that is what the list happens to end with would silence
           the pivot warning at exactly the moment admin became reachable. */
        Assert.Equal("admin", DarlingNetwork.NormalizeNetworkRole("admin,viewer"));
        Assert.Equal("admin", DarlingNetwork.NormalizeNetworkRole("viewer,admin"));
        Assert.Equal("admin", DarlingNetwork.NormalizeNetworkRole("viewer + ADMIN"));

        /* ...and it is unchanged for every value that existed before the field learned to take a list. */
        Assert.Equal("viewer", DarlingNetwork.NormalizeNetworkRole("viewer"));
        Assert.Equal("viewer", DarlingNetwork.NormalizeNetworkRole(null));
        Assert.Equal("admin", DarlingNetwork.NormalizeNetworkRole("admin"));
    }

    /* ---- role LIST normalizer (DarlingNetwork.NormalizeNetworkRoles, #2665) ---- */

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("\t")]
    public void NormalizeNetworkRoles_BlankIsViewerAlone_NeverAdmin(string? role)
    {
        /* D7 has to survive the field learning to take a list: an existing configuration that never named a
           role must not gain admin-capable network access because the parser got cleverer. */
        var roles = DarlingNetwork.NormalizeNetworkRoles(role);
        Assert.NotNull(roles);
        Assert.Equal(new[] { "viewer" }, roles!);
    }

    [Theory]
    [InlineData("viewer", "viewer")]
    [InlineData("VIEWER", "viewer")]
    [InlineData("admin", "admin")]
    [InlineData(" Admin ", "admin")]
    public void NormalizeNetworkRoles_SingleRole_IsThatRoleAlone(string role, string expected)
        => Assert.Equal(new[] { expected }, DarlingNetwork.NormalizeNetworkRoles(role)!);

    [Theory]
    [InlineData("admin,viewer")]
    [InlineData("viewer,admin")]              // written the other way round
    [InlineData("admin+viewer")]              // '+' separator
    [InlineData("viewer+admin")]
    [InlineData("admin viewer")]              // whitespace separator
    [InlineData("viewer\tadmin")]
    [InlineData("Admin, VIEWER")]             // case-insensitive per element
    [InlineData("  admin  +  viewer  ")]      // padding around the separators
    [InlineData("viewer,admin,viewer")]       // duplicates collapse
    [InlineData("admin,,viewer")]             // an empty element is not an unknown role
    public void NormalizeNetworkRoles_BothRoles_NormalizeToOneStableOrder(string role)
    {
        /* Every spelling of "both" must produce the SAME list, because that list becomes the generated
           pg_hba block verbatim. An order that tracked how the field was typed would mean editing
           "admin,viewer" to "viewer,admin" rewrites pg_hba.conf and SIGHUPs the server for no change in
           who can reach the store. */
        Assert.Equal(new[] { "admin", "viewer" }, DarlingNetwork.NormalizeNetworkRoles(role)!);
    }

    [Fact]
    public void NormalizeNetworkRoles_ReorderingTheField_ProducesIdenticalPgHba_SoTheReconcileIsANoOp()
    {
        /* The consequence the ordering rule exists for, asserted on the artifact rather than on the list:
           the two spellings must generate byte-identical pg_hba text, and reconciling one over the other
           must therefore change nothing (ReconcileNetworkAsync writes + reloads only when the text differs). */
        var written = DarlingManagedPostgres.BuildNetworkPgHbaLines(
            DarlingNetwork.NormalizeNetworkRoles("admin,viewer")!, "10.0.0.0/8");
        var reordered = DarlingManagedPostgres.BuildNetworkPgHbaLines(
            DarlingNetwork.NormalizeNetworkRoles("viewer,admin")!, "10.0.0.0/8");

        Assert.Equal(written, reordered);

        var once = DarlingManagedPostgres.ReconcilePgHba(SampleHba, written);
        Assert.Equal(once, DarlingManagedPostgres.ReconcilePgHba(once, reordered));
    }

    [Theory]
    [InlineData("darling")]                   // the superuser/owner: service-only, never a remote seat
    [InlineData("postgres")]
    [InlineData("mcp")]                       // a real store role, but not one this field may name
    [InlineData("all")]                       // pg_hba's wildcard must never arrive as a role name
    [InlineData("admin,darling")]             // ...and not alongside a valid one either
    [InlineData("darling,viewer")]
    [InlineData("viewer,all")]
    [InlineData("admin viewer darling")]
    [InlineData("adminviewer")]               // a missing separator is one unknown role, not two known ones
    [InlineData("admin;viewer")]              // ';' is not a separator this accepts
    [InlineData("admin|viewer")]
    [InlineData("source")]                    // #5654: the token is "sources", and a near miss fails closed
    [InlineData("sources,darling")]
    [InlineData("darling_alert_sources")]     // the group's own name is not a token
    [InlineData("+darling_alert_sources")]    // nor its pg_hba spelling ('+' is a separator, so this is the name)
    [InlineData("viewer;sources")]
    public void NormalizeNetworkRoles_AnyUnrecognisedElement_InvalidatesTheWholeValue(string role)
    {
        /* Whole-value rejection, not element filtering. Keeping the good half of "admin,darling" would
           expose the store as admin off a value the product had already refused to read in full, and leave
           the operator believing both halves took effect. Null degrades to loopback with the reason named. */
        Assert.Null(DarlingNetwork.NormalizeNetworkRoles(role));
        Assert.Null(DarlingNetwork.NormalizeNetworkRole(role));
    }

    [Theory]
    [InlineData(",")]
    [InlineData("+")]
    [InlineData(" , ")]
    [InlineData(",+,")]
    public void NormalizeNetworkRoles_SeparatorsWithoutRoles_AreInvalid_NotTheViewerDefault(string role)
    {
        /* Distinct from blank: the operator WROTE a value and none of it names a role, so it fails closed
           like a typo instead of being read as "viewer". Guessing here would expose a store off the back of
           a malformed field. */
        Assert.Null(DarlingNetwork.NormalizeNetworkRoles(role));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("viewer")]
    [InlineData("admin")]
    [InlineData("ADMIN")]
    [InlineData("admin,viewer")]
    [InlineData("viewer+admin")]
    [InlineData("  admin , viewer  ")]
    [InlineData("sources")]
    [InlineData("viewer,sources")]
    [InlineData("SOURCES+admin+viewer")]
    public void NormalizeNetworkRoles_NeverEmitsAnythingButViewerAdminOrSources(string? role)
    {
        /* D6, stated over the OUTPUT rather than the input: whatever this returns is written straight into a
           pg_hba login-role field, so no accepted spelling — including the list forms the field newly takes —
           may reach 'darling', 'postgres' or 'all'. */
        var roles = DarlingNetwork.NormalizeNetworkRoles(role);
        Assert.NotNull(roles);
        Assert.NotEmpty(roles!);
        Assert.All(roles!, r => Assert.True(r is "viewer" or "admin" or "sources", $"'{r}' is not a network role token"));
    }

    [Theory]
    [InlineData("sources", new[] { "sources" })]
    [InlineData("Sources", new[] { "sources" })]
    [InlineData("viewer,sources", new[] { "sources", "viewer" })]
    [InlineData("sources+viewer", new[] { "sources", "viewer" })]
    [InlineData("admin,sources", new[] { "admin", "sources" })]
    [InlineData("sources viewer admin", new[] { "admin", "sources", "viewer" })]
    [InlineData("viewer,admin,sources,sources", new[] { "admin", "sources", "viewer" })]
    public void NormalizeNetworkRoles_Sources_AcceptedAloneAndInCombination_InOneStableOrder(string role, string[] expected)
    {
        /* #5654: one order however the field is written (ordinal: admin, sources, viewer), so the pg_hba block is the same
           text and the reconciler does not rewrite and reload on a reordering. */
        Assert.Equal(expected, DarlingNetwork.NormalizeNetworkRoles(role)!);
    }

    [Fact]
    public void NormalizeNetworkRole_SourcesAlone_IsNotAdmin()
    {
        /* The singular answers "is admin reachable from the network"; listing sources does not make it so. */
        Assert.Equal("sources", DarlingNetwork.NormalizeNetworkRole("sources"));
        Assert.NotEqual("admin", DarlingNetwork.NormalizeNetworkRole("viewer,sources"));
        Assert.Equal("admin", DarlingNetwork.NormalizeNetworkRole("admin,sources"));
    }

    [Theory]
    [InlineData("sources", "hostssl darling +darling_alert_sources 192.0.2.0/24 scram-sha-256")]
    [InlineData("viewer", "hostssl darling viewer 192.0.2.0/24 scram-sha-256")]
    [InlineData("admin", "hostssl darling admin 192.0.2.0/24 scram-sha-256")]
    [InlineData("viewer,sources",
        "hostssl darling +darling_alert_sources 192.0.2.0/24 scram-sha-256\nhostssl darling viewer 192.0.2.0/24 scram-sha-256")]
    [InlineData("admin,sources",
        "hostssl darling admin 192.0.2.0/24 scram-sha-256\nhostssl darling +darling_alert_sources 192.0.2.0/24 scram-sha-256")]
    [InlineData("sources,viewer,admin",
        "hostssl darling admin 192.0.2.0/24 scram-sha-256\nhostssl darling +darling_alert_sources 192.0.2.0/24 scram-sha-256\nhostssl darling viewer 192.0.2.0/24 scram-sha-256")]
    public void BuildNetworkPgHbaLines_SourcesToken_IsTheGroupLine_ExactTextPerCombination(string role, string expected)
    {
        /* #5654: the token maps to '+darling_alert_sources' (pg_hba's '+' matches the group's members), never 'all' and never
           a role literally named 'sources'. */
        var block = DarlingManagedPostgres.BuildNetworkPgHbaLines(DarlingNetwork.NormalizeNetworkRoles(role)!, "192.0.2.0/24");
        Assert.Equal(expected, block);
    }

    [Fact]
    public void PgHbaRoleField_MapsEachTokenExplicitly_AndRefusesAnythingElse()
    {
        Assert.Equal("viewer", DarlingManagedPostgres.PgHbaRoleField("viewer"));
        Assert.Equal("admin", DarlingManagedPostgres.PgHbaRoleField("admin"));
        Assert.Equal("+" + DarlingManagedRoles.AlertSourceGroupRoleName, DarlingManagedPostgres.PgHbaRoleField("sources"));
        Assert.Equal("sources", DarlingManagedPostgres.AlertSourcesNetworkToken);
        foreach (var other in new[] { "all", "darling", "mcp", "Sources", "+darling_alert_sources", "" })
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => DarlingManagedPostgres.PgHbaRoleField(other));
        }
    }

    /* ---- listen/ssl -o arg-gen (DarlingManagedPostgres.BuildServerRuntimeOptions) ---- */

    [Fact]
    public void BuildServerRuntimeOptions_LoopbackOnly_WhenNoNetworkIp()
    {
        var opts = DarlingManagedPostgres.BuildServerRuntimeOptions(5641, null, null, null);

        /* Always the port + loopback listen; NO ssl, NO single quotes (Windows CRT arg hazard). */
        Assert.Equal("-p 5641 -c listen_addresses=127.0.0.1", opts);
        Assert.DoesNotContain("ssl", opts, StringComparison.Ordinal);
        Assert.DoesNotContain("'", opts, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildServerRuntimeOptions_Exposed_AddsNetworkIpAndSslTrio_ForwardSlashed_NoQuotes()
    {
        var opts = DarlingManagedPostgres.BuildServerRuntimeOptions(
            5641,
            "192.168.1.205",
            @"C:\ProgramData\PerformanceMonitorDarling\server.crt",
            @"C:\ProgramData\PerformanceMonitorDarling\server.key");

        /* Loopback FIRST, then the network IP appended (no space in the value). */
        Assert.Contains("-c listen_addresses=127.0.0.1,192.168.1.205", opts, StringComparison.Ordinal);

        /* The ssl trio, cert paths forward-slashed. */
        Assert.Contains("-c ssl=on", opts, StringComparison.Ordinal);
        Assert.Contains("-c ssl_cert_file=C:/ProgramData/PerformanceMonitorDarling/server.crt", opts, StringComparison.Ordinal);
        Assert.Contains("-c ssl_key_file=C:/ProgramData/PerformanceMonitorDarling/server.key", opts, StringComparison.Ordinal);

        /* Windows CRT hazards: only double quotes are metacharacters (single quotes corrupt a GUC), a
           space inside a value would make postgres re-split it, and backslashes must not survive. */
        Assert.DoesNotContain("'", opts, StringComparison.Ordinal);
        Assert.DoesNotContain("\\", opts, StringComparison.Ordinal);

        /* A specific IP keeps the loopback prefix (the service connects over 127.0.0.1). */
        Assert.Contains("listen_addresses=127.0.0.1,192.168.1.205", opts, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildServerRuntimeOptions_Ipv4Wildcard_EmittedAlone_NoLoopbackPrefix()
    {
        /* 0.0.0.0 already covers 127.0.0.1 for the owner connection, and Windows PG cannot ALSO bind an
           explicit 127.0.0.1 on the same port (overlapping IPv4 -> WSAEADDRINUSE), so it goes ALONE. */
        var opts = DarlingManagedPostgres.BuildServerRuntimeOptions(5641, "0.0.0.0", null, null);
        Assert.Equal("-p 5641 -c listen_addresses=0.0.0.0", opts);
        Assert.DoesNotContain("127.0.0.1,0.0.0.0", opts, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildServerRuntimeOptions_Ipv6Wildcard_KeepsLoopbackPrefix()
    {
        /* :: binds IPv6-ONLY on Windows, so it must KEEP the 127.0.0.1, prefix or the hardcoded-IPv4 owner
           is stranded (different families -> no WSAEADDRINUSE). */
        var opts = DarlingManagedPostgres.BuildServerRuntimeOptions(5641, "::", null, null);
        Assert.Equal("-p 5641 -c listen_addresses=127.0.0.1,::", opts);
    }

    [Theory]
    [InlineData(null, "127.0.0.1")]
    [InlineData("", "127.0.0.1")]
    [InlineData("   ", "127.0.0.1")]
    [InlineData("0.0.0.0", "0.0.0.0")]                                  // IPv4 wildcard: alone
    [InlineData("192.168.1.205", "127.0.0.1,192.168.1.205")]           // specific IPv4: prefixed
    [InlineData("::", "127.0.0.1,::")]                                  // IPv6 wildcard: prefixed (IPv6-only bind)
    [InlineData("2001:db8::5", "127.0.0.1,2001:db8::5")]               // specific IPv6: prefixed
    public void BuildListenAddresses_Ipv4WildcardAlone_EverythingElseKeepsLoopback(string? listen, string expected)
        => Assert.Equal(expected, DarlingManagedPostgres.BuildListenAddresses(listen));

    /* ---- pg_hba reconcile (DarlingManagedPostgres.ReconcilePgHba / BuildNetworkPgHbaLine) ---- */

    private const string SampleHba =
        "# TYPE  DATABASE  USER  ADDRESS  METHOD\n" +
        "host  all  all  127.0.0.1/32  scram-sha-256\n" +
        "host  all  all  ::1/128  scram-sha-256\n";

    [Fact]
    public void BuildNetworkPgHbaLine_IsHostssl_DarlingDb_ExactRole_NeverAllOrSuperuser()
    {
        Assert.Equal("hostssl darling viewer 192.168.1.0/24 scram-sha-256",
            DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24"));
        Assert.Equal("hostssl darling admin 10.0.0.0/8 scram-sha-256",
            DarlingManagedPostgres.BuildNetworkPgHbaLine("admin", "10.0.0.0/8"));

        var line = DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24");
        Assert.StartsWith("hostssl ", line, StringComparison.Ordinal);   // TLS-required, never plain host
        Assert.DoesNotContain(" all ", line, StringComparison.Ordinal);   // never database=all / user=all
    }

    [Fact]
    public void BuildNetworkPgHbaLines_OneLinePerRole_EachNamingExactlyOneRoleAndOneCidr()
    {
        var block = DarlingManagedPostgres.BuildNetworkPgHbaLines(new[] { "admin", "viewer" }, "192.168.1.0/24");
        var lines = block.Split('\n');

        Assert.Equal(2, lines.Length);
        Assert.Equal("hostssl darling admin 192.168.1.0/24 scram-sha-256", lines[0]);
        Assert.Equal("hostssl darling viewer 192.168.1.0/24 scram-sha-256", lines[1]);

        /* D5/D6 are per-LINE properties, and a list must not quietly relax any of them: admitting two roles
           means two narrow rules, never one broader one. Asserted field by field because the dangerous line
           ("hostssl darling darling ...", or a role of 'all') is a one-token edit away from a correct one and
           reads almost identically — note that field 1 legitimately IS 'darling', the database. */
        foreach (var live in lines)
        {
            var fields = live.Split(' ', StringSplitOptions.RemoveEmptyEntries);

            Assert.Equal(5, fields.Length);                          // type db role cidr method, nothing more
            Assert.Equal("hostssl", fields[0]);                      // TLS-required, never plain host
            Assert.Equal("darling", fields[1]);                      // one database, never all
            Assert.True(fields[2] is "admin" or "viewer", $"'{fields[2]}' is not a remote seat role");
            Assert.Equal("192.168.1.0/24", fields[3]);               // the configured CIDR, on EVERY line
            Assert.Equal("scram-sha-256", fields[4]);
        }
    }

    [Fact]
    public void BuildNetworkPgHbaLines_SingleRole_IsByteIdenticalToTheSingularBuilder()
    {
        /* The upgrade path: a store that has always exposed one role must generate the text it already has,
           or every existing exposed store rewrites pg_hba.conf and reloads on first start after the upgrade
           for no change in access. */
        Assert.Equal(
            DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "10.0.0.0/8"),
            DarlingManagedPostgres.BuildNetworkPgHbaLines(new[] { "viewer" }, "10.0.0.0/8"));
        Assert.Equal(
            DarlingManagedPostgres.BuildNetworkPgHbaLine("admin", "192.168.1.0/24"),
            DarlingManagedPostgres.BuildNetworkPgHbaLines(new[] { "admin" }, "192.168.1.0/24"));
    }

    [Fact]
    public void ReconcilePgHba_MultiRoleBlock_HoldsBothRules_NarrowsBoth_AndIsIdempotent()
    {
        var roles = DarlingNetwork.NormalizeNetworkRoles("admin,viewer")!;

        var wide = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLines(roles, "192.168.0.0/16"));

        Assert.Contains("hostssl darling admin 192.168.0.0/16 scram-sha-256", wide, StringComparison.Ordinal);
        Assert.Contains("hostssl darling viewer 192.168.0.0/16 scram-sha-256", wide, StringComparison.Ordinal);
        Assert.Contains("host  all  all  127.0.0.1/32  scram-sha-256", wide, StringComparison.Ordinal);
        Assert.Equal(1, CountOccurrences(wide, DarlingManagedPostgres.PgHbaBeginMarker));

        /* This is the whole point of #2665. Both rules live INSIDE the managed block, so tightening allowFrom
           narrows both — where the hand-added second hostssl line the issue describes as today's workaround
           sits outside the markers, is preserved verbatim, and silently keeps the old wider CIDR. */
        var narrowed = DarlingManagedPostgres.ReconcilePgHba(
            wide, DarlingManagedPostgres.BuildNetworkPgHbaLines(roles, "192.168.1.0/24"));

        Assert.DoesNotContain("192.168.0.0/16", narrowed, StringComparison.Ordinal);
        Assert.Contains("hostssl darling admin 192.168.1.0/24 scram-sha-256", narrowed, StringComparison.Ordinal);
        Assert.Contains("hostssl darling viewer 192.168.1.0/24 scram-sha-256", narrowed, StringComparison.Ordinal);

        /* Replaced, not accumulated — one block and two rules, not two blocks or four rules. */
        Assert.Equal(1, CountOccurrences(narrowed, DarlingManagedPostgres.PgHbaBeginMarker));
        Assert.Equal(1, CountOccurrences(narrowed, DarlingManagedPostgres.PgHbaEndMarker));
        Assert.Equal(2, CountOccurrences(narrowed, "hostssl darling "));

        Assert.Equal(narrowed, DarlingManagedPostgres.ReconcilePgHba(
            narrowed, DarlingManagedPostgres.BuildNetworkPgHbaLines(roles, "192.168.1.0/24")));
    }

    [Fact]
    public void ReconcilePgHba_Disable_RemovesEveryRoleRule_NotJustTheFirst()
    {
        var withBoth = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLines(new[] { "admin", "viewer" }, "10.0.0.0/8"));
        Assert.Equal(2, CountOccurrences(withBoth, "hostssl darling "));

        var disabled = DarlingManagedPostgres.ReconcilePgHba(withBoth, null);

        /* A disable that took out one of two rules would leave the store open to the surviving role while
           reporting itself closed — the marked-block removal has to be all of it. */
        Assert.DoesNotContain("hostssl", disabled, StringComparison.Ordinal);
        Assert.DoesNotContain(DarlingManagedPostgres.PgHbaBeginMarker, disabled, StringComparison.Ordinal);
        Assert.Contains("host  all  all  127.0.0.1/32  scram-sha-256", disabled, StringComparison.Ordinal);
        Assert.Equal(disabled, DarlingManagedPostgres.ReconcilePgHba(disabled, null));
    }

    [Fact]
    public void NeedsPgHbaReconcile_TreatsAMultiRoleBlockLikeAnyOther()
    {
        var block = DarlingManagedPostgres.BuildNetworkPgHbaLines(new[] { "admin", "viewer" }, "10.0.0.0/8");
        Assert.True(DarlingManagedPostgres.NeedsPgHbaReconcile(SampleHba, block));

        var withBoth = DarlingManagedPostgres.ReconcilePgHba(SampleHba, block);
        Assert.True(DarlingManagedPostgres.NeedsPgHbaReconcile(withBoth, null));   // disable edge
    }

    [Fact]
    public void ReconcilePgHba_AppendsBlock_WhenAbsent_PreservingExistingLines()
    {
        var result = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24"));

        /* The initdb loopback rules are preserved verbatim. */
        Assert.Contains("host  all  all  127.0.0.1/32  scram-sha-256", result, StringComparison.Ordinal);
        Assert.Contains("host  all  all  ::1/128  scram-sha-256", result, StringComparison.Ordinal);

        /* The marked block carries exactly the hostssl rule. */
        Assert.Contains(DarlingManagedPostgres.PgHbaBeginMarker, result, StringComparison.Ordinal);
        Assert.Contains(DarlingManagedPostgres.PgHbaEndMarker, result, StringComparison.Ordinal);
        Assert.Contains("hostssl darling viewer 192.168.1.0/24 scram-sha-256", result, StringComparison.Ordinal);
    }

    [Fact]
    public void ReconcilePgHba_NarrowingReplacesTheBlock_NotAppends()
    {
        var wide = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.0.0/16"));
        var narrowed = DarlingManagedPostgres.ReconcilePgHba(
            wide, DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24"));

        Assert.Contains("hostssl darling viewer 192.168.1.0/24 scram-sha-256", narrowed, StringComparison.Ordinal);
        Assert.DoesNotContain("192.168.0.0/16", narrowed, StringComparison.Ordinal);

        /* Exactly ONE managed block after narrowing — replaced, not accumulated. */
        Assert.Equal(1, CountOccurrences(narrowed, DarlingManagedPostgres.PgHbaBeginMarker));
        Assert.Equal(1, CountOccurrences(narrowed, DarlingManagedPostgres.PgHbaEndMarker));
    }

    [Fact]
    public void ReconcilePgHba_RemovesBlock_WhenDisabled_PreservingNonMarkedLines()
    {
        var withBlock = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLine("admin", "10.0.0.0/8"));
        var disabled = DarlingManagedPostgres.ReconcilePgHba(withBlock, null);

        /* The managed block (and its hostssl rule) is gone; the operator's own lines survive. */
        Assert.DoesNotContain(DarlingManagedPostgres.PgHbaBeginMarker, disabled, StringComparison.Ordinal);
        Assert.DoesNotContain("hostssl", disabled, StringComparison.Ordinal);
        Assert.Contains("host  all  all  127.0.0.1/32  scram-sha-256", disabled, StringComparison.Ordinal);
        Assert.Contains("host  all  all  ::1/128  scram-sha-256", disabled, StringComparison.Ordinal);
    }

    [Fact]
    public void ReconcilePgHba_Idempotent_SameDesiredYieldsSameText()
    {
        var line = DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24");
        var once = DarlingManagedPostgres.ReconcilePgHba(SampleHba, line);
        var twice = DarlingManagedPostgres.ReconcilePgHba(once, line);
        Assert.Equal(once, twice);
    }

    [Fact]
    public void ReconcilePgHba_DisableIsIdempotent_AndPreservesAManuallyAddedNonMarkedLine()
    {
        /* An operator's own hostssl rule OUTSIDE the marked block must survive a disable. */
        var operatorLine = "hostssl otherdb reporting 10.9.0.0/16 scram-sha-256\n";
        var withBoth = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba + operatorLine, DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24"));

        var disabledOnce = DarlingManagedPostgres.ReconcilePgHba(withBoth, null);
        var disabledTwice = DarlingManagedPostgres.ReconcilePgHba(disabledOnce, null);

        Assert.Equal(disabledOnce, disabledTwice);
        Assert.Contains("hostssl otherdb reporting 10.9.0.0/16 scram-sha-256", disabledOnce, StringComparison.Ordinal);
        Assert.DoesNotContain("darling viewer", disabledOnce, StringComparison.Ordinal);
    }

    [Fact]
    public void NeedsPgHbaReconcile_SkipsUntouchedStore_ReconcilesDisableEdgeAndExposure()
    {
        /* Never-exposed store, not exposing now -> NO reconcile (don't rewrite an untouched operator file). */
        Assert.False(DarlingManagedPostgres.NeedsPgHbaReconcile(SampleHba, null));

        /* A disable edge: the managed block is still present -> reconcile (to remove it), even with desired=null. */
        var withBlock = DarlingManagedPostgres.ReconcilePgHba(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24"));
        Assert.True(DarlingManagedPostgres.NeedsPgHbaReconcile(withBlock, null));

        /* Exposing (a rule to apply) -> always reconcile, even with no prior block. */
        Assert.True(DarlingManagedPostgres.NeedsPgHbaReconcile(
            SampleHba, DarlingManagedPostgres.BuildNetworkPgHbaLine("viewer", "192.168.1.0/24")));
    }

    /* ---- firewall command builders (idempotent named shape) ---- */

    [Fact]
    public void BuildFirewallEnableCommand_RemovesThenAdds_ScopedToPortAndCidr()
    {
        const string ruleName = "PerformanceMonitor Darling store (port 5641)";
        var cmd = DarlingManagedPostgres.BuildFirewallEnableCommand(ruleName, 5641, "192.168.1.0/24");

        var removeIdx = cmd.IndexOf("Remove-NetFirewallRule", StringComparison.Ordinal);
        var newIdx = cmd.IndexOf("New-NetFirewallRule", StringComparison.Ordinal);
        Assert.True(removeIdx >= 0 && newIdx > removeIdx, "enable must remove-by-name (idempotent) then add");

        Assert.Contains($"-DisplayName '{ruleName}'", cmd, StringComparison.Ordinal);
        Assert.Contains("-Direction Inbound", cmd, StringComparison.Ordinal);
        Assert.Contains("-Action Allow", cmd, StringComparison.Ordinal);
        Assert.Contains("-Protocol TCP", cmd, StringComparison.Ordinal);
        Assert.Contains("-LocalPort 5641", cmd, StringComparison.Ordinal);
        /* #1646: quoted, where it used to be bare. New-NetFirewallRule takes the single-quoted literal
           identically, so this is behavior-preserving; what changes is that a value carrying a statement
           separator can no longer end the command. */
        Assert.Contains("-RemoteAddress '192.168.1.0/24'", cmd, StringComparison.Ordinal);
    }

    /* ---- #1646: the builders quote + escape every interpolated value (defense in depth) ----
       darling.json is operator-supplied text, and the toggle verbs read it with DarlingConfig.Load, which
       never calls Validate(). The primary fix parses allowFrom as a CIDR at the caller
       (DarlingCliCommands.ClassifyAllowFrom); these pin the second layer, so the builders stay safe no matter
       what any present or future caller hands them. */

    [Theory]
    [InlineData("192.168.1.0/24; Start-Process calc.exe")]
    [InlineData("10.0.0.0/8'; whoami; '")]
    [InlineData("' | Out-Null; New-NetFirewallRule -DisplayName 'pwn' -RemoteAddress Any; '")]
    [InlineData("$(whoami)")]
    [InlineData("`nStop-Service 'PerformanceMonitor Darling'")]
    [InlineData("10.0.0.0/8’; whoami; ’")]
    public void SingleQuotedPowerShell_KeepsAnyValueInsideOneSingleQuotedLiteral(string hostile)
    {
        var literal = DarlingManagedPostgres.SingleQuotedPowerShell(hostile);

        /* Inside '…' PowerShell expands nothing, so the ONE way out is an unescaped quote character. Read the
           literal back the way PowerShell's tokenizer reads it: it must close exactly at its last character
           and hand the value back unchanged. */
        Assert.Equal(hostile, ReadSingleQuotedLiteral(literal));
    }

    [Theory]
    [InlineData(0x27)]     // '  apostrophe
    [InlineData(0x2018)]   // left single quotation mark
    [InlineData(0x2019)]   // right single quotation mark
    [InlineData(0x201A)]   // single low-9 quotation mark
    [InlineData(0x201B)]   // single high-reversed-9 quotation mark
    public void SingleQuotedPowerShell_UnicodeQuote_IsDoubled(int codePoint)
    {
        /* PowerShell's tokenizer closes a single-quoted string on ANY of these five characters, and a quote
           character followed by another stands for one quote character inside the string. So each of the
           five is doubled, not just the apostrophe. */
        var quote = (char)codePoint;

        Assert.Equal($"'a{quote}{quote}b'", DarlingManagedPostgres.SingleQuotedPowerShell($"a{quote}b"));
        Assert.Equal($"'{quote}{quote}{quote}{quote}'", DarlingManagedPostgres.SingleQuotedPowerShell($"{quote}{quote}"));
        Assert.Equal($"'x{quote}{quote}; whoami; {quote}{quote}'", DarlingManagedPostgres.SingleQuotedPowerShell($"x{quote}; whoami; {quote}"));
    }

    [Fact]
    public void SingleQuotedPowerShell_EveryQuoteCharacterMixedTogether_ReadsBackAsTheValue()
    {
        const string mixed = "a'b‘c’d‚e‛f''’‘'";
        var literal = DarlingManagedPostgres.SingleQuotedPowerShell(mixed);

        Assert.Equal(mixed, ReadSingleQuotedLiteral(literal));

        /* A value with none of the five comes back byte-for-byte, so every real rule name is unchanged. */
        Assert.Equal("'PerformanceMonitor Darling store (port 5641)'",
            DarlingManagedPostgres.SingleQuotedPowerShell("PerformanceMonitor Darling store (port 5641)"));
    }

    [Theory]
    [InlineData("192.168.1.0/24; Start-Process calc.exe")]
    [InlineData("10.0.0.0/8'; whoami; '")]
    [InlineData("' | Out-Null; New-NetFirewallRule -DisplayName 'pwn' -RemoteAddress Any; '")]
    [InlineData("$(whoami)")]
    [InlineData("`nStop-Service 'PerformanceMonitor Darling'")]
    [InlineData("10.0.0.0/8’; whoami; ’")]   // U+2019 closes a PowerShell literal as the apostrophe does
    [InlineData("10.0.0.0/8‘")]
    [InlineData("10.0.0.0/8‚")]
    [InlineData("10.0.0.0/8‛")]
    [InlineData("10.0.0.0/8 ")]                        // a space
    [InlineData(" 10.0.0.0/8")]
    [InlineData("10.0.0.0/8 x")]
    [InlineData("Any")]                                // a real New-NetFirewallRule keyword, still not an address
    [InlineData("10.0.0.0/8%5")]
    public void BuildFirewallEnableCommand_RefusesARemoteAddressThatIsNotAnAddressAndPrefix(string remoteCidr)
        => Assert.Throws<ArgumentException>(
            () => DarlingManagedPostgres.BuildFirewallEnableCommand("PerformanceMonitor Darling MCP (port 5152)", 5152, remoteCidr));

    [Theory]
    [InlineData("10.0.0.0/8,x y")]                     // one bad element refuses the whole list
    [InlineData("10.0.0.0/8,10.8.0.0/16'")]
    [InlineData("10.0.0.0/8,10.8.0.0/16’")]
    [InlineData("10.0.0.0/8, 10.8.0.0/16")]            // no trimming here: the canonical text has no spaces
    public void BuildFirewallEnableCommand_RefusesTheWholeList_WhenOneElementIsNotAnAddressAndPrefix(string remoteCidr)
        => Assert.Throws<ArgumentException>(
            () => DarlingManagedPostgres.BuildFirewallEnableCommand("PerformanceMonitor Darling MCP (port 5152)", 5152, remoteCidr));

    [Theory]
    [InlineData("10.0.0.0/8")]
    [InlineData("255.255.255.255/32")]
    [InlineData("2001:db8::/32")]
    [InlineData("2001:DB8::/32")]
    [InlineData("::1.2.3.4/128")]
    [InlineData("fe80::/10")]
    public void BuildFirewallEnableCommand_AddressAndPrefixCharacters_AreQuotedAsOneLiteral(string remoteCidr)
        => Assert.Contains(
            $"-RemoteAddress '{remoteCidr}' |",
            DarlingManagedPostgres.BuildFirewallEnableCommand("PerformanceMonitor Darling MCP (port 5152)", 5152, remoteCidr),
            StringComparison.Ordinal);

    /// <summary>Reads <paramref name="literal"/> as PowerShell's tokenizer reads a single-quoted string: any of
    /// the five single-quote characters opens it, a quote character followed by another one stands for ONE quote
    /// character inside it, and a quote character that is not followed by one closes it. Fails the test when the
    /// literal does not close at its last character, which is how a value would end its own literal early.</summary>
    private static string ReadSingleQuotedLiteral(string literal)
    {
        Assert.True(literal.Length >= 2 && IsPowerShellSingleQuote(literal[0]), $"not a single-quoted literal: {literal}");

        var value = new System.Text.StringBuilder();
        var i = 1;
        while (i < literal.Length)
        {
            var c = literal[i];
            if (IsPowerShellSingleQuote(c))
            {
                if (i + 1 < literal.Length && IsPowerShellSingleQuote(literal[i + 1]))
                {
                    value.Append(literal[i + 1]);
                    i += 2;
                    continue;
                }

                Assert.True(i == literal.Length - 1, $"the literal closes before its last character: {literal}");
                return value.ToString();
            }

            value.Append(c);
            i++;
        }

        Assert.Fail($"the literal is never closed: {literal}");
        return value.ToString();
    }

    private static bool IsPowerShellSingleQuote(char c) => c is '\'' or '‘' or '’' or '‚' or '‛';

    [Fact]
    public void FirewallCommandBuilders_QuoteTheRuleNameToo_AndAreUnchangedForRealRuleNames()
    {
        /* Real rule names carry no quote, so quoting them leaves both commands byte-for-byte what they were —
           which is what lets this hardening ship without re-validating the firewall behavior. */
        const string ruleName = "PerformanceMonitor Darling Web (port 5153)";
        Assert.Equal(
            $"Remove-NetFirewallRule -DisplayName '{ruleName}' -ErrorAction SilentlyContinue; " +
            $"New-NetFirewallRule -DisplayName '{ruleName}' -Direction Inbound -Action Allow -Protocol TCP -LocalPort 5153 -RemoteAddress '192.168.1.0/24' | Out-Null",
            DarlingManagedPostgres.BuildFirewallEnableCommand(ruleName, 5153, "192.168.1.0/24"));

        /* A quote in a rule name is doubled rather than closing the literal. */
        var hostile = DarlingManagedPostgres.BuildFirewallDisableCommand("rule'; whoami; '");
        Assert.Contains("-DisplayName 'rule''; whoami; '''", hostile, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildFirewallDisableCommand_RemovesByName_Only()
    {
        const string ruleName = "PerformanceMonitor Darling store (port 5641)";
        var cmd = DarlingManagedPostgres.BuildFirewallDisableCommand(ruleName);

        Assert.Contains($"Remove-NetFirewallRule -DisplayName '{ruleName}'", cmd, StringComparison.Ordinal);
        Assert.DoesNotContain("New-NetFirewallRule", cmd, StringComparison.Ordinal);
    }

    [Fact]
    public void BuildFirewallDisableCommand_TreatsAnAbsentRuleAsSuccess()
    {
        /* An absent rule IS this command's desired end state, but `-ErrorAction SilentlyContinue` only
           hides the error TEXT — powershell.exe still exits 1 — so removing an already-absent rule logged
           "Could not remove the firewall rule automatically (exit 1: )" with an empty message on every
           shutdown, reproduced on two independent hosts. Pin the shape that actually exits 0:
           ObjectNotFound is swallowed, anything else rethrows so a real failure (access denied leaving a
           stale allow rule) still warns, and the explicit `exit 0` is required because a CAUGHT error
           still leaves a non-zero exit state. */
        var cmd = DarlingManagedPostgres.BuildFirewallDisableCommand("PerformanceMonitor Darling store (port 5641)");

        Assert.DoesNotContain("-ErrorAction SilentlyContinue", cmd, StringComparison.Ordinal);
        Assert.Contains("-ErrorAction Stop", cmd, StringComparison.Ordinal);
        Assert.Contains("ObjectNotFound", cmd, StringComparison.Ordinal);
        Assert.Contains("throw", cmd, StringComparison.Ordinal);
        Assert.Contains("exit 0", cmd, StringComparison.Ordinal);
    }

    /* ---- store loopback-degrade decision (DarlingManagedPostgres.ResolveNetworkExposure) ---- */

    private const string CertPath = @"C:\ProgramData\PerformanceMonitorDarling\server.crt";
    private const string KeyPath = @"C:\ProgramData\PerformanceMonitorDarling\server.key";

    [Fact]
    public void ResolveNetworkExposure_NoNetwork_IsLoopbackByDefault_NoDegradeReason()
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(null, CertPath, KeyPath);
        Assert.False(decision.Exposed);
        Assert.Null(decision.DegradeReason);
    }

    [Fact]
    public void ResolveNetworkExposure_LoopbackListen_IsNotExposed()
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "127.0.0.1", AllowFrom = "192.168.1.0/24", Role = "viewer" }, CertPath, KeyPath);
        Assert.False(decision.Exposed);
        Assert.Null(decision.DegradeReason);
    }

    [Fact]
    public void ResolveNetworkExposure_ValidExposure_IsExposed_WithCanonicalCidrAndRole()
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = "admin" }, CertPath, KeyPath);

        Assert.True(decision.Exposed);
        Assert.Equal("192.168.1.205", decision.ListenIp);
        Assert.Equal("192.168.1.0/24", decision.Cidr);
        Assert.Equal("admin", decision.Roles?[0]);
        Assert.Null(decision.DegradeReason);
    }

    [Fact]
    public void ResolveNetworkExposure_DefaultsRoleToViewer_WhenOmitted()
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24" }, CertPath, KeyPath);
        Assert.True(decision.Exposed);
        Assert.Equal("viewer", decision.Roles?[0]);
    }

    [Theory]
    [InlineData("admin,viewer")]
    [InlineData("viewer,admin")]
    [InlineData("viewer + ADMIN")]
    public void ResolveNetworkExposure_BothRoles_CarriesEveryAdmittedRole_InStableOrder(string role)
    {
        /* The decision carries the whole list, so ReconcileNetworkAsync writes a rule for each and
           VerifyPgHbaAsync knows how many to expect. Order is the resolver's, not the field's (#2665). */
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = role },
            CertPath, KeyPath);

        Assert.True(decision.Exposed);
        Assert.Equal("192.168.1.0/24", decision.Cidr);
        Assert.Equal(new[] { "admin", "viewer" }, decision.Roles!);
        Assert.Null(decision.DegradeReason);
    }

    [Theory]
    [InlineData("viewer,darling")]        // the superuser smuggled in beside a valid role
    [InlineData("admin,all")]             // ...and pg_hba's wildcard likewise
    [InlineData("admin,vewier")]          // a plain typo in one of two
    [InlineData(",")]
    public void ResolveNetworkExposure_Degrades_WhenAnyRoleInTheListIsInvalid(string role)
        => AssertDegraded(new PostgresNetworkConfig
        {
            Listen = "192.168.1.205",
            AllowFrom = "192.168.1.0/24",
            Role = role,
        });

    [Fact]
    public void ResolveNetworkExposure_RoleDegradeReason_NamesTheListForm_AndRefusesTheSuperuser()
    {
        /* The reason is what an operator reads in the log after their store went loopback, so it has to name
           the form they were probably reaching for as well as the rule they broke. */
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = "darling" },
            CertPath, KeyPath);

        Assert.False(decision.Exposed);
        Assert.NotNull(decision.DegradeReason);
        Assert.Contains("admin,viewer", decision.DegradeReason!, StringComparison.Ordinal);
        Assert.Contains("never the superuser", decision.DegradeReason!, StringComparison.Ordinal);
    }

    [Fact]
    public void ResolveNetworkExposure_Degrades_WhenAllowFromMissing()
        => AssertDegraded(new PostgresNetworkConfig { Listen = "192.168.1.205", Role = "viewer" });

    [Fact]
    public void ResolveNetworkExposure_Degrades_WhenAllowFromInvalidCidr()
        => AssertDegraded(new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "not-a-cidr", Role = "viewer" });

    [Fact]
    public void ResolveNetworkExposure_Degrades_WhenAddressFamilyMismatch()
        => AssertDegraded(new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "2001:db8::/32", Role = "viewer" });

    [Theory]
    [InlineData("010.0.0.0/8")]            // a leading zero reads as octal: a different range, and the value feeds pg_hba
    [InlineData("192.168.010.0/24")]
    [InlineData("10/8")]                   // short forms are zero-padded
    [InlineData("10.1/16")]
    [InlineData("0x0A.0.0.0/8")]           // 0x reads as hex
    [InlineData("1.2.3.04/32")]
    public void ResolveNetworkExposure_Degrades_WhenAllowFromIsNotFourPlainDecimalNumbers(string allowFrom)
        => AssertDegraded(new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = allowFrom, Role = "viewer" });

    [Theory]
    [InlineData("::", "fe80::1%5/64")]
    [InlineData("::", "fe80::1%x';calc;'/64")]
    public void ResolveNetworkExposure_Degrades_WhenAllowFromHasAnIPv6ZoneIndex(string listen, string allowFrom)
        => AssertDegraded(new PostgresNetworkConfig { Listen = listen, AllowFrom = allowFrom, Role = "viewer" });

    [Theory]
    [InlineData("192.168.1.5/24", "192.168.1.0/24")]   // host bits are still masked, not refused
    [InlineData("10.0.0.0/8", "10.0.0.0/8")]
    [InlineData(" 203.0.113.9/32 ", "203.0.113.9/32")]
    public void ResolveNetworkExposure_PlainDecimalAllowFrom_IsStillExposed_WithTheMaskedCidr(string allowFrom, string expected)
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = allowFrom, Role = "viewer" }, CertPath, KeyPath);

        Assert.True(decision.Exposed);
        Assert.Equal(expected, decision.Cidr);
    }

    [Fact]
    public void ResolveNetworkExposure_Degrades_WhenRoleInvalid()
        => AssertDegraded(new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = "darling" });

    [Fact]
    public void ResolveNetworkExposure_Degrades_WhenListenNotAnIp()
        => AssertDegraded(new PostgresNetworkConfig { Listen = "db.lan", AllowFrom = "192.168.1.0/24", Role = "viewer" });

    [Fact]
    public void ResolveNetworkExposure_Degrades_WhenCertPathHasWhitespace()
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Role = "viewer" },
            @"C:\Program Files\PM\server.crt", @"C:\Program Files\PM\server.key");

        Assert.False(decision.Exposed);
        Assert.NotNull(decision.DegradeReason);
        Assert.Contains("whitespace", decision.DegradeReason!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void DegradedExposure_ProducesLoopbackOnlyRuntimeOptions_NoSsl()
    {
        /* Ties the pieces together: an invalid exposure degrades, and a degraded plan binds loopback-only
           with no ssl — the FULL disable posture, never ssl=off while exposed. */
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(
            new PostgresNetworkConfig { Listen = "192.168.1.205", Role = "viewer" /* no allowFrom */ }, CertPath, KeyPath);
        Assert.False(decision.Exposed);

        var opts = DarlingManagedPostgres.BuildServerRuntimeOptions(5641, decision.Exposed ? decision.ListenIp : null, null, null);
        Assert.Equal("-p 5641 -c listen_addresses=127.0.0.1", opts);
    }

    private static void AssertDegraded(PostgresNetworkConfig network)
    {
        var decision = DarlingManagedPostgres.ResolveNetworkExposure(network, CertPath, KeyPath);
        Assert.False(decision.Exposed);          // never bound to the network
        Assert.NotNull(decision.DegradeReason);  // and it says WHY (logged critical, not a fatal Validate)
        Assert.Null(decision.ListenIp);
        Assert.Null(decision.Cidr);
    }

    private static int CountOccurrences(string text, string value)
    {
        var count = 0;
        var index = 0;
        while ((index = text.IndexOf(value, index, StringComparison.Ordinal)) >= 0)
        {
            count++;
            index += value.Length;
        }

        return count;
    }
}
