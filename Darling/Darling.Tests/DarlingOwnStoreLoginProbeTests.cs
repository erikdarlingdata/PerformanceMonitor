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
using System.Buffers.Binary;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live test mints its own scratch database through ScratchPostgres and logins with per-run names, and touches nothing on
   the shared one. The class is in the config-env collection because the host tests read the ambient container marker. */

/// <summary>
/// #9894: before the web dashboard or the MCP server binds a network address on a store the service does not manage (outside a container), the
/// host connects once with that surface's own login and asks the store whether it is a superuser or a member of the role that owns the store.
/// The user names alone cannot see either. The decision is exposed only for a login that is neither, and a probe that cannot run keeps the surface
/// on loopback with the error class (never the connection string).
/// </summary>
[Collection("darling-config-env")]
public sealed class DarlingOwnStoreLoginProbeTests : IDisposable
{
    private const string Owner = "Host=pg.example;Database=darling;Username=postgres;Password=owner-secret";
    private const string OwnerWithNoUser = "Host=pg.example;Database=darling";
    private const string Dedicated = "Host=pg.example;Database=darling;Username=dashboard;Password=d-secret";
    private const string Token = "a-long-token-value-0123456789";

    public DarlingOwnStoreLoginProbeTests() => DarlingStoreLogins.ResetContainerExposureLogForTests();

    public void Dispose() => DarlingStoreLogins.ResetContainerExposureLogForTests();

    private static PostgresConfig OwnStore(string ownerString, string? webConnectionString = null, string? mcpConnectionString = null) => new()
    {
        Managed = false,
        ConnectionString = ownerString,
        WebConnectionString = webConnectionString,
        McpConnectionString = mcpConnectionString,
    };

    private static WebConfig Web() => new()
    {
        Enabled = true,
        Network = new WebNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Token = Token },
    };

    private static McpConfig Mcp() => new()
    {
        Enabled = true,
        Network = new McpNetworkConfig { Listen = "192.168.1.205", AllowFrom = "192.168.1.0/24", Token = Token },
    };

    private static DarlingHostBinding.BindDecision ToShared(DarlingMcpHostService.McpBindDecision decision) =>
        new((DarlingHostBinding.BindMode)(int)decision.Mode, (DarlingHostBinding.BindReason)(int)decision.Reason);

    private static Func<bool, DarlingHostBinding.BindDecision> ResolveFor(DarlingStoreLogins.Surface surface, PostgresConfig postgres, bool inContainer) =>
        surface == DarlingStoreLogins.Surface.Web
            ? dedicated => DarlingWebHostService.ResolveWebBind(Web(), postgres.Managed, inContainer, dedicated)
            : dedicated => ToShared(DarlingMcpHostService.ResolveMcpBind(Mcp(), postgres.Managed, inContainer, dedicated));

    private sealed class FakeProbe(DarlingStoreLogins.LoginProbeResult result)
    {
        public int Calls { get; private set; }

        public Task<DarlingStoreLogins.LoginProbeResult> RunAsync(DarlingStoreLogins.Surface surface, PostgresConfig postgres, CancellationToken ct)
        {
            Calls++;
            return Task.FromResult(result);
        }
    }

    private static DarlingStoreLogins.LoginProbeResult Probe(DarlingStoreLogins.LoginProbeVerdict verdict, string? errorClass = null) => new(verdict, errorClass);

    /* ---- Item 1: an owner string with no Username proves nothing on names ---- */

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AnOwnerStringWithNoUsername_IsRefusedByTheNamesAndByTheHostAlike(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var postgres = surface == DarlingStoreLogins.Surface.Web ? OwnStore(OwnerWithNoUser, webConnectionString: Dedicated) : OwnStore(OwnerWithNoUser, mcpConnectionString: Dedicated);

        Assert.Equal(DarlingStoreLogins.LoginNameCheck.OwnerUserUnknown, DarlingStoreLogins.CheckLoginNames(surface, postgres));
        Assert.False(DarlingStoreLogins.HasDedicatedLogin(surface, postgres));

        var decision = surface == DarlingStoreLogins.Surface.Web
            ? DarlingWebHostService.ResolveWebBind(Web(), postgres, inContainer: false)
            : ToShared(DarlingMcpHostService.ResolveMcpBind(Mcp(), postgres, inContainer: false));
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, decision.Mode);
        Assert.Equal(DarlingHostBinding.BindReason.OwnerUserUnknown, decision.Reason);
        Assert.Equal(LogLevel.Critical, DarlingHostBinding.MapBindReasonSeverity(decision.Reason));

        /* The CLI and the reports answer the same: this surface is on loopback, so its firewall plan removes the rule and opens nothing. */
        var config = new DarlingConfig { Postgres = postgres, Web = Web(), Mcp = Mcp() };
        Assert.True(DarlingCliCommands.DedicatedLoginRefusesExposure(config, mcp: !web));
        var plan = DarlingCliCommands.PlanFirewallRules(config).Single(p => p.Surface == (web ? "web dashboard" : "MCP"));
        Assert.Equal(DarlingCliCommands.FirewallRuleAction.Remove, plan.Action);
        Assert.False(string.IsNullOrEmpty(plan.Note));
    }

    /* ---- Item 4: the firewall plan follows the resolver's name-level answer ---- */

    [Theory]
    [MemberData(nameof(Surfaces))]
    public void TheFirewallPlan_IsSkippedOnlyForAnOwnStoreSurfaceTheHostKeepsOnLoopback(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var mcp = surface == DarlingStoreLogins.Surface.Mcp;
        DarlingConfig Config(PostgresConfig postgres) => new() { Postgres = postgres, Web = Web(), Mcp = Mcp() };
        PostgresConfig Own(string? surfaceString) => mcp ? OwnStore(Owner, mcpConnectionString: surfaceString) : OwnStore(Owner, webConnectionString: surfaceString);

        Assert.True(DarlingCliCommands.DedicatedLoginRefusesExposure(Config(Own(null)), mcp));
        Assert.True(DarlingCliCommands.DedicatedLoginRefusesExposure(Config(Own(Owner)), mcp));
        Assert.False(DarlingCliCommands.DedicatedLoginRefusesExposure(Config(Own(Dedicated)), mcp));
        /* An owner string that names no user is refused too: the host does not expose on it. */
        Assert.True(DarlingCliCommands.DedicatedLoginRefusesExposure(
            Config(mcp ? OwnStore(OwnerWithNoUser, mcpConnectionString: Dedicated) : OwnStore(OwnerWithNoUser, webConnectionString: Dedicated)), mcp));
        Assert.False(DarlingCliCommands.DedicatedLoginRefusesExposure(Config(new PostgresConfig { Managed = true, ConnectionString = Owner }), mcp));

        /* A listen that is not a network address is not an exposure to refuse. */
        var loopback = new DarlingConfig
        {
            Postgres = Own(null),
            Web = new WebConfig { Enabled = true, Network = new WebNetworkConfig { Listen = "127.0.0.1", AllowFrom = "192.168.1.0/24", Token = Token } },
            Mcp = new McpConfig { Enabled = true, Network = new McpNetworkConfig { Listen = "127.0.0.1", AllowFrom = "192.168.1.0/24", Token = Token } },
        };
        Assert.False(DarlingCliCommands.DedicatedLoginRefusesExposure(loopback, mcp));
    }

    /* ---- Item 2: the decision as a pure function of the probe result ---- */

    [Theory]
    [InlineData(true, false, false, true)]
    [InlineData(false, true, false, true)]
    [InlineData(true, true, false, true)]
    [InlineData(false, false, true, true)]
    [InlineData(true, false, true, true)]
    [InlineData(false, false, false, false)]
    public void ASuperuserAnOwnerRoleMemberOrASessionThatIsNotTheLogin_IsPrivileged(bool superuser, bool ownerMember, bool sessionUserDiffers, bool expectedPrivileged) =>
        Assert.Equal(expectedPrivileged, DarlingStoreLogins.ClassifyLoginProbe(superuser, ownerMember, sessionUserDiffers).Verdict == DarlingStoreLogins.LoginProbeVerdict.Privileged);

    [Theory]
    [InlineData("Unprivileged", "NetworkAndLoopback", "NetworkExposed")]
    [InlineData("Privileged", "LoopbackOnly", "LoginPrivileged")]
    [InlineData("Failed", "LoopbackOnly", "LoginProbeFailed")]
    public void TheProbeResult_DecidesAnExposure_AndLeavesAnythingElseAlone(
        string verdictName, string modeName, string reasonName)
    {
        var verdict = Enum.Parse<DarlingStoreLogins.LoginProbeVerdict>(verdictName);
        var mode = Enum.Parse<DarlingHostBinding.BindMode>(modeName);
        var reason = Enum.Parse<DarlingHostBinding.BindReason>(reasonName);
        var exposed = new DarlingHostBinding.BindDecision(DarlingHostBinding.BindMode.NetworkAndLoopback, DarlingHostBinding.BindReason.NetworkExposed);
        var result = DarlingHostBinding.ApplyLoginProbe(exposed, Probe(verdict, "x"));
        Assert.Equal(mode, result.Mode);
        Assert.Equal(reason, result.Reason);

        var loopback = new DarlingHostBinding.BindDecision(DarlingHostBinding.BindMode.LoopbackOnly, DarlingHostBinding.BindReason.TokenMissing);
        Assert.Equal(loopback, DarlingHostBinding.ApplyLoginProbe(loopback, Probe(verdict, "x")));

        LogLevel? expectedLevel = reason == DarlingHostBinding.BindReason.NetworkExposed ? null : LogLevel.Critical;
        Assert.Equal(expectedLevel, DarlingHostBinding.MapBindReasonSeverity(reason));
        Assert.Equal(expectedLevel, DarlingMcpHostService.MapBindReasonSeverity((DarlingMcpHostService.McpBindReason)(int)reason));
    }

    /// <summary>Only an explicit Unprivileged exposes. A result nobody filled in (<c>default</c>) and a verdict the probe does not name refuse.</summary>
    [Fact]
    public void OnlyAnExplicitUnprivilegedVerdict_Exposes()
    {
        var exposed = new DarlingHostBinding.BindDecision(DarlingHostBinding.BindMode.NetworkAndLoopback, DarlingHostBinding.BindReason.NetworkExposed);

        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, DarlingHostBinding.ApplyLoginProbe(exposed, default).Mode);
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly,
            DarlingHostBinding.ApplyLoginProbe(exposed, Probe((DarlingStoreLogins.LoginProbeVerdict)99)).Mode);
        Assert.Equal(DarlingHostBinding.BindMode.NetworkAndLoopback,
            DarlingHostBinding.ApplyLoginProbe(exposed, Probe(DarlingStoreLogins.LoginProbeVerdict.Unprivileged)).Mode);
    }

    public static IEnumerable<object[]> Surfaces() =>
    [
        [true],
        [false],
    ];

    /// <summary>What a host start decides, for each login the names let through: a login of its own is probed and only an unprivileged one is
    /// exposed. The names refuse first and never probe. A managed store and a container never probe either.</summary>
    [Theory]
    [MemberData(nameof(Surfaces))]
    public async Task TheHostStart_ProbesOnlyAnOwnStoreOutsideAContainer_AndExposesOnlyAnUnprivilegedLogin(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var ct = TestContext.Current.CancellationToken;
        PostgresConfig Own(string ownerString, string? surfaceString) =>
            surface == DarlingStoreLogins.Surface.Web ? OwnStore(ownerString, webConnectionString: surfaceString) : OwnStore(ownerString, mcpConnectionString: surfaceString);

        async Task<(DarlingHostBinding.BindDecision Bind, int Calls, DarlingStoreLogins.LoginProbeResult? Result)> RunAsync(
            PostgresConfig postgres, bool inContainer, DarlingStoreLogins.LoginProbeResult probeResult)
        {
            var probe = new FakeProbe(probeResult);
            var (bind, result) = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
                surface, postgres, inContainer, ResolveFor(surface, postgres, inContainer), ct, probe.RunAsync);
            return (bind, probe.Calls, result);
        }

        var unprivileged = Probe(DarlingStoreLogins.LoginProbeVerdict.Unprivileged);

        /* A login of its own, unprivileged: exposed, after one probe. */
        var ok = await RunAsync(Own(Owner, Dedicated), inContainer: false, unprivileged);
        Assert.Equal(DarlingHostBinding.BindReason.NetworkExposed, ok.Bind.Reason);
        Assert.Equal(1, ok.Calls);

        /* A superuser, or a member of the owner role, under a name the name check passes: loopback, Critical. */
        var privileged = await RunAsync(Own(Owner, Dedicated), inContainer: false, Probe(DarlingStoreLogins.LoginProbeVerdict.Privileged));
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, privileged.Bind.Mode);
        Assert.Equal(DarlingHostBinding.BindReason.LoginPrivileged, privileged.Bind.Reason);

        /* A probe that cannot run: loopback, and the error class is passed on for the line. */
        var failed = await RunAsync(Own(Owner, Dedicated), inContainer: false, Probe(DarlingStoreLogins.LoginProbeVerdict.Failed, "NpgsqlException"));
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, failed.Bind.Mode);
        Assert.Equal(DarlingHostBinding.BindReason.LoginProbeFailed, failed.Bind.Reason);
        Assert.Equal("NpgsqlException", failed.Result?.ErrorClass);

        /* An owner string with no Username: the names prove nothing, so the host refuses it, with no connection made, whatever a probe would say. */
        var unknown = await RunAsync(Own(OwnerWithNoUser, Dedicated), inContainer: false, unprivileged);
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, unknown.Bind.Mode);
        Assert.Equal(DarlingHostBinding.BindReason.OwnerUserUnknown, unknown.Bind.Reason);
        Assert.Equal(0, unknown.Calls);
        /* ... and it is the answer the name-level overload gives, so a report and the host agree. */
        Assert.Equal(unknown.Bind, surface == DarlingStoreLogins.Surface.Web
            ? DarlingWebHostService.ResolveWebBind(Web(), Own(OwnerWithNoUser, Dedicated), inContainer: false)
            : ToShared(DarlingMcpHostService.ResolveMcpBind(Mcp(), Own(OwnerWithNoUser, Dedicated), inContainer: false)));
        /* In a container the compose port mapping is the boundary: the owner string's missing user changes nothing there. */
        var unknownInContainer = await RunAsync(Own(OwnerWithNoUser, Dedicated), inContainer: true, unprivileged);
        Assert.Equal(DarlingHostBinding.BindReason.NetworkExposed, unknownInContainer.Bind.Reason);

        /* No login of its own (unset, or the owner's user): refused on names, no connection made. */
        foreach (var postgres in new[] { Own(Owner, null), Own(Owner, Owner), Own(OwnerWithNoUser, null) })
        {
            var refused = await RunAsync(postgres, inContainer: false, unprivileged);
            Assert.Equal(DarlingHostBinding.BindReason.DedicatedLoginRequired, refused.Bind.Reason);
            Assert.Equal(0, refused.Calls);
        }

        /* A decision that is not an exposure anyway (a listen that is not an address) makes no connection. */
        var notExposed = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
            surface, Own(Owner, Dedicated), inContainer: false,
            dedicated => DarlingHostBinding.ResolveBind("localhost-name", "192.168.1.0/24", tokenPresent: true, managed: false, inContainer: false, dedicatedLogin: dedicated),
            ct, (s, p, c) => throw new InvalidOperationException("a decision that is not an exposure must not probe"));
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, notExposed.Bind.Mode);

        /* A container and the managed store: the existing rules, and no probe. */
        var inContainer = await RunAsync(Own(Owner, null), inContainer: true, unprivileged);
        Assert.Equal(DarlingHostBinding.BindReason.NetworkExposed, inContainer.Bind.Reason);
        Assert.Equal(0, inContainer.Calls);
        var managedStore = new PostgresConfig { Managed = true, ConnectionString = Owner };
        var managed = await RunAsync(managedStore, inContainer: false, unprivileged);
        Assert.Equal(DarlingHostBinding.BindReason.NetworkExposed, managed.Bind.Reason);
        Assert.Equal(0, managed.Calls);
    }

    /// <summary>#9985: a front door holds no store, so the store-login rule is met for it. Its absent postgres section is a default object (not
    /// managed, no dedicated login), which the rule refused, and the probe has no store to connect to. Outside a container, with a token and an
    /// allowFrom, both surfaces now take the network bind with no probe and nothing to log at Critical, through the host start's resolver and
    /// the name-level one a report uses. The same listen on a store of its own with no dedicated login is still refused.</summary>
    [Theory]
    [MemberData(nameof(Surfaces))]
    public async Task AFrontDoor_ListensOnTheNetworkWithNoStoreLogin_AndAnOwnStoreStillNeedsOne(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var ct = TestContext.Current.CancellationToken;
        var frontDoor = new DarlingConfig { FrontDoor = new FrontDoorConfig { Enabled = true } };
        Assert.True(frontDoor.IsFrontDoor);

        var probe = new FakeProbe(Probe(DarlingStoreLogins.LoginProbeVerdict.Failed, "NpgsqlException"));
        var (bind, result) = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
            surface, frontDoor.Postgres, inContainer: false, ResolveFor(surface, frontDoor.Postgres, inContainer: false), ct, probe.RunAsync,
            frontDoor: frontDoor.IsFrontDoor);
        Assert.Equal(DarlingHostBinding.BindMode.NetworkAndLoopback, bind.Mode);
        Assert.Equal(DarlingHostBinding.BindReason.NetworkExposed, bind.Reason);
        Assert.Null(DarlingHostBinding.MapBindReasonSeverity(bind.Reason));
        Assert.Null(result);
        Assert.Equal(0, probe.Calls);

        var named = web
            ? DarlingWebHostService.ResolveWebBind(Web(), frontDoor.Postgres, inContainer: false, frontDoor: true)
            : ToShared(DarlingMcpHostService.ResolveMcpBind(Mcp(), frontDoor.Postgres, inContainer: false, frontDoor: true));
        Assert.Equal(bind, named);

        /* Every other rule still decides for a front door: with no token the listener stays on loopback. */
        var noToken = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
            surface, frontDoor.Postgres, inContainer: false,
            dedicated => DarlingHostBinding.ResolveBind("192.168.1.205", "192.168.1.0/24", tokenPresent: false, managed: false, inContainer: false, dedicatedLogin: dedicated),
            ct, probe.RunAsync, frontDoor: true);
        Assert.Equal(DarlingHostBinding.BindReason.TokenMissing, noToken.Bind.Reason);

        /* A store of its own, not a front door, with no login of its own: still refused, and the name-level answer agrees. */
        var own = OwnStore(Owner);
        var refused = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
            surface, own, inContainer: false, ResolveFor(surface, own, inContainer: false), ct, probe.RunAsync, frontDoor: false);
        Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, refused.Bind.Mode);
        Assert.Equal(DarlingHostBinding.BindReason.DedicatedLoginRequired, refused.Bind.Reason);
        Assert.Equal(0, probe.Calls);
        Assert.Equal(refused.Bind, web
            ? DarlingWebHostService.ResolveWebBind(Web(), own, inContainer: false)
            : ToShared(DarlingMcpHostService.ResolveMcpBind(Mcp(), own, inContainer: false)));
    }

    [Fact]
    public void AFailedProbe_NamesTheExceptionAndSqlState_NeverTheConnectionString()
    {
        Assert.Equal("TimeoutException", DarlingStoreLogins.DescribeProbeFailure(new NpgsqlException("connect failed", new TimeoutException())));
        Assert.Equal("InvalidOperationException", DarlingStoreLogins.DescribeProbeFailure(new InvalidOperationException("Password=hunter2-9894")));

        var text = DarlingStoreLogins.LoginProbeFailedText(DarlingStoreLogins.Surface.Web, "NpgsqlException");
        Assert.Contains("NpgsqlException", text, StringComparison.Ordinal);
        Assert.DoesNotContain("hunter2-9894", text, StringComparison.Ordinal);
    }

    /* ---- Item 2 through the real start path: a store that cannot be reached ---- */

    private static int ClosedPort()
    {
        var listener = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task<bool> TryStartAsync(object host, DarlingConfig config, int port)
    {
        var tryStart = host.GetType().GetMethod("TryStartServerAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var toggle = new DarlingHostBinding.EndpointToggle(true, port, DarlingHostBinding.EndpointToggleOrigin.File, false, false);
        return await (Task<bool>)tryStart.Invoke(host, [config, toggle, CancellationToken.None])!;
    }

    private sealed class TypedLogger<T>(CapturingTestLogger inner) : ILogger<T>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => inner.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            inner.Log(logLevel, eventId, state, exception, formatter);
    }

    /// <summary>A host asked to listen on the network, on an own store whose login names pass but whose store cannot be reached, keeps to
    /// loopback and says so at Critical with the error class and without the password. Without the probe it would bind the network.</summary>
    [Theory]
    [MemberData(nameof(Surfaces))]
    public async Task AHostWhoseSurfaceLoginCannotBeChecked_BindsLoopbackOnly_AndLogsTheErrorClass(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var previousContainer = Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER");
        Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", null);
        try
        {
            var closed = ClosedPort();
            var port = ClosedPort();
            const string password = "dash-pw-never-logged";
            var dedicated = $"Host=127.0.0.1;Port={closed};Username=dashboard;Password={password};Database=darlingtest";
            var postgres = new PostgresConfig
            {
                Managed = false,
                ConnectionString = $"Host=127.0.0.1;Port={closed};Username=darling;Password=x;Database=darlingtest",
                WebConnectionString = surface == DarlingStoreLogins.Surface.Web ? dedicated : null,
                McpConnectionString = surface == DarlingStoreLogins.Surface.Mcp ? dedicated : null,
            };
            var config = new DarlingConfig
            {
                Postgres = postgres,
                Web = new WebConfig { Enabled = true, Network = new WebNetworkConfig { Listen = "0.0.0.0", AllowFrom = "10.0.0.0/8", Token = Token } },
                Mcp = new McpConfig { Enabled = true, Network = new McpNetworkConfig { Listen = "0.0.0.0", AllowFrom = "10.0.0.0/8", Token = Token } },
            };
            var log = new CapturingTestLogger();
            if (surface == DarlingStoreLogins.Surface.Web)
            {
                var host = new DarlingWebHostService(
                    new TypedLogger<DarlingWebHostService>(log), new WebRuntimeState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache());
                try
                {
                    Assert.True(await TryStartAsync(host, config, port), log.Joined);
                }
                finally
                {
                    await host.DisposeFailedStartAsync();
                }
            }
            else
            {
                var host = new DarlingMcpHostService(new TypedLogger<DarlingMcpHostService>(log), new McpRuntimeState(), new MonitoredServerRegistryState());
                try
                {
                    Assert.True(await TryStartAsync(host, config, port), log.Joined);
                }
                finally
                {
                    await host.DisposeFailedStartAsync();
                }
            }

            Assert.Contains(log.Lines, l => l.StartsWith("Critical:", StringComparison.Ordinal)
                && l.Contains("could not be checked first", StringComparison.Ordinal) && l.Contains("binds loopback-only", StringComparison.Ordinal));
            Assert.DoesNotContain(password, log.Joined, StringComparison.Ordinal);
        }
        finally
        {
            Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", previousContainer);
        }
    }

    /* ---- A started host binds what the decision says: no network listener when the probe or the names refuse ---- */

    /// <summary>The first IPv4 address of this machine that is not loopback or link-local, or null: what a client on the network would dial.</summary>
    private static IPAddress? LanAddress() =>
        NetworkInterface.GetAllNetworkInterfaces()
            .Where(nic => nic.OperationalStatus == OperationalStatus.Up && nic.NetworkInterfaceType != NetworkInterfaceType.Loopback)
            .SelectMany(nic => nic.GetIPProperties().UnicastAddresses)
            .Select(unicast => unicast.Address)
            .FirstOrDefault(address => address.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(address)
                && !address.GetAddressBytes().AsSpan().StartsWith(new byte[] { 169, 254 }));

    private static async Task<bool> CanConnectAsync(IPAddress address, int port)
    {
        using var client = new TcpClient(AddressFamily.InterNetwork);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        try
        {
            await client.ConnectAsync(address, port, timeout.Token);
            return true;
        }
        catch (Exception ex) when (ex is SocketException or OperationCanceledException)
        {
            return false;
        }
    }

    /// <summary>Starts one host, asked to listen on every interface, on an own store outside a container, and reports what it logged and what it
    /// bound: whether a client reaches it on the loopback address and on this machine's network address.</summary>
    private static async Task<(CapturingTestLogger Log, bool LoopbackReachable, bool NetworkReachable)> StartHostAsync(bool web, PostgresConfig postgres)
    {
        var lan = LanAddress();
        Assert.SkipWhen(lan is null, "This machine has no network address to dial, so a network listener cannot be told from a loopback one.");
        var previousContainer = Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER");
        Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", null);
        try
        {
            var port = ClosedPort();
            var config = new DarlingConfig
            {
                Postgres = postgres,
                Web = new WebConfig { Enabled = true, Network = new WebNetworkConfig { Listen = "0.0.0.0", AllowFrom = "10.0.0.0/8", Token = Token } },
                Mcp = new McpConfig { Enabled = true, Network = new McpNetworkConfig { Listen = "0.0.0.0", AllowFrom = "10.0.0.0/8", Token = Token } },
            };
            var log = new CapturingTestLogger();
            if (web)
            {
                var host = new DarlingWebHostService(
                    new TypedLogger<DarlingWebHostService>(log), new WebRuntimeState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache());
                try
                {
                    Assert.True(await TryStartAsync(host, config, port), log.Joined);
                    return (log, await CanConnectAsync(IPAddress.Loopback, port), await CanConnectAsync(lan!, port));
                }
                finally
                {
                    await host.DisposeFailedStartAsync();
                }
            }

            var mcpHost = new DarlingMcpHostService(new TypedLogger<DarlingMcpHostService>(log), new McpRuntimeState(), new MonitoredServerRegistryState());
            try
            {
                Assert.True(await TryStartAsync(mcpHost, config, port), log.Joined);
                return (log, await CanConnectAsync(IPAddress.Loopback, port), await CanConnectAsync(lan!, port));
            }
            finally
            {
                await mcpHost.DisposeFailedStartAsync();
            }
        }
        finally
        {
            Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", previousContainer);
        }
    }

    private static PostgresConfig Unreachable(bool web, bool ownerNamesUser)
    {
        var closed = ClosedPort();
        var dedicated = $"Host=127.0.0.1;Port={closed};Username=dashboard;Password=dash-pw;Database=darlingtest";
        return new PostgresConfig
        {
            Managed = false,
            ConnectionString = ownerNamesUser
                ? $"Host=127.0.0.1;Port={closed};Username=darling;Password=x;Database=darlingtest"
                : $"Host=127.0.0.1;Port={closed};Database=darlingtest",
            WebConnectionString = web ? dedicated : null,
            McpConnectionString = web ? null : dedicated,
        };
    }

    /// <summary>The host start that a refused probe or an owner string with no user leaves with no network listener: the loopback address answers
    /// and the machine's network address does not, and the Critical line is the one for that reason, on both hosts.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task AHostThatRefusesItsSurfaceLogin_BindsNoNetworkListener(bool web, bool ownerNamesUser)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var (log, loopback, network) = await StartHostAsync(web, Unreachable(web, ownerNamesUser));

        Assert.True(loopback, "the loopback listener must be up");
        Assert.False(network, "no network listener may be bound");

        /* Control: the same dial reaches a listener that does bind this machine's network address, so a dial that fails for another reason
           (a firewall, a closed adapter) cannot make the check above pass. */
        var lan = LanAddress()!;
        using var control = new TcpListener(lan, 0);
        control.Start();
        Assert.True(await CanConnectAsync(lan, ((IPEndPoint)control.LocalEndpoint).Port), "the dial must reach a listener on this machine's network address");

        var refusal = ownerNamesUser ? "could not be checked first" : DarlingStoreLogins.OwnerUserUnknownText(surface);
        Assert.Contains(log.Lines, l => l.StartsWith("Critical:", StringComparison.Ordinal) && l.Contains(refusal, StringComparison.Ordinal));
    }

    /* ---- The probe's own paths that need no store ---- */

    /// <summary>A cancellation that is not the stop token (a connect that is cancelled from inside) is a failed probe with its class, and does not
    /// escape the host start.</summary>
    [Fact]
    public async Task ACancellationThatIsNotTheStopToken_IsAFailedProbe_NotAnEscapingCancellation()
    {
        var postgres = OwnStore(Owner, webConnectionString: Dedicated);

        var result = await DarlingStoreLogins.ProbeSurfaceLoginAsync(
            DarlingStoreLogins.Surface.Web, postgres, CancellationToken.None, openConnection: (_, _) => throw new OperationCanceledException());

        Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Failed, result.Verdict);
        Assert.Equal(nameof(OperationCanceledException), result.ErrorClass);
    }

    /// <summary>A string that names no user cannot be compared with session_user: refused as failed, and nothing is connected.</summary>
    [Fact]
    public async Task AProbeOfAStringThatNamesNoUser_IsFailed_WithoutConnecting()
    {
        var postgres = OwnStore(Owner, webConnectionString: OwnerWithNoUser);
        var connected = false;

        var result = await DarlingStoreLogins.ProbeSurfaceLoginAsync(
            DarlingStoreLogins.Surface.Web, postgres, CancellationToken.None, openConnection: (_, _) => { connected = true; return Task.CompletedTask; });

        Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Failed, result.Verdict);
        Assert.Contains("names no user", result.ErrorClass, StringComparison.Ordinal);
        Assert.False(connected);
    }

    [Fact]
    public void NpgsqlDefaultUser_IsPguserWhenItIsSet_ElseTheOperatingSystemUser()
    {
        Assert.Equal("from-env", DarlingStoreLogins.NpgsqlDefaultUser(name => name == "PGUSER" ? "from-env" : null, "os-user"));
        Assert.Equal("os-user", DarlingStoreLogins.NpgsqlDefaultUser(_ => null, "os-user"));
        Assert.Equal("os-user", DarlingStoreLogins.NpgsqlDefaultUser(_ => "", "os-user"));
    }

    /* ---- One read of the login reference per start: a file rewritten after the probe is not served ---- */

    [Theory]
    [MemberData(nameof(Surfaces))]
    public async Task ALoginFileRewrittenAfterTheProbe_IsNotServed_AndTheNextStartChecksTheNewLogin(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        const string checkedString = "Host=pg.example;Database=darling;Username=dashboard;Password=checked-secret";
        const string rewrittenString = "Host=pg.example;Database=darling;Username=postgres;Password=rewritten-secret";
        var path = Path.Combine(Path.GetTempPath(), $"darling-9894-login-{Guid.NewGuid():N}");
        var previousContainer = Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER");
        Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", null);
        try
        {
            await File.WriteAllTextAsync(path, checkedString);
            var postgres = OwnStore(Owner, webConnectionString: web ? $"file:{path}" : null, mcpConnectionString: web ? null : $"file:{path}");
            var probed = new DarlingStoreLogins.LoginProbeResult(
                DarlingStoreLogins.LoginProbeVerdict.Unprivileged, LoginSha256: DarlingStoreLogins.LoginSha256(checkedString));

            /* Control: the file is what the probe checked, so the pool gets that login. */
            var unchanged = new CapturingTestLogger();
            Assert.Equal(checkedString, await DarlingStoreLogins.ResolveUnmanagedAsync(surface, postgres, unchanged, CancellationToken.None, exposed: true, probed: probed));
            Assert.Equal(0, unchanged.CountAtLevel(LogLevel.Critical));

            /* The file is rewritten between the probe and the pool: no login is served, and the Critical names the change, not a password. */
            await File.WriteAllTextAsync(path, rewrittenString);
            var changed = new CapturingTestLogger();
            Assert.Null(await DarlingStoreLogins.ResolveUnmanagedAsync(surface, postgres, changed, CancellationToken.None, exposed: true, probed: probed));
            Assert.Equal(1, changed.CountAtLevel(LogLevel.Critical));
            Assert.Contains(changed.Lines, l => l.StartsWith("Critical:", StringComparison.Ordinal) && l.Contains("changed while the service was starting", StringComparison.Ordinal));
            Assert.DoesNotContain("rewritten-secret", changed.Joined, StringComparison.Ordinal);

            /* A surface that is not exposed has nothing to check, and the next start's probe holds the new login. */
            Assert.Equal(rewrittenString, await DarlingStoreLogins.ResolveUnmanagedAsync(surface, postgres, new CapturingTestLogger(), CancellationToken.None, exposed: false, probed: probed));
            var nextProbe = new DarlingStoreLogins.LoginProbeResult(
                DarlingStoreLogins.LoginProbeVerdict.Unprivileged, LoginSha256: DarlingStoreLogins.LoginSha256(rewrittenString));
            Assert.Equal(rewrittenString, await DarlingStoreLogins.ResolveUnmanagedAsync(surface, postgres, new CapturingTestLogger(), CancellationToken.None, exposed: true, probed: nextProbe));
        }
        finally
        {
            Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", previousContainer);
            File.Delete(path);
        }
    }

    /// <summary>An exposed surface outside a container is served only a login the probe found Unprivileged: no result, a Privileged one that carries
    /// a matching hash, and a Failed one each leave the surface without a listener, so a host that drops the argument cannot expose an unchecked login.
    /// A surface that is not exposed (the metrics port passes neither) is unchanged.</summary>
    [Theory]
    [MemberData(nameof(Surfaces))]
    public async Task AnExposedSurfaceOutsideAContainer_IsNotServedUnlessTheProbeFoundTheLoginUnprivileged(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var postgres = OwnStore(Owner, webConnectionString: web ? Dedicated : null, mcpConnectionString: web ? null : Dedicated);
        var hash = DarlingStoreLogins.LoginSha256(Dedicated);
        var previousContainer = Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER");
        Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", null);
        try
        {
            async Task<(string? Login, int Critical)> ResolveAsync(bool exposed, DarlingStoreLogins.LoginProbeResult? probed)
            {
                var logger = new CapturingTestLogger();
                var login = await DarlingStoreLogins.ResolveUnmanagedAsync(surface, postgres, logger, CancellationToken.None, exposed, probed);
                return (login, logger.CountAtLevel(LogLevel.Critical));
            }

            Assert.Equal((null, 1), await ResolveAsync(exposed: true, probed: null));
            Assert.Equal((null, 1), await ResolveAsync(exposed: true, new DarlingStoreLogins.LoginProbeResult(DarlingStoreLogins.LoginProbeVerdict.Privileged, LoginSha256: hash)));
            Assert.Equal((null, 1), await ResolveAsync(exposed: true, new DarlingStoreLogins.LoginProbeResult(DarlingStoreLogins.LoginProbeVerdict.Failed, "x", hash)));

            /* The controls: the probe found it Unprivileged and it is the login the pool resolved, or the surface is not exposed. */
            Assert.Equal((Dedicated, 0), await ResolveAsync(exposed: true, new DarlingStoreLogins.LoginProbeResult(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, LoginSha256: hash)));
            Assert.Equal((Dedicated, 0), await ResolveAsync(exposed: false, probed: null));
        }
        finally
        {
            Environment.SetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER", previousContainer);
        }
    }

    /// <summary>A probe result that is printed (a log line, an exception message) shows the verdict and the error class, never the hash of the login's string.</summary>
    [Fact]
    public void AProbeResult_PrintsItsVerdictAndErrorClass_NeverTheLoginHash()
    {
        var hash = DarlingStoreLogins.LoginSha256(Dedicated);
        var printed = new DarlingStoreLogins.LoginProbeResult(DarlingStoreLogins.LoginProbeVerdict.Privileged, "NpgsqlException", hash).ToString();

        Assert.DoesNotContain(hash, printed, StringComparison.Ordinal);
        Assert.Contains("Privileged", printed, StringComparison.Ordinal);
        Assert.Contains("NpgsqlException", printed, StringComparison.Ordinal);
    }

    /* ---- A probe that does not answer, and a stop that interrupts it ---- */

    /// <summary>A listener that accepts and then goes quiet, standing in for a store that does not answer. With <c>answerStartup</c> it speaks just
    /// enough of the PostgreSQL protocol to finish the connection (authentication OK, ready for query) and then never answers a command.</summary>
    private sealed class QuietStore : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly CancellationTokenSource _stop = new();
        private readonly bool _answerStartup;

        public QuietStore(bool answerStartup)
        {
            _answerStartup = answerStartup;
            _listener.Start();
            _ = Task.Run(AcceptAsync);
        }

        public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

        private async Task AcceptAsync()
        {
            try
            {
                while (!_stop.IsCancellationRequested)
                {
                    var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                    _ = Task.Run(() => ServeAsync(client));
                }
            }
            catch (Exception)
            {
                /* stopped */
            }
        }

        private static byte[] Message(char type, byte[] body)
        {
            var bytes = new byte[5 + body.Length];
            bytes[0] = (byte)type;
            BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(1, 4), 4 + body.Length);
            body.CopyTo(bytes, 5);
            return bytes;
        }

        private static byte[] ParameterStatus(string name, string value) =>
            Message('S', System.Text.Encoding.ASCII.GetBytes(name + "\0" + value + "\0"));

        private async Task ServeAsync(TcpClient client)
        {
            using var owned = client;
            try
            {
                var stream = client.GetStream();
                var buffer = new byte[8192];
                var read = await stream.ReadAsync(buffer, _stop.Token);
                if (_answerStartup && read >= 8 && BinaryPrimitives.ReadInt32BigEndian(buffer.AsSpan(4, 4)) == 196608)
                {
                    var reply = new List<byte>();
                    reply.AddRange(Message('R', new byte[4]));
                    foreach (var (name, value) in new[] { ("server_version", "16.0"), ("client_encoding", "UTF8"), ("integer_datetimes", "on"),
                        ("standard_conforming_strings", "on"), ("DateStyle", "ISO, MDY"), ("TimeZone", "UTC") })
                    {
                        reply.AddRange(ParameterStatus(name, value));
                    }

                    reply.AddRange(Message('K', new byte[] { 0, 0, 0, 1, 0, 0, 0, 1 }));
                    reply.AddRange(Message('Z', new byte[] { (byte)'I' }));
                    await stream.WriteAsync(reply.ToArray(), _stop.Token);
                }

                while (await stream.ReadAsync(buffer, _stop.Token) > 0)
                {
                    /* never answers */
                }
            }
            catch (Exception)
            {
                /* the probe gave up, or the store stopped */
            }
        }

        public void Dispose()
        {
            _stop.Cancel();
            _listener.Stop();
            _stop.Dispose();
        }
    }

    private static string QuietConnectionString(QuietStore store) =>
        $"Host=127.0.0.1;Port={store.Port};Username=dashboard;Password=dash-pw;Database=darling;SSL Mode=Disable;"
        + "Server Compatibility Mode=NoTypeLoading;Cancellation Timeout=100";

    /// <summary>A store that never answers the connect, and one that connects and never answers the command, are each a failed probe within the
    /// probe's own bound, never an exception.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AProbeThatTimesOut_IsAFailedProbe_AndNeverThrows(bool answerStartup)
    {
        using var store = new QuietStore(answerStartup);
        var postgres = OwnStore(Owner, webConnectionString: QuietConnectionString(store));

        var result = await DarlingStoreLogins.ProbeSurfaceLoginAsync(
            DarlingStoreLogins.Surface.Web, postgres, TestContext.Current.CancellationToken, timeoutSeconds: 1);

        Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Failed, result.Verdict);
        Assert.False(string.IsNullOrEmpty(result.ErrorClass));
    }

    /// <summary>The stop token cancelling the probe is the one cancellation that propagates: the service is stopping, so no verdict is made.</summary>
    [Fact]
    public async Task AStopToken_AlreadyCancelled_PropagatesTheCancellation_NotAVerdict()
    {
        using var store = new QuietStore(answerStartup: false);
        var postgres = OwnStore(Owner, webConnectionString: QuietConnectionString(store));
        using var stop = new CancellationTokenSource();
        await stop.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            DarlingStoreLogins.ProbeSurfaceLoginAsync(DarlingStoreLogins.Surface.Web, postgres, stop.Token));
    }

    /* ---- A container: two strings that name no user run as the same user ---- */

    [Theory]
    [MemberData(nameof(Surfaces))]
    public void InAContainer_ASurfaceStringAndAnOwnerStringThatBothNameNoUser_RunAsTheOwner(bool web)
    {
        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        const string noUser = "Host=pg.example;Database=darling";

        void Report(string configured, string owner, CapturingTestLogger logger)
        {
            DarlingStoreLogins.ResetContainerExposureLogForTests();
            DarlingStoreLogins.ReportContainerExposureOnOwnerLogin(
                surface, new DarlingStoreLogins.StoreLogin(configured, DarlingStoreLogins.LoginSource.Configured, null), owner,
                exposed: true, inContainer: true, logger);
        }

        var bothNoUser = new CapturingTestLogger();
        Report(noUser, noUser, bothNoUser);
        Assert.Equal(1, bothNoUser.CountAtLevel(LogLevel.Critical));
        Assert.NotNull(DarlingStoreLogins.ConfiguredLoginWarning(surface, noUser, noUser, verdict: null));

        /* A string that names a user is not the owner's, and a string that names none beside an owner that names another user than the one
           Npgsql defaults to is not the owner's either. */
        const string otherOwner = "Host=pg.example;Database=darling;Username=not-the-default-user-9894";
        var named = new CapturingTestLogger();
        Report(Dedicated, noUser, named);
        Assert.Equal(0, named.CountAtLevel(LogLevel.Critical));
        var unnamed = new CapturingTestLogger();
        Report(noUser, otherOwner, unnamed);
        Assert.Equal(0, unnamed.CountAtLevel(LogLevel.Critical));
        Assert.Null(DarlingStoreLogins.ConfiguredLoginWarning(surface, noUser, otherOwner, verdict: null));

        /* A string that names no user logs in as Npgsql's default user: beside an owner that names that user it is the owner. */
        var defaultUser = DarlingStoreLogins.NpgsqlDefaultUser();
        Assert.False(string.IsNullOrEmpty(defaultUser));
        var ownerIsDefault = $"Host=pg.example;Database=darling;Username={defaultUser}";
        var asDefault = new CapturingTestLogger();
        Report(noUser, ownerIsDefault, asDefault);
        Assert.Equal(1, asDefault.CountAtLevel(LogLevel.Critical));
        Assert.NotNull(DarlingStoreLogins.ConfiguredLoginWarning(surface, noUser, ownerIsDefault, verdict: null));

        /* The same user is still the owner. */
        var same = new CapturingTestLogger();
        Report(Owner, Owner, same);
        Assert.Equal(1, same.CountAtLevel(LogLevel.Critical));
    }

    /* ---- Item 2 against a real store ---- */

    /// <summary>The probe against a real server: a superuser and a member of the owner role are refused whatever their names, and a login that
    /// is neither passes, through the same decision a host start takes. A login the store refuses is a failed probe.</summary>
    [Fact]
    public async Task TheProbe_RefusesASuperuserAndAnOwnerRoleMember_AndPassesALeastPrivilegeLogin()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var superName = "probe_super_" + suffix;
        var memberName = "probe_member_" + suffix;
        var webName = "probe_web_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var ownerNameCommand = owner.CreateCommand("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'config'"))
            {
                var ownerName = (string)(await ownerNameCommand.ExecuteScalarAsync(ct))!;
                await using var create = owner.CreateCommand(
                    $"CREATE ROLE {superName} LOGIN SUPERUSER PASSWORD '{password}'; "
                    + $"CREATE ROLE {memberName} LOGIN NOSUPERUSER PASSWORD '{password}'; GRANT \"{ownerName}\" TO {memberName}; "
                    + $"CREATE ROLE {webName} LOGIN NOSUPERUSER PASSWORD '{password}'");
                await create.ExecuteNonQueryAsync(ct);
            }

            string As(string user, string pw) => new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = user,
                Password = pw,
                Pooling = false,
            }.ConnectionString;

            async Task<(DarlingHostBinding.BindDecision Bind, DarlingStoreLogins.LoginProbeResult? Probe)> HostStartAsync(string surfaceLogin)
            {
                var postgres = OwnStore(Owner, webConnectionString: surfaceLogin);
                return await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
                    DarlingStoreLogins.Surface.Web, postgres, inContainer: false,
                    ResolveFor(DarlingStoreLogins.Surface.Web, postgres, inContainer: false), ct);
            }

            var superuser = await HostStartAsync(As(superName, password));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, superuser.Probe?.Verdict);
            Assert.Equal(DarlingHostBinding.BindReason.LoginPrivileged, superuser.Bind.Reason);
            Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, superuser.Bind.Mode);

            var member = await HostStartAsync(As(memberName, password));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, member.Probe?.Verdict);
            Assert.Equal(DarlingHostBinding.BindReason.LoginPrivileged, member.Bind.Reason);

            var web = await HostStartAsync(As(webName, password));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, web.Probe?.Verdict);
            Assert.Equal(DarlingHostBinding.BindReason.NetworkExposed, web.Bind.Reason);
            Assert.Equal(DarlingHostBinding.BindMode.NetworkAndLoopback, web.Bind.Mode);

            /* A login the store refuses (no such role) is a failed probe with the SQLSTATE class, never the password. */
            var refused = await HostStartAsync(As("probe_missing_" + suffix, password));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Failed, refused.Probe?.Verdict);
            Assert.Equal(DarlingHostBinding.BindReason.LoginProbeFailed, refused.Bind.Reason);
            Assert.False(string.IsNullOrEmpty(refused.Probe?.ErrorClass));
            Assert.DoesNotContain(password, refused.Probe?.ErrorClass ?? "", StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var drop = new NpgsqlCommand($"DROP ROLE IF EXISTS {superName}; DROP ROLE IF EXISTS {memberName}; DROP ROLE IF EXISTS {webName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>The attributes and memberships that outrank the grants a surface's login is held to, and how the probe's answers combine: every one
    /// refuses on its own, CREATEROLE refuses only before PostgreSQL 16, and a plain login passes on any version.</summary>
    [Theory]
    [InlineData(false, false, false, false, false, 150000, false)]
    [InlineData(false, false, false, false, false, 170000, false)]
    [InlineData(false, true, false, false, false, 170000, true)]
    [InlineData(false, false, false, false, true, 150000, true)]
    [InlineData(false, false, false, false, true, 170000, true)]
    [InlineData(false, false, false, true, false, 150000, true)]
    [InlineData(false, false, false, true, false, 159999, true)]
    [InlineData(false, false, false, true, false, 160000, false)]
    [InlineData(false, false, false, true, false, 170000, false)]
    [InlineData(false, false, false, true, true, 170000, true)]
    public void ReplicationAlwaysRefuses_AndCreateRoleRefusesOnlyBeforePostgres16(
        bool superuser, bool outrankingMember, bool sessionUserDiffers, bool createsRoles, bool replicates, int serverVersionNum, bool expectedPrivileged) =>
        Assert.Equal(
            expectedPrivileged,
            DarlingStoreLogins.ClassifyLoginProbe(superuser, outrankingMember, sessionUserDiffers, createsRoles, replicates, serverVersionNum).Verdict
                == DarlingStoreLogins.LoginProbeVerdict.Privileged);

    /// <summary>The kinds the live case below runs: each predefined role the probe names, a group role that has BYPASSRLS, one that is a superuser,
    /// a group that owns the database, and a login with REPLICATION.</summary>
    public static IEnumerable<object[]> OutrankingKinds() =>
        DarlingStoreLogins.LoginProbeOutrankingRoles
            .Concat(new[] { "bypassrls_group", "superuser_group", "database_owner", "replication_login" })
            .Select(kind => new object[] { kind });

    /// <summary>Each kind of login the repo's roles script defines as outranking the surface's grants, plus REPLICATION: a login holding it is
    /// refused, whatever its name, and each case first proves on the login's own connection that the grant took hold, so a refusal cannot be a
    /// grant that never landed. The login is otherwise a plain NOSUPERUSER one that the first live test shows is passed.</summary>
    [Theory]
    [MemberData(nameof(OutrankingKinds))]
    public async Task TheProbe_RefusesALoginThatHoldsWhatOutranksTheGrants_InEachKind(string kind)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var loginName = "probe_k_login_" + suffix;
        var groupName = "probe_k_group_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            var database = new NpgsqlConnectionStringBuilder(scratch.ConnectionString).Database!;
            var (setup, proof) = kind switch
            {
                "bypassrls_group" => (
                    $"CREATE ROLE {groupName} NOLOGIN BYPASSRLS; GRANT {groupName} TO {loginName}",
                    $"SELECT pg_catalog.pg_has_role(current_user, '{groupName}', 'MEMBER') AND (SELECT rolbypassrls FROM pg_catalog.pg_roles WHERE rolname = '{groupName}')"),
                "superuser_group" => (
                    $"CREATE ROLE {groupName} NOLOGIN SUPERUSER; GRANT {groupName} TO {loginName}",
                    $"SELECT pg_catalog.pg_has_role(current_user, '{groupName}', 'MEMBER') AND (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = '{groupName}')"),
                "database_owner" => (
                    $"CREATE ROLE {groupName} NOLOGIN; ALTER DATABASE \"{database}\" OWNER TO {groupName}; GRANT {groupName} TO {loginName}",
                    "SELECT pg_catalog.pg_has_role(current_user, (SELECT datdba FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()), 'MEMBER')"),
                "replication_login" => (
                    $"ALTER ROLE {loginName} REPLICATION",
                    "SELECT rolreplication FROM pg_catalog.pg_roles WHERE rolname = current_user"),
                _ => (
                    $"GRANT {kind} TO {loginName}",
                    $"SELECT pg_catalog.pg_has_role(current_user, '{kind}', 'MEMBER')"),
            };

            await using (var create = owner.CreateCommand(
                $"CREATE ROLE {loginName} LOGIN NOSUPERUSER NOREPLICATION PASSWORD '{password}'"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = loginName,
                Password = password,
                Pooling = false,
            }.ConnectionString;
            var postgres = OwnStore(Owner, webConnectionString: connectionString);

            /* The control: before the grant the same login passes, so the refusal below is the grant. */
            var before = await DarlingStoreLogins.ProbeSurfaceLoginAsync(DarlingStoreLogins.Surface.Web, postgres, ct);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, before.Verdict);

            await using (var grant = owner.CreateCommand(setup))
            {
                await grant.ExecuteNonQueryAsync(ct);
            }

            await using (var login = NpgsqlDataSource.Create(connectionString))
            await using (var proveCommand = login.CreateCommand(proof))
            {
                Assert.True((bool)(await proveCommand.ExecuteScalarAsync(ct))!, $"the {kind} grant did not take hold on the login's own connection, so a verdict proves nothing.");
            }

            var start = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
                DarlingStoreLogins.Surface.Web, postgres, inContainer: false,
                ResolveFor(DarlingStoreLogins.Surface.Web, postgres, inContainer: false), ct);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, start.Probe?.Verdict);
            Assert.Equal(DarlingHostBinding.BindReason.LoginPrivileged, start.Bind.Reason);
            Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, start.Bind.Mode);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                /* The database-owner kind hands the database to the group role, and a role that owns one cannot be dropped: reassign it first. */
                var hasGroup = kind is "bypassrls_group" or "superuser_group" or "database_owner";
                await using var drop = new NpgsqlCommand(
                    (hasGroup ? $"REASSIGN OWNED BY {groupName} TO CURRENT_USER; DROP OWNED BY {groupName}; DROP ROLE IF EXISTS {groupName}; " : "")
                    + $"DROP ROLE IF EXISTS {loginName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>The kinds the live case below runs (#9894): each way a login can reach the stored connection secrets or a role the owner guard names
    /// that the five predefined roles and the owner arm of the first probe tests do not cover.</summary>
    public static IEnumerable<object[]> SecretReaderKinds() =>
        new[]
        {
            "admin_grants", "table_select", "column_select", "noinherit_member_of_admin_grants", "two_hop_predefined_role",
            "second_table_owner_member", "owner_string_role_member",
        }.Select(kind => new object[] { kind });

    /// <summary>A login that can read the carve's secret columns is refused whatever its name, whichever way it got the right, and each case first
    /// proves on the login's own connection that the grant took hold, so a refusal cannot be a grant that never landed. The cases are a role holding
    /// exactly what the managed <c>admin</c> role holds (replayed from the shipped provisioning SQL, so a login named <c>admin</c> is this case), a table
    /// grant, a column grant, a member that does not inherit, a chain of two memberships, the owner of a second <c>config</c> table, and the role the
    /// owner's connection string names.
    /// <para>The two-hop case is the one that fails if <c>'MEMBER'</c> is changed to <c>'USAGE'</c> in the membership column of the probe's SQL: the login
    /// does not inherit from the middle role, so only a MEMBER test (the login can <c>SET ROLE</c> down the chain) sees the predefined role at the end.
    /// The chain ends at <c>pg_execute_server_program</c>, which reads no table, and the proof shows that no role in it can read a carved column, so the
    /// secret-column check cannot refuse it and only the membership column can. The control before each grant is the same login passing, and the
    /// owner-string case runs it while no role of that name exists, which is no match.</para></summary>
    [Theory]
    [MemberData(nameof(SecretReaderKinds))]
    public async Task TheProbe_RefusesALoginThatCanReadTheStoredSecrets_InEachKind(string kind)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var loginName = "probe_r_login_" + suffix;
        var midName = "probe_r_mid_" + suffix;
        var groupName = "probe_r_group_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            var doesNotInherit = kind is "noinherit_member_of_admin_grants" or "two_hop_predefined_role";
            await using (var create = owner.CreateCommand(
                $"CREATE ROLE {loginName} LOGIN NOSUPERUSER NOREPLICATION {(doesNotInherit ? "NOINHERIT" : "INHERIT")} PASSWORD '{password}'"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = loginName,
                Password = password,
                Pooling = false,
            }.ConnectionString;
            var ownerString = kind == "owner_string_role_member"
                ? $"Host=pg.example;Database=darling;Username={groupName};Password=owner-secret"
                : Owner;
            var postgres = OwnStore(ownerString, webConnectionString: connectionString);

            var before = await DarlingStoreLogins.ProbeSurfaceLoginAsync(DarlingStoreLogins.Surface.Web, postgres, ct);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, before.Verdict);

            var setup = new List<string>();
            string proof;
            switch (kind)
            {
                case "admin_grants":
                    setup.AddRange(ViewerGrantReplay.StatementsFor(loginName, scratch.DatabaseName, "admin"));
                    proof = "SELECT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'encrypted_password', 'SELECT') "
                        + "AND pg_catalog.has_column_privilege(current_user, 'config.config_notification', 'slack_url', 'SELECT')";
                    break;
                case "table_select":
                    setup.Add($"GRANT USAGE ON SCHEMA config TO {loginName}");
                    setup.Add($"GRANT SELECT ON config.config_monitored_servers TO {loginName}");
                    proof = "SELECT pg_catalog.has_table_privilege(current_user, 'config.config_monitored_servers', 'SELECT')";
                    break;
                case "column_select":
                    setup.Add($"GRANT USAGE ON SCHEMA config TO {loginName}");
                    setup.Add($"GRANT SELECT (signing_key) ON config.config_notification TO {loginName}");
                    proof = "SELECT pg_catalog.has_column_privilege(current_user, 'config.config_notification', 'signing_key', 'SELECT') "
                        + "AND NOT pg_catalog.has_table_privilege(current_user, 'config.config_notification', 'SELECT')";
                    break;
                case "noinherit_member_of_admin_grants":
                    setup.Add($"CREATE ROLE {groupName} NOLOGIN");
                    setup.Add($"GRANT USAGE ON SCHEMA config TO {loginName}");
                    setup.AddRange(ViewerGrantReplay.StatementsFor(groupName, scratch.DatabaseName, "admin"));
                    setup.Add($"GRANT {groupName} TO {loginName}");
                    proof = $"SELECT pg_catalog.pg_has_role(current_user, '{groupName}', 'MEMBER') AND NOT pg_catalog.pg_has_role(current_user, '{groupName}', 'USAGE') "
                        + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'encrypted_password', 'SELECT') "
                        + $"AND pg_catalog.has_column_privilege('{groupName}', 'config.config_monitored_servers', 'encrypted_password', 'SELECT')";
                    break;
                case "two_hop_predefined_role":
                    setup.Add($"CREATE ROLE {midName} NOLOGIN");
                    setup.Add($"GRANT USAGE ON SCHEMA config TO {loginName}");
                    setup.Add($"GRANT {midName} TO {loginName}");
                    setup.Add($"GRANT pg_execute_server_program TO {midName}");
                    proof = "SELECT pg_catalog.pg_has_role(current_user, 'pg_execute_server_program', 'MEMBER') AND NOT pg_catalog.pg_has_role(current_user, 'pg_execute_server_program', 'USAGE') "
                        + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'encrypted_password', 'SELECT') "
                        + $"AND NOT pg_catalog.has_column_privilege('{midName}', 'config.config_monitored_servers', 'encrypted_password', 'SELECT') "
                        + "AND NOT pg_catalog.has_column_privilege('pg_execute_server_program', 'config.config_monitored_servers', 'encrypted_password', 'SELECT')";
                    break;
                case "second_table_owner_member":
                    /* server_tags holds no secret column, so only the owner arm can refuse this login. */
                    setup.Add($"CREATE ROLE {groupName} NOLOGIN");
                    setup.Add($"GRANT USAGE ON SCHEMA config TO {loginName}");
                    setup.Add($"GRANT {groupName} TO CURRENT_USER");
                    setup.Add($"ALTER TABLE config.server_tags OWNER TO {groupName}");
                    setup.Add($"GRANT {groupName} TO {loginName}");
                    proof = $"SELECT pg_catalog.pg_has_role(current_user, '{groupName}', 'MEMBER') "
                        + $"AND (SELECT pg_catalog.pg_get_userbyid(relowner) = '{groupName}' FROM pg_catalog.pg_class WHERE oid = 'config.server_tags'::pg_catalog.regclass) "
                        + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'encrypted_password', 'SELECT')";
                    break;
                default:
                    /* The owner string's role owns nothing and holds nothing: only the name arm can refuse this login. */
                    setup.Add($"CREATE ROLE {groupName} NOLOGIN");
                    setup.Add($"GRANT {groupName} TO {loginName}");
                    proof = $"SELECT pg_catalog.pg_has_role(current_user, '{groupName}', 'MEMBER')";
                    break;
            }

            foreach (var statement in setup)
            {
                await using var grant = owner.CreateCommand(statement);
                await grant.ExecuteNonQueryAsync(ct);
            }

            await using (var login = NpgsqlDataSource.Create(connectionString))
            await using (var proveCommand = login.CreateCommand(proof))
            {
                Assert.True((bool)(await proveCommand.ExecuteScalarAsync(ct))!, $"the {kind} grant did not take hold on the login's own connection, so a verdict proves nothing.");
            }

            var start = await DarlingHostBinding.ResolveBindWithLoginProbeAsync(
                DarlingStoreLogins.Surface.Web, postgres, inContainer: false,
                ResolveFor(DarlingStoreLogins.Surface.Web, postgres, inContainer: false), ct);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, start.Probe?.Verdict);
            Assert.Equal(DarlingHostBinding.BindReason.LoginPrivileged, start.Bind.Reason);
            Assert.Equal(DarlingHostBinding.BindMode.LoopbackOnly, start.Bind.Mode);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                /* The second-table kind hands a table to the group role, and a role that owns one cannot be dropped: reassign it first. */
                var drops = string.Concat(new[] { loginName, midName, groupName }.Select(role =>
                    $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = '{role}') THEN "
                    + $"REASSIGN OWNED BY {role} TO CURRENT_USER; DROP OWNED BY {role}; DROP ROLE {role}; END IF; END $$; "));
                await using var drop = new NpgsqlCommand(drops, cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>The roles <c>tools/provision-roles.sql</c> creates for the two network-facing surfaces still pass: the carve gives <c>web</c> and
    /// <c>mcp</c> column SELECT on the non-secret columns only, so neither can read a secret column and the probe has nothing to refuse. Each role's
    /// grants are replayed from the shipped provisioning SQL, and the case first proves on the login's own connection that the carve landed (it reads a
    /// non-secret column, and not a secret one), so a pass is not a role that holds nothing at all. The probe also passes a store that lacks one of the
    /// carve's tables and one of its columns (a missing one is no match, never an error), and still refuses a login that reads a secret column there.</summary>
    [Theory]
    [InlineData("web")]
    [InlineData("mcp")]
    public async Task TheProbe_PassesTheWebAndMcpRolesAsProvisioned_EvenOnAStoreThatLacksACarvedTableOrColumn(string managedRole)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var provisionedName = "probe_p_" + managedRole + "_" + suffix;
        var readerName = "probe_p_reader_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var create = owner.CreateCommand(
                $"CREATE ROLE {provisionedName} LOGIN NOSUPERUSER PASSWORD '{password}'; CREATE ROLE {readerName} LOGIN NOSUPERUSER PASSWORD '{password}'; "
                + $"GRANT SELECT (encrypted_password) ON config.config_monitored_servers TO {readerName}"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            foreach (var statement in ViewerGrantReplay.StatementsFor(provisionedName, scratch.DatabaseName, managedRole))
            {
                await using var grant = owner.CreateCommand(statement);
                await grant.ExecuteNonQueryAsync(ct);
            }

            string As(string user) => new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = user,
                Password = password,
                Pooling = false,
            }.ConnectionString;

            await using (var login = NpgsqlDataSource.Create(As(provisionedName)))
            await using (var proveCommand = login.CreateCommand(
                "SELECT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'name', 'SELECT') "
                + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'encrypted_password', 'SELECT') "
                + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_command', 'args_json', 'SELECT') "
                + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_notification', 'slack_url', 'SELECT')"))
            {
                Assert.True((bool)(await proveCommand.ExecuteScalarAsync(ct))!, $"the {managedRole} carve did not land on the login's own connection, so a pass proves nothing.");
            }

            Task<DarlingStoreLogins.LoginProbeResult> ProbeAsync(string user) =>
                DarlingStoreLogins.ProbeSurfaceLoginAsync(DarlingStoreLogins.Surface.Web, OwnStore(Owner, webConnectionString: As(user)), ct);

            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, (await ProbeAsync(provisionedName)).Verdict);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, (await ProbeAsync(readerName)).Verdict);

            /* A store without one of the carve's tables and without one of its columns: the lookup finds no row for them, and the rest still decides. */
            await using (var lack = owner.CreateCommand(
                "DROP TABLE config.config_command CASCADE; ALTER TABLE config.config_notification DROP COLUMN previous_signing_key CASCADE"))
            {
                await lack.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, (await ProbeAsync(provisionedName)).Verdict);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, (await ProbeAsync(readerName)).Verdict);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var drop = new NpgsqlCommand(
                    $"DROP OWNED BY {provisionedName}; DROP ROLE IF EXISTS {provisionedName}; DROP OWNED BY {readerName}; DROP ROLE IF EXISTS {readerName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>A login with CREATEROLE: refused before PostgreSQL 16, where it can grant itself pg_read_all_data or any role that is not a
    /// superuser, and passed from 16 on, where it needs ADMIN OPTION on a role to grant it. The expected verdict follows the server's own version,
    /// so the split is proved on whichever server the suite runs against.</summary>
    [Fact]
    public async Task TheProbe_RefusesACreateRoleLoginOnlyBeforePostgres16()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var loginName = "probe_cr_login_" + Guid.NewGuid().ToString("N")[..8];
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var create = owner.CreateCommand($"CREATE ROLE {loginName} LOGIN NOSUPERUSER CREATEROLE PASSWORD '{password}'"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = loginName,
                Password = password,
                Pooling = false,
            }.ConnectionString;
            await using (var login = NpgsqlDataSource.Create(connectionString))
            await using (var proveCommand = login.CreateCommand("SELECT rolcreaterole FROM pg_catalog.pg_roles WHERE rolname = current_user"))
            {
                Assert.True((bool)(await proveCommand.ExecuteScalarAsync(ct))!, "the login does not hold CREATEROLE, so a verdict proves nothing.");
            }

            int serverVersionNum;
            await using (var versionCommand = owner.CreateCommand("SELECT current_setting('server_version_num')::int"))
            {
                serverVersionNum = (int)(await versionCommand.ExecuteScalarAsync(ct))!;
            }

            var result = await DarlingStoreLogins.ProbeSurfaceLoginAsync(
                DarlingStoreLogins.Surface.Web, OwnStore(Owner, webConnectionString: connectionString), ct);
            Assert.Equal(
                serverVersionNum < DarlingStoreLogins.LoginProbeCreateRoleScopedFromVersionNum
                    ? DarlingStoreLogins.LoginProbeVerdict.Privileged
                    : DarlingStoreLogins.LoginProbeVerdict.Unprivileged,
                result.Verdict);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var drop = new NpgsqlCommand($"DROP ROLE IF EXISTS {loginName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>A login whose session is switched to a low role at connect, in each of the three forms: <c>Options=-c role=...</c> on a superuser
    /// (the session user is a superuser), the same on a member of the owner role (the session user is a member while the connected role is not),
    /// and <c>Options=-c session_authorization=...</c> on a superuser (both names show the low role, and the session can switch back). Each is
    /// refused, and the same low role connecting as itself passes, so the refusals are the switch and not the role.</summary>
    [Fact]
    public async Task TheProbe_RefusesASessionSwitchedToALowRole_InEachForm()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var superName = "probe_sw_super_" + suffix;
        var memberName = "probe_sw_member_" + suffix;
        var lowName = "probe_sw_low_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var ownerNameCommand = owner.CreateCommand("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'config'"))
            {
                var ownerName = (string)(await ownerNameCommand.ExecuteScalarAsync(ct))!;
                await using var create = owner.CreateCommand(
                    $"CREATE ROLE {superName} LOGIN SUPERUSER PASSWORD '{password}'; "
                    + $"CREATE ROLE {lowName} LOGIN NOSUPERUSER PASSWORD '{password}'; "
                    + $"CREATE ROLE {memberName} LOGIN NOSUPERUSER PASSWORD '{password}'; GRANT \"{ownerName}\" TO {memberName}; GRANT {lowName} TO {memberName}");
                await create.ExecuteNonQueryAsync(ct);
            }

            /* Each case proves its own switch took hold before the probe asks: after the connect (and the statement, for the session
               authorization form) the connected role is the low one, so a refusal cannot come from the login being a superuser as it stands. */
            async Task<DarlingStoreLogins.LoginProbeVerdict> ProbeAsync(string user, string? options, string? switchStatement)
            {
                var builder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = user, Password = password, Pooling = false };
                if (options is not null)
                {
                    builder.Options = options;
                }

                string? connectedAs = null;
                string? sessionAs = null;
                var result = await DarlingStoreLogins.ProbeSurfaceLoginAsync(
                    DarlingStoreLogins.Surface.Web, OwnStore(Owner, webConnectionString: builder.ConnectionString), ct,
                    openConnection: async (connection, token) =>
                    {
                        await connection.OpenAsync(token);
                        if (switchStatement is not null)
                        {
                            await using var switchCommand = new NpgsqlCommand(switchStatement, connection);
                            await switchCommand.ExecuteNonQueryAsync(token);
                        }

                        await using var who = new NpgsqlCommand("SELECT current_user::text, session_user::text", connection);
                        await using var reader = await who.ExecuteReaderAsync(token);
                        Assert.True(await reader.ReadAsync(token));
                        connectedAs = reader.GetString(0);
                        sessionAs = reader.GetString(1);
                    });
                if (user != lowName)
                {
                    Assert.Equal(lowName, connectedAs);
                }

                Assert.Equal(switchStatement is null ? user : lowName, sessionAs ?? "");
                return result.Verdict;
            }

            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, await ProbeAsync(lowName, null, null));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, await ProbeAsync(superName, $"-c role={lowName}", null));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, await ProbeAsync(memberName, $"-c role={lowName}", null));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, await ProbeAsync(superName, null, $"SET SESSION AUTHORIZATION {lowName}"));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var drop = new NpgsqlCommand($"DROP ROLE IF EXISTS {memberName}; DROP ROLE IF EXISTS {superName}; DROP ROLE IF EXISTS {lowName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>The probe against a real server, for the logins the first live test does not reach: a login whose role is switched at connect (the
    /// session login is a superuser while the connected role is not), a member of the role that owns a store table when another role owns the
    /// schema, and a store with no config schema or none of its tables.</summary>
    [Fact]
    public async Task TheProbe_RefusesASwitchedSuperuserAndATableOwnerMember_AndFailsWithoutTheConfigTables()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var switchedName = "probe_switched_" + suffix;
        var limitedName = "probe_limited_" + suffix;
        var tableOwnerName = "probe_tblown_" + suffix;
        var tableMemberName = "probe_tblmem_" + suffix;
        var plainName = "probe_plain_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var empty = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var create = owner.CreateCommand(
                $"CREATE ROLE {limitedName} NOLOGIN NOSUPERUSER; "
                + $"CREATE ROLE {switchedName} LOGIN SUPERUSER PASSWORD '{password}'; ALTER ROLE {switchedName} SET role = {limitedName}; "
                + $"CREATE ROLE {tableOwnerName} NOLOGIN; GRANT {tableOwnerName} TO CURRENT_USER; "
                + $"CREATE ROLE {tableMemberName} LOGIN NOSUPERUSER PASSWORD '{password}'; GRANT {tableOwnerName} TO {tableMemberName}; "
                + $"CREATE ROLE {plainName} LOGIN NOSUPERUSER PASSWORD '{password}'"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            string As(NpgsqlConnectionStringBuilder from, string user) => new NpgsqlConnectionStringBuilder(from.ConnectionString)
            {
                Username = user,
                Password = password,
                Pooling = false,
            }.ConnectionString;
            var storeBuilder = new NpgsqlConnectionStringBuilder(scratch.ConnectionString);

            Task<DarlingStoreLogins.LoginProbeResult> ProbeAsync(string surfaceLogin) =>
                DarlingStoreLogins.ProbeSurfaceLoginAsync(
                    DarlingStoreLogins.Surface.Web, OwnStore(Owner, webConnectionString: surfaceLogin), ct);

            /* A login that connects as a limited role but started as a superuser (it can SET ROLE back). */
            var switched = await ProbeAsync(As(storeBuilder, switchedName));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, switched.Verdict);

            /* A login that is neither passes, so the refusals above are not a probe that refuses everything. */
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, (await ProbeAsync(As(storeBuilder, plainName))).Verdict);

            /* A member of the role that owns a store table, while another role owns the config schema. */
            await using (var move = owner.CreateCommand($"ALTER TABLE config.config_monitored_servers OWNER TO {tableOwnerName}"))
            {
                await move.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Privileged, (await ProbeAsync(As(storeBuilder, tableMemberName))).Verdict);
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Unprivileged, (await ProbeAsync(As(storeBuilder, plainName))).Verdict);

            /* No config schema (a store the migrations never reached), and a config schema without the table: no row, so a failed probe. */
            var noSchema = await ProbeAsync(As(new NpgsqlConnectionStringBuilder(empty.ConnectionString), plainName));
            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Failed, noSchema.Verdict);
            await using (var drop = owner.CreateCommand("DROP TABLE config.config_monitored_servers CASCADE"))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(DarlingStoreLogins.LoginProbeVerdict.Failed, (await ProbeAsync(As(storeBuilder, plainName))).Verdict);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var drop = new NpgsqlCommand(
                    $"DROP OWNED BY {tableOwnerName}; DROP ROLE IF EXISTS {switchedName}; DROP ROLE IF EXISTS {tableMemberName}; DROP ROLE IF EXISTS {plainName}; "
                    + $"DROP ROLE IF EXISTS {tableOwnerName}; DROP ROLE IF EXISTS {limitedName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>A started host keeps no network listener for a superuser login, and binds one for a least-privilege login, on both hosts, against a
    /// real store (the second half is the control: the check that finds no listener must be able to find one).</summary>
    [Theory]
    [MemberData(nameof(Surfaces))]
    public async Task AHostStart_BindsNoNetworkListenerForASuperuserLogin_AndOneForALeastPrivilegeLogin(bool web)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live login probe test (it mints its own scratch database and logins).");

        var surface = web ? DarlingStoreLogins.Surface.Web : DarlingStoreLogins.Surface.Mcp;
        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var superName = "probe_hsuper_" + suffix;
        var plainName = "probe_hplain_" + suffix;
        var password = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var create = owner.CreateCommand(
                $"CREATE ROLE {superName} LOGIN SUPERUSER PASSWORD '{password}'; CREATE ROLE {plainName} LOGIN NOSUPERUSER PASSWORD '{password}'"))
            {
                await create.ExecuteNonQueryAsync(ct);
            }

            /* The least-privilege login holds what the surface's managed role holds (#9894): column SELECT on the non-secret columns of the carved tables, so the
               secret-column check has to pass it, and the listener this test looks for is the real login's. */
            foreach (var statement in ViewerGrantReplay.StatementsFor(plainName, scratch.DatabaseName, web ? "web" : "mcp"))
            {
                await using var grant = owner.CreateCommand(statement);
                await grant.ExecuteNonQueryAsync(ct);
            }

            await using (var login = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = plainName, Password = password, Pooling = false }.ConnectionString))
            await using (var proveCommand = login.CreateCommand(
                "SELECT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'name', 'SELECT') "
                + "AND NOT pg_catalog.has_column_privilege(current_user, 'config.config_monitored_servers', 'encrypted_password', 'SELECT')"))
            {
                Assert.True((bool)(await proveCommand.ExecuteScalarAsync(ct))!, "the managed role's carve did not land on the login's own connection.");
            }

            PostgresConfig Store(string user)
            {
                var login = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = user, Password = password, Pooling = false }.ConnectionString;
                return new PostgresConfig
                {
                    Managed = false,
                    ConnectionString = scratch.ConnectionString,
                    WebConnectionString = web ? login : null,
                    McpConnectionString = web ? null : login,
                };
            }

            var privileged = await StartHostAsync(web, Store(superName));
            Assert.True(privileged.LoopbackReachable, "the loopback listener must be up");
            Assert.False(privileged.NetworkReachable, "a superuser login must leave no network listener");
            Assert.Contains(privileged.Log.Lines, l => l.StartsWith("Critical:", StringComparison.Ordinal)
                && l.Contains(DarlingStoreLogins.PrivilegedLoginText(surface), StringComparison.Ordinal));

            var unprivileged = await StartHostAsync(web, Store(plainName));
            Assert.True(unprivileged.NetworkReachable, "a least-privilege login is exposed, and this check must see the listener: " + unprivileged.Log.Joined);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var drop = new NpgsqlCommand($"DROP ROLE IF EXISTS {superName}; DROP OWNED BY {plainName}; DROP ROLE IF EXISTS {plainName}", cleanup);
                await drop.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }
}
