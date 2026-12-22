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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6476: <c>--test-connection</c> and <c>--add-server</c> test a Windows-authentication server as the person at the console, not as the
/// service. These run the code both verbs run: the per-target loop (<see cref="DarlingCliCommands.ProbeTargetsAsync"/>), the queue
/// wait that asks the running service, and the flag parsing and password prompt of <c>--add-server</c>. The service and the in-process
/// probe are stood in, so no SQL Server and no store is needed.
/// </summary>
public sealed class DarlingServiceConnectionTestTests
{
    private const string Console_ = @"CONSOLE\erik";

    private static MonitoredServer Windows(string host = "sql01") => new() { Name = host, Host = host, Auth = "integrated" };

    private static MonitoredServer SqlLogin(string host = "sql02") => new() { Name = host, Host = host, Auth = "sql", Username = "darling_monitor" };

    private static ConnectionProbeResult Good(string facts = "SQL Server 2019") =>
        new(true, 15, 3, facts, false, false, false, true, null);

    private static ConnectionProbeResult Bad(string error) =>
        new(false, 0, 0, null, false, false, false, false, error);

    private sealed class FakeTester : DarlingServiceConnectionTest.IServiceConnectionTester
    {
        private readonly DarlingServiceConnectionTest.ServiceTestOutcome _outcome;

        public FakeTester(DarlingServiceConnectionTest.ServiceTestOutcome outcome) => _outcome = outcome;

        public int Calls { get; private set; }

        public Task<DarlingServiceConnectionTest.ServiceTestOutcome> TestAsync(MonitoredServer server, CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(_outcome);
        }
    }

    private sealed class ConsoleProbe
    {
        private readonly ConnectionProbeResult _result;

        public ConsoleProbe(ConnectionProbeResult result) => _result = result;

        public int Calls { get; private set; }

        public Task<ConnectionProbeResult> RunAsync(MonitoredServer server, CancellationToken cancellationToken)
        {
            Calls++;
            return Task.FromResult(_result);
        }
    }

    [Fact]
    public async Task AWindowsServerTheServiceAnswersFor_IsTestedByTheService_AndTheConsoleProbeIsNotRun()
    {
        var tester = new FakeTester(new(Good("SQL Server 2022"), null));
        var console = new ConsoleProbe(Good("SQL Server 2019"));
        var output = new StringWriter();

        var ok = await DarlingCliCommands.ProbeTargetsAsync(
            new[] { Windows() }, output, tester, console.RunAsync, windowsHost: true, Console_, CancellationToken.None);

        Assert.True(ok);
        Assert.Equal(1, tester.Calls);
        Assert.Equal(0, console.Calls);
        var text = output.ToString();
        Assert.Contains("[PASS] sql01", text, StringComparison.Ordinal);
        Assert.Contains("Tested by the running service", text, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE LOGIN", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AServiceSideLoginFailure_FailsTheTest_EvenWhenTheConsoleUserCouldConnect()
    {
        var tester = new FakeTester(new(Bad("Login failed for user 'NT SERVICE\\PerformanceMonitor Darling'."), null));
        var console = new ConsoleProbe(Good());
        var output = new StringWriter();

        var ok = await DarlingCliCommands.ProbeTargetsAsync(
            new[] { Windows() }, output, tester, console.RunAsync, windowsHost: true, Console_, CancellationToken.None);

        Assert.False(ok);
        Assert.Equal(0, console.Calls);
        Assert.Contains("[FAIL] sql01: Login failed for user 'NT SERVICE", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task WhenTheServiceCannotBeAsked_TheConsoleTestSaysWhoseIdentityItUsed_AndTheLoginToGrant()
    {
        var tester = new FakeTester(new(null, "The service is not running (Stopped), so it could not be asked."));
        var console = new ConsoleProbe(Good());
        var output = new StringWriter();

        var ok = await DarlingCliCommands.ProbeTargetsAsync(
            new[] { Windows() }, output, tester, console.RunAsync, windowsHost: true, Console_, CancellationToken.None);

        Assert.True(ok);
        Assert.Equal(1, console.Calls);
        var text = output.ToString();
        Assert.Contains("[PASS] sql01", text, StringComparison.Ordinal);
        Assert.Contains(@"ran as CONSOLE\erik", text, StringComparison.Ordinal);
        Assert.Contains("does not prove the service can connect", text, StringComparison.Ordinal);
        Assert.Contains("The service is not running (Stopped)", text, StringComparison.Ordinal);
        Assert.Contains(@"CREATE LOGIN [NT SERVICE\PerformanceMonitor Darling] FROM WINDOWS", text, StringComparison.Ordinal);
        Assert.Contains("--test-connection", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ANoServiceTester_StillSaysTheResultIsForTheConsoleUser()
    {
        var console = new ConsoleProbe(Bad("Cannot open database"));
        var output = new StringWriter();

        var ok = await DarlingCliCommands.ProbeTargetsAsync(
            new[] { Windows() }, output, serviceTester: null, console.RunAsync, windowsHost: true, Console_, CancellationToken.None);

        Assert.False(ok);
        var text = output.ToString();
        Assert.Contains("[FAIL] sql01: Cannot open database", text, StringComparison.Ordinal);
        Assert.Contains(@"ran as CONSOLE\erik", text, StringComparison.Ordinal);
        Assert.Contains("failure here does not prove it cannot", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ASqlLoginServer_IsProbedAsBefore_WithNoIdentityNote_AndTheServiceIsNeverAsked()
    {
        var tester = new FakeTester(new(Good(), null));
        var console = new ConsoleProbe(Good());
        var output = new StringWriter();

        var ok = await DarlingCliCommands.ProbeTargetsAsync(
            new[] { SqlLogin() }, output, tester, console.RunAsync, windowsHost: true, Console_, CancellationToken.None);

        Assert.True(ok);
        Assert.Equal(0, tester.Calls);
        Assert.Equal(1, console.Calls);
        Assert.DoesNotContain("NOTE", output.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task OffWindows_NoIdentityNoteIsPrinted()
    {
        var console = new ConsoleProbe(Good());
        var output = new StringWriter();

        await DarlingCliCommands.ProbeTargetsAsync(
            new[] { Windows() }, output, serviceTester: null, console.RunAsync, windowsHost: false, "erik", CancellationToken.None);

        Assert.DoesNotContain("NOTE", output.ToString(), StringComparison.Ordinal);
    }

    /// <summary>A queue that answers with a canned row after a number of reads (never, when null) and records what was done to it.</summary>
    private sealed class FakeQueue : DarlingServiceConnectionTest.IServiceCommandPlane
    {
        private readonly (string Status, string? ResultStatus, string? ResultJson)? _reply;
        private readonly int _readsBeforeReply;
        private int _reads;

        public FakeQueue((string Status, string? ResultStatus, string? ResultJson)? reply, int readsBeforeReply = 1)
        {
            _reply = reply;
            _readsBeforeReply = readsBeforeReply;
        }

        public Exception? ReadFault { get; init; }

        /// <summary>What a cancel answers: false is a row the service already claimed.</summary>
        public bool RowStillPending { get; init; } = true;

        public List<string> Enqueued { get; } = new();

        public List<long> Cancelled { get; } = new();

        public List<long> Deleted { get; } = new();

        public Task<long> EnqueueAsync(string commandType, string argsJson, CancellationToken cancellationToken)
        {
            Assert.Equal("test_connect", commandType);
            Enqueued.Add(argsJson);
            return Task.FromResult((long)Enqueued.Count);
        }

        public Task<(string Status, string? ResultStatus, string? ResultJson)?> ReadAsync(long commandId, CancellationToken cancellationToken)
        {
            _reads++;
            if (ReadFault is not null)
            {
                return Task.FromException<(string, string?, string?)?>(ReadFault);
            }

            return Task.FromResult<(string, string?, string?)?>(
                _reply is not null && _reads >= _readsBeforeReply ? _reply : ("pending", null, null));
        }

        public Task<bool> CancelPendingAsync(long commandId, CancellationToken cancellationToken)
        {
            Cancelled.Add(commandId);
            return Task.FromResult(RowStillPending);
        }

        public Task DeleteAsync(long commandId, CancellationToken cancellationToken)
        {
            Deleted.Add(commandId);
            return Task.CompletedTask;
        }
    }

    private static DarlingServiceConnectionTest.QueuedServiceConnectionTester Tester(FakeQueue queue, string state, TimeSpan? budget = null) =>
        new(queue, _ => Task.FromResult(state), budget ?? TimeSpan.FromSeconds(5), pollInterval: TimeSpan.FromMilliseconds(5));

    [Fact]
    public async Task ARunningService_IsAsked_ThePayloadCarriesNoPassword_AndTheAnsweredRowIsDeleted()
    {
        var (status, json) = DarlingCommandExecutor.MapProbeResult(Good("SQL Server 2022") with { ConnectedDatabase = "master", MachineIdentity = "SQL01" });
        var queue = new FakeQueue(("succeeded", status, json), readsBeforeReply: 3);

        var outcome = await Tester(queue, "Running").TestAsync(Windows(), CancellationToken.None);

        Assert.True(outcome.Answered);
        Assert.True(outcome.Probe!.Success);
        Assert.Equal(15, outcome.Probe.MajorVersion);
        Assert.Equal("master", outcome.Probe.ConnectedDatabase);
        Assert.Equal("SQL01", outcome.Probe.MachineIdentity);
        Assert.Single(queue.Enqueued);
        Assert.Contains("\"sql01\"", queue.Enqueued[0], StringComparison.Ordinal);
        Assert.Contains("\"password\":null", queue.Enqueued[0], StringComparison.Ordinal);
        Assert.Contains("\"encryptedPassword\":null", queue.Enqueued[0], StringComparison.Ordinal);
        Assert.Equal(new long[] { 1 }, queue.Deleted);
        Assert.Empty(queue.Cancelled);
    }

    [Fact]
    public async Task TheServiceReadsTheQueuedServer_AsTheSameServer()
    {
        var queue = new FakeQueue(("succeeded", "connected", "{\"success\":true}"));
        await Tester(queue, "Running").TestAsync(Windows("sql09"), CancellationToken.None);

        /* The service's own plan for the row: a probe of the server the argument names. */
        var plan = DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(1, "test_connect", null, queue.Enqueued[0], "cli"));
        Assert.Equal(CommandKind.Probe, plan.Kind);
    }

    [Fact]
    public async Task AServiceFailure_ComesBackAsTheFailureText()
    {
        var (status, json) = DarlingCommandExecutor.MapProbeResult(Bad("Login failed for user X"));
        var queue = new FakeQueue(("failed", status, json));

        var outcome = await Tester(queue, "Running").TestAsync(Windows(), CancellationToken.None);

        Assert.True(outcome.Answered);
        Assert.False(outcome.Probe!.Success);
        Assert.Equal("Login failed for user X", outcome.Probe.Error);
    }

    [Theory]
    [InlineData("Stopped")]
    [InlineData("not installed (or status unavailable)")]
    public async Task AServiceThatIsNotRunning_IsNotAsked_SoTheInstallersPreflightDoesNotWait(string state)
    {
        var queue = new FakeQueue(null);
        var tester = Tester(queue, state);

        var first = await tester.TestAsync(Windows(), CancellationToken.None);
        var second = await tester.TestAsync(Windows("sql03"), CancellationToken.None);

        Assert.False(first.Answered);
        Assert.False(second.Answered);
        Assert.Contains("not running", first.NotAnsweredReason, StringComparison.Ordinal);
        Assert.Empty(queue.Enqueued);
    }

    [Theory]
    [InlineData(true, "request was cancelled")]
    [InlineData(false, "may be running it or may have run it")]
    public async Task AStoreErrorWhileWaiting_IsNotAnswered_CancelsTheRow_AndIsNotAskedAgain(bool rowStillPending, string expected)
    {
        var queue = new FakeQueue(null) { ReadFault = new TimeoutException("the store read timed out"), RowStillPending = rowStillPending };
        var tester = Tester(queue, "Running");

        var first = await tester.TestAsync(Windows(), CancellationToken.None);
        var second = await tester.TestAsync(Windows("sql03"), CancellationToken.None);

        Assert.False(first.Answered);
        Assert.Contains("the store read timed out", first.NotAnsweredReason, StringComparison.Ordinal);
        Assert.Contains(expected, first.NotAnsweredReason, StringComparison.Ordinal);
        Assert.False(second.Answered);
        Assert.Single(queue.Enqueued);
        Assert.Equal(new long[] { 1 }, queue.Cancelled);
    }

    [Fact]
    public async Task ARunningServiceThatNeverAnswers_HasItsRowCancelled_AndIsNotAskedAgain()
    {
        var queue = new FakeQueue(null);
        var tester = Tester(queue, "Running", budget: TimeSpan.FromMilliseconds(60));

        var first = await tester.TestAsync(Windows(), CancellationToken.None);
        var second = await tester.TestAsync(Windows("sql03"), CancellationToken.None);

        Assert.False(first.Answered);
        Assert.Contains("did not answer", first.NotAnsweredReason, StringComparison.Ordinal);
        Assert.False(second.Answered);
        Assert.Single(queue.Enqueued);
        Assert.Equal(new long[] { 1 }, queue.Cancelled);
        Assert.Empty(queue.Deleted);
    }

    [Fact]
    public void AReplyWithNoReadableBody_IsAFailureThatNamesTheStatus()
    {
        var probe = DarlingServiceConnectionTest.ParseReply("refused", "not json");

        Assert.False(probe.Success);
        Assert.Contains("refused", probe.Error, StringComparison.Ordinal);
    }

    [Fact]
    public void TheFlags_BuildOneEntry_AndAWindowsServerIsNeverAskedForAPassword()
    {
        var asked = 0;
        var (json, problem) = DarlingCliCommands.BuildAddServerJson(
            new DarlingCliCommands.AddServerFlags(Host: "sql01", DisplayName: "Prod", Auth: "windows"),
            _ => { asked++; return "x"; });

        Assert.Null(problem);
        Assert.Equal(0, asked);
        Assert.Equal("""[{"host":"sql01","display_name":"Prod","auth":"windows"}]""", json);
    }

    [Fact]
    public void ASqlLogin_IsAskedForItsPasswordOnce_ThePasswordRidesOnlyInTheRequestText_AndIsNeverWrittenToTheOutput()
    {
        var prompts = new List<string>();
        var (json, problem) = DarlingCliCommands.BuildAddServerJson(
            new DarlingCliCommands.AddServerFlags(Host: "sql02", Auth: "SQL", Username: "darling_monitor"),
            label => { prompts.Add(label); return "S3cret!pw"; });

        Assert.Null(problem);
        Assert.Single(prompts);
        Assert.Equal("Password for darling_monitor: ", prompts[0]);
        Assert.DoesNotContain("S3cret", prompts[0], StringComparison.Ordinal);
        Assert.Contains("\"password\":\"S3cret!pw\"", json, StringComparison.Ordinal);
        Assert.Contains("\"username\":\"darling_monitor\"", json, StringComparison.Ordinal);
    }

    [Fact]
    public void ASqlLoginWithNoPasswordTyped_AddsNothing()
    {
        var (json, problem) = DarlingCliCommands.BuildAddServerJson(
            new DarlingCliCommands.AddServerFlags(Host: "sql02", Auth: "sql", Username: "u"), _ => string.Empty);

        Assert.Null(json);
        Assert.Contains("No password was entered", problem, StringComparison.Ordinal);
    }

    [Fact]
    public void ASqlLoginWithNoUsername_IsRefusedBeforeAnyPrompt()
    {
        var asked = false;
        var (json, problem) = DarlingCliCommands.BuildAddServerJson(
            new DarlingCliCommands.AddServerFlags(Host: "sql02", Auth: "sql"), _ => { asked = true; return "x"; });

        Assert.Null(json);
        Assert.False(asked);
        Assert.Contains("--username", problem, StringComparison.Ordinal);
    }

    [Fact]
    public void TheArgumentGrammar_TakesFlagsInBothSpellings_AndAConfigPath()
    {
        var ok = DarlingCliCommands.TryParseAddServerArgs(
            new[] { "C:\\x\\darling.json", "--host", "sql01", "--auth=sql", "--login", "svc", "--name", "Prod" },
            out var config, out var flags, out var error);

        Assert.True(ok);
        Assert.Null(error);
        Assert.Equal("C:\\x\\darling.json", config);
        Assert.Equal(new DarlingCliCommands.AddServerFlags("sql01", "Prod", "sql", "svc"), flags);
        Assert.True(flags.Any);
    }

    /* --grant-script takes "integrated", --add-server took only "windows": the same word now works on both, and reaches the shared
       server rules as Windows authentication. */
    [Theory]
    [InlineData("windows", "windows")]
    [InlineData("integrated", "windows")]
    [InlineData("Integrated", "windows")]
    [InlineData("sql", "sql")]
    public void TheAuthWords_WindowsAndIntegrated_AreTheSameOnTheAddServerVerb(string word, string expected)
    {
        Assert.True(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "sql01", "--auth", word }, out _, out var flags, out var error));
        Assert.Null(error);
        Assert.Equal(expected, flags.Auth);

        var (json, problem) = DarlingCliCommands.BuildAddServerJson(flags with { Username = "svc" }, _ => "pw");
        Assert.Null(problem);
        Assert.NotNull(json);
        Assert.Null(DarlingMcpServerAdminTools.ResolveAuth(flags.Auth).Error);
    }

    [Fact]
    public void NoArguments_IsTheStdinFormAsBefore()
    {
        Assert.True(DarlingCliCommands.TryParseAddServerArgs(Array.Empty<string>(), out var config, out var flags, out _));
        Assert.Null(config);
        Assert.False(flags.Any);
    }

    [Theory]
    [InlineData("--password")]
    [InlineData("--password=hunter2")]
    [InlineData("--PWD")]
    public void ThereIsNoPasswordFlag_AndTheRefusalNeverEchoesTheValue(string flag)
    {
        var ok = DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "sql01", flag, "hunter2" }, out _, out _, out var error);

        Assert.False(ok);
        Assert.Contains("no password flag", error, StringComparison.Ordinal);
        Assert.DoesNotContain("hunter2", error, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("--bogus")]
    [InlineData("--host")]
    public void AnUnknownOrValuelessFlag_IsRefused(string flag)
    {
        Assert.False(DarlingCliCommands.TryParseAddServerArgs(new[] { flag }, out _, out _, out var error));
        Assert.NotNull(error);
    }

    /* #9750: --port reaches the add core as the entry's "port", the same field and the same check the JSON form uses. */
    [Theory]
    [InlineData("--port", "5433", 5433)]
    [InlineData("--PORT", "1", 1)]
    [InlineData("--port=65535", null, 65535)]
    public void APort_IsTakenInBothSpellings_AndRidesInTheEntryAsThePortTheJsonFormTakes(string flag, string? value, int expected)
    {
        var args = value is null ? new[] { "--host", "pg01", "--engine", "postgres", flag } : new[] { "--host", "pg01", "--engine", "postgres", flag, value };

        Assert.True(DarlingCliCommands.TryParseAddServerArgs(args, out _, out var flags, out var error));
        Assert.Null(error);
        Assert.Equal(expected, flags.Port);

        var (json, problem) = DarlingCliCommands.BuildAddServerJson(flags with { Auth = "windows" }, _ => "pw");
        Assert.Null(problem);
        var entry = Assert.IsType<System.Text.Json.Nodes.JsonObject>(System.Text.Json.Nodes.JsonNode.Parse(json!)!.AsArray()[0]);
        var (port, portError) = DarlingMcpServerAdminTools.ResolvePort(entry);
        Assert.Null(portError);
        Assert.Equal(expected, port);
    }

    /* #9893: the flags form reaches the same trust_server_certificate the JSON form sets. The entry goes through the add core's own parse,
       so the setting asserted is the one a registered server would carry. */
    [Theory]
    [InlineData(true, "--trust-server-certificate")]
    [InlineData(true, "--trust-server-certificate=true")]
    [InlineData(true, "--trust-server-certificate", "true")]
    [InlineData(false, "--trust-server-certificate=false")]
    [InlineData(false, "--trust-server-certificate", "false")]
    [InlineData(false)]
    public void TheTrustFlag_RegistersTheServerWithTheTrustSettingTheFlagGave(bool expected, params string[] trustArgs)
    {
        string[] args = ["--host", "sql01", "--auth", "windows", .. trustArgs];

        Assert.True(DarlingCliCommands.TryParseAddServerArgs(args, out _, out var flags, out var error));
        Assert.Null(error);

        var (json, problem) = DarlingCliCommands.BuildAddServerJson(flags, _ => "pw");
        Assert.Null(problem);
        var (entries, invalid, whole) = DarlingMcpServerAdminTools.ParseRequest(json!);
        Assert.Null(whole);
        Assert.Empty(invalid);
        Assert.Equal(expected, Assert.Single(entries).ProbeConfig.TrustServerCertificate);
    }

    [Fact]
    public void TheTrustFlag_DoesNotSwallowTheNextFlag_AndAloneCountsAsFlags()
    {
        Assert.True(DarlingCliCommands.TryParseAddServerArgs(
            new[] { "--trust-server-certificate", "--host", "sql01", "--auth", "sql", "--username", "u" }, out _, out var flags, out var error));
        Assert.Null(error);
        Assert.Equal(new DarlingCliCommands.AddServerFlags("sql01", null, "sql", "u", TrustServerCertificate: true), flags);

        Assert.True(new DarlingCliCommands.AddServerFlags(TrustServerCertificate: false).Any);
    }

    [Fact]
    public void TheTrustFlagWithAValueThatIsNotTrueOrFalse_IsRefusedWithAPlainMessage()
    {
        Assert.False(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "sql01", "--trust-server-certificate=yes" }, out _, out _, out var error));
        Assert.Contains("--trust-server-certificate takes true or false", error, StringComparison.Ordinal);
    }

    /* #9893: the three connection flags Lite's add takes reach the entry the add core parses, as the JSON form's own keys. */
    [Theory]
    [InlineData("Optional", "--encrypt-mode", "optional")]
    [InlineData("Mandatory", "--encrypt-mode=MANDATORY")]
    [InlineData("Strict", "--encrypt-mode", "Strict")]
    [InlineData("Mandatory")]
    public void TheEncryptModeFlag_RegistersTheServerWithTheModeTheFlagGave(string expected, params string[] encryptArgs)
    {
        string[] args = ["--host", "sql01", "--auth", "windows", .. encryptArgs];

        Assert.True(DarlingCliCommands.TryParseAddServerArgs(args, out _, out var flags, out var error));
        Assert.Null(error);

        var (json, problem) = DarlingCliCommands.BuildAddServerJson(flags, _ => "pw");
        Assert.Null(problem);
        var (entries, invalid, whole) = DarlingMcpServerAdminTools.ParseRequest(json!);
        Assert.Null(whole);
        Assert.Empty(invalid);
        Assert.Equal(expected, Assert.Single(entries).ProbeConfig.EncryptMode);
    }

    [Theory]
    [InlineData(true, "--read-only-intent")]
    [InlineData(true, "--read-only-intent=true")]
    [InlineData(false, "--read-only-intent", "false")]
    [InlineData(false)]
    public void TheReadOnlyIntentFlag_RegistersTheServerWithTheSettingTheFlagGave(bool expected, params string[] intentArgs)
    {
        string[] args = ["--host", "sql01", "--auth", "windows", .. intentArgs];

        Assert.True(DarlingCliCommands.TryParseAddServerArgs(args, out _, out var flags, out var error));
        Assert.Null(error);

        var (json, problem) = DarlingCliCommands.BuildAddServerJson(flags, _ => "pw");
        Assert.Null(problem);
        var (entries, invalid, whole) = DarlingMcpServerAdminTools.ParseRequest(json!);
        Assert.Null(whole);
        Assert.Empty(invalid);
        Assert.Equal(expected, Assert.Single(entries).ProbeConfig.ReadOnlyIntent);
    }

    [Theory]
    [InlineData(true, "--multi-subnet-failover")]
    [InlineData(true, "--multi-subnet-failover=true")]
    [InlineData(false, "--multi-subnet-failover", "false")]
    [InlineData(false)]
    public void TheMultiSubnetFailoverFlag_RegistersTheServerWithTheSettingTheFlagGave(bool expected, params string[] failoverArgs)
    {
        string[] args = ["--host", "sql01", "--auth", "windows", .. failoverArgs];

        Assert.True(DarlingCliCommands.TryParseAddServerArgs(args, out _, out var flags, out var error));
        Assert.Null(error);

        var (json, problem) = DarlingCliCommands.BuildAddServerJson(flags, _ => "pw");
        Assert.Null(problem);
        var (entries, invalid, whole) = DarlingMcpServerAdminTools.ParseRequest(json!);
        Assert.Null(whole);
        Assert.Empty(invalid);
        Assert.Equal(expected, Assert.Single(entries).ProbeConfig.MultiSubnetFailover);
    }

    [Fact]
    public void TheConnectionFlags_DoNotSwallowTheNextFlag_AndAnyOneCountsAsFlags()
    {
        Assert.True(DarlingCliCommands.TryParseAddServerArgs(
            new[] { "--read-only-intent", "--multi-subnet-failover", "--encrypt-mode", "strict", "--host", "sql01", "--auth", "sql", "--username", "u" },
            out _, out var flags, out var error));
        Assert.Null(error);
        Assert.Equal(
            new DarlingCliCommands.AddServerFlags("sql01", null, "sql", "u", EncryptMode: "Strict", ReadOnlyIntent: true, MultiSubnetFailover: true), flags);

        Assert.True(new DarlingCliCommands.AddServerFlags(EncryptMode: "Optional").Any);
        Assert.True(new DarlingCliCommands.AddServerFlags(ReadOnlyIntent: false).Any);
        Assert.True(new DarlingCliCommands.AddServerFlags(MultiSubnetFailover: false).Any);
    }

    [Theory]
    [InlineData("--read-only-intent=yes")]
    [InlineData("--multi-subnet-failover=1")]
    [InlineData("--encrypt-mode=required")]
    [InlineData("--encrypt-mode=")]
    public void AConnectionFlagWithAValueItDoesNotTake_IsRefusedAndNoServerIsAdded(string badArg)
    {
        Assert.False(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "sql01", badArg }, out _, out _, out var error));
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Fact]
    public void TheEncryptModeFlagWithNoValue_IsRefusedAsNeedingOne()
    {
        Assert.False(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "sql01", "--encrypt-mode", "--auth", "sql" }, out _, out _, out var error));
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Fact]
    public void NoPort_LeavesThePortOutOfTheEntry_AndAPortAloneCountsAsFlags()
    {
        Assert.True(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "pg01" }, out _, out var flags, out _));
        Assert.Null(flags.Port);
        var (json, _) = DarlingCliCommands.BuildAddServerJson(flags with { Auth = "windows" }, _ => "pw");
        Assert.DoesNotContain("port", json, StringComparison.Ordinal);

        Assert.True(new DarlingCliCommands.AddServerFlags(Port: 5432).Any);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("65536")]
    [InlineData("99999999999")]
    [InlineData("-5")]
    [InlineData("abc")]
    [InlineData("54.32")]
    [InlineData("5,432")]
    [InlineData("0x1538")]
    [InlineData("")]
    public void APortOutsideOneTo65535_OrNotAWholeNumber_IsRefusedWithAPlainMessage(string value)
    {
        Assert.False(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "pg01", "--port=" + value }, out _, out _, out var error));
        Assert.Contains("--port needs a whole number from 1 to 65535", error, StringComparison.Ordinal);
    }

    [Fact]
    public void APortFlagWithNoValue_IsRefusedLikeEveryOtherFlag()
    {
        Assert.False(DarlingCliCommands.TryParseAddServerArgs(new[] { "--host", "pg01", "--port" }, out _, out _, out var error));
        Assert.Contains("--port needs a value", error, StringComparison.Ordinal);
    }

    [Fact]
    public async Task FlagsWithNoHost_FailOnTheErrorStream_WithoutReadingStdinOrTouchingTheStore()
    {
        var output = new StringWriter();
        var error = new StringWriter();

        var exit = await DarlingCliCommands.AddServerAsync(
            null, new ThrowingReader(), output, error, CancellationToken.None,
            flags: new DarlingCliCommands.AddServerFlags(Auth: "sql", Username: "u"));

        Assert.Equal(1, exit);
        Assert.Contains("--host is required", error.ToString(), StringComparison.Ordinal);
    }

    private sealed class ThrowingReader : TextReader
    {
        public override string ReadToEnd() => throw new InvalidOperationException("stdin must not be read when flags name the server");

        public override string? ReadLine() => throw new InvalidOperationException("stdin must not be read when flags name the server");
    }
}
