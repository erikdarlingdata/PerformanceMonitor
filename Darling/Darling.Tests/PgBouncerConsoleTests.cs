using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using Fake = Darling.Tests.FakePgBouncer;

namespace Darling.Tests;

/// <summary>The PgBouncer console client against a scripted server, on every platform.</summary>
public class PgBouncerConsoleTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    internal static PgBouncerConsoleOptions Options(FakePgBouncer server, PgBouncerTlsMode tls = PgBouncerTlsMode.Optional) =>
        new("127.0.0.1", server.Port, "stats", "s3cret-Pa55", tls);

    private static Task<PgBouncerReading> ReadAsync(FakePgBouncer server, params PgBouncerCommand[] commands) =>
        PgBouncerConsole.ReadAsync(Options(server), commands, Ct);

    [Fact]
    public void Scram_AnswersTheRfc7677Example()
    {
        var scram = new ScramSha256("pencil", "rOprNGfwEbeRWgbNEkqO", "user");
        Assert.Equal("n,,n=user,r=rOprNGfwEbeRWgbNEkqO", scram.ClientFirst());

        var final = scram.ClientFinal("r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096");

        Assert.Equal(
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=", final);
        Assert.True(scram.VerifyServerFinal("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="));
        Assert.False(scram.VerifyServerFinal("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G5="));
    }

    [Theory]
    [InlineData("r=somethingElse123,s=c2FsdA==,i=4096")]
    [InlineData("r=abc,s=c2FsdA==,i=4096")]
    [InlineData("r=abcdef,s=c2FsdA==,i=4095")]
    [InlineData("r=abcdef,s=c2FsdA==,i=1000001")]
    public void Scram_RefusesAServerFirstMessageItCannotTrust(string serverFirst) =>
        Assert.Throws<ArgumentException>(() => new ScramSha256("p", "abc").ClientFinal(serverFirst));

    [Fact]
    public async Task ScramSignIn_Succeeds_AndSendsOnlyUserAndDatabase()
    {
        using var server = new FakePgBouncer { Auth = FakeAuth.Scram }.Start();

        var reading = await ReadAsync(server, PgBouncerCommand.Version, PgBouncerCommand.Pools);

        Assert.Equal((PgBouncerStatus.Ok, ""), (reading.Status, reading.Message));
        Assert.Equal("PgBouncer 1.26.1", reading.Version);
        Assert.Equal(["user", "stats", "database", "pgbouncer"], server.StartupParameters);
        Assert.Equal(["SHOW VERSION", "SHOW POOLS"], server.Queries);
        await server.Terminated.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
    }

    [Theory]
    [InlineData((int)FakeAuth.Scram, true, "signature")]
    [InlineData((int)FakeAuth.ScramWithoutProof, false, "without proving")]
    [InlineData((int)FakeAuth.UnknownMechanism, false, "mechanism")]
    public async Task ASignInThatCannotBeTrusted_IsRefused(int auth, bool badSignature, string says)
    {
        using var server = new FakePgBouncer { Auth = (FakeAuth)auth, BadSignature = badSignature }.Start();

        var reading = await ReadAsync(server, PgBouncerCommand.Pools);

        Assert.Equal(PgBouncerStatus.RefusedLogin, reading.Status);
        Assert.Contains(says, reading.Message, StringComparison.Ordinal);
        Assert.Empty(server.Queries);
    }

    [Fact]
    public async Task Md5SignIn_SendsTheSaltedHash()
    {
        using var server = new FakePgBouncer { Auth = FakeAuth.Md5 }.Start();

        var reading = await ReadAsync(server);

#pragma warning disable CA5351
        var inner = Convert.ToHexStringLower(MD5.HashData(Encoding.UTF8.GetBytes("s3cret-Pa55stats")));
        byte[] salted = [.. Encoding.ASCII.GetBytes(inner), 1, 2, 3, 4];
        Assert.Equal("md5" + Convert.ToHexStringLower(MD5.HashData(salted)), server.PasswordMessage);
#pragma warning restore CA5351
        Assert.Equal(PgBouncerStatus.Ok, reading.Status);
    }

    [Fact]
    public async Task Cleartext_IsRefusedWithoutTls_AndSentOverIt()
    {
        using var plain = new FakePgBouncer { Auth = FakeAuth.Cleartext }.Start();
        var refused = await ReadAsync(plain);
        Assert.Equal(PgBouncerStatus.RefusedLogin, refused.Status);
        Assert.Null(plain.PasswordMessage);
        Assert.DoesNotContain("s3cret", refused.Message, StringComparison.Ordinal);

        /* Encrypted but unverified is not enough: whoever answers would get the password. */
        using var unverified = new FakePgBouncer { Auth = FakeAuth.Cleartext, Tls = FakeTls.Yes }.Start();
        var stillRefused = await PgBouncerConsole.ReadAsync(Options(unverified, PgBouncerTlsMode.Require), [], Ct);
        Assert.Equal(PgBouncerStatus.RefusedLogin, stillRefused.Status);
        Assert.Null(unverified.PasswordMessage);

        using var verified = new FakePgBouncer { Auth = FakeAuth.Cleartext, Tls = FakeTls.Yes }.Start();
        var rootFile = Path.GetTempFileName();
        try
        {
            await File.WriteAllTextAsync(rootFile, verified.CertificatePem, Ct);
            var accepted = await PgBouncerConsole.ReadAsync(
                Options(verified, PgBouncerTlsMode.VerifyFull) with { RootCertificate = rootFile }, [], Ct);
            Assert.Equal((PgBouncerStatus.Ok, ""), (accepted.Status, accepted.Message));
            Assert.Equal("s3cret-Pa55", verified.PasswordMessage);
        }
        finally
        {
            File.Delete(rootFile);
        }
    }

    [Fact]
    public async Task ASecondRowDescription_IsAProtocolError()
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW POOLS"] = Fake.Join(Fake.Description("a"), Fake.Description("a"), Fake.Ready());

        var reading = await ReadAsync(server, PgBouncerCommand.Pools);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
    }

    [Fact]
    public async Task ASecondScramContinue_IsRefused()
    {
        using var server = new FakePgBouncer { Auth = FakeAuth.ScramContinuedTwice }.Start();

        var reading = await ReadAsync(server);

        Assert.Equal(PgBouncerStatus.RefusedLogin, reading.Status);
    }

    [Fact]
    public async Task TheByteCap_IsSharedByAllCommandsOfACall()
    {
        using var server = new FakePgBouncer().Start();
        byte[] ten = Fake.Join([Fake.Description("a"), .. Enumerable.Repeat(Fake.Row(new string('v', 1_000_000)), 10), Fake.Ready()]);
        server.Replies["SHOW CLIENTS"] = ten;
        server.Replies["SHOW POOLS"] = ten;

        var reading = await ReadAsync(server, PgBouncerCommand.Clients, PgBouncerCommand.Pools);

        Assert.Equal(10, reading.Results[PgBouncerCommand.Clients].Rows.Count);
        Assert.Equal(6, reading.Results[PgBouncerCommand.Pools].Rows.Count);
        Assert.True(reading.Results[PgBouncerCommand.Pools].Truncated);
    }

    [Fact]
    public async Task ARootCertificatePathThatCannotBeRead_IsUnreachable_NotAThrow()
    {
        using var server = new FakePgBouncer { Tls = FakeTls.Yes }.Start();
        /* A folder where the root file should be. No trailing separator, so the read is denied and not "not found". */
        var folder = Directory.CreateTempSubdirectory();

        var reading = await PgBouncerConsole.ReadAsync(
            Options(server, PgBouncerTlsMode.VerifyFull) with { RootCertificate = folder.FullName }, [], Ct);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
        folder.Delete();
    }

    [Theory]
    [InlineData((int)PgBouncerTlsMode.Require, true)]
    [InlineData((int)PgBouncerTlsMode.VerifyFull, false)]
    public void CertificateDownloads_AreOffOnlyWhereTheCertificateIsNotJudged(int mode, bool off)
    {
        var tls = PgBouncerConsole.TlsOptions(new PgBouncerConsoleOptions("h", 6432, "u", "p", (PgBouncerTlsMode)mode));

        Assert.Equal(off, tls.CertificateChainPolicy?.DisableCertificateDownloads ?? false);
    }

    [Fact]
    public async Task UnencryptedBytesAfterTheTlsYes_EndTheCall()
    {
        using var server = new FakePgBouncer { Tls = FakeTls.YesThenPlainBytes }.Start();

        var reading = await ReadAsync(server);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
        Assert.Contains("unencrypted bytes", reading.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData((int)PgBouncerTlsMode.Require)]
    [InlineData((int)PgBouncerTlsMode.VerifyFull)]
    public async Task ATlsModeThatNeedsTls_DoesNotGoOnWithoutIt(int mode)
    {
        using var server = new FakePgBouncer().Start();

        var reading = await PgBouncerConsole.ReadAsync(Options(server, (PgBouncerTlsMode)mode), [], Ct);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
        Assert.Empty(server.StartupParameters);
    }

    [Fact]
    public async Task VerifyFull_RefusesAnUnknownCertificate_AndAcceptsItsOwnRootFile()
    {
        using var server = new FakePgBouncer { Tls = FakeTls.Yes }.Start();
        var options = Options(server, PgBouncerTlsMode.VerifyFull);

        var unknown = await PgBouncerConsole.ReadAsync(options, [], Ct);
        Assert.Equal(PgBouncerStatus.Unreachable, unknown.Status);
        Assert.Empty(server.StartupParameters);

        var rootFile = Path.GetTempFileName();
        try
        {
            await File.WriteAllTextAsync(rootFile, server.CertificatePem, Ct);
            var trusted = await PgBouncerConsole.ReadAsync(options with { RootCertificate = rootFile }, [], Ct);
            Assert.Equal((PgBouncerStatus.Ok, ""), (trusted.Status, trusted.Message));

            var wrongName = await PgBouncerConsole.ReadAsync(options with { RootCertificate = rootFile, Host = "localhost" }, [], Ct);
            Assert.Equal(PgBouncerStatus.Unreachable, wrongName.Status);
        }
        finally
        {
            File.Delete(rootFile);
        }
    }

    public static TheoryData<string, string[], string?> PoolColumns()
    {
        string[] v112 = ["database", "user", "cl_active", "cl_waiting", "sv_active", "sv_idle", "sv_used", "sv_tested", "sv_login", "maxwait", "maxwait_us", "pool_mode"];
        string[] v118 = ["database", "user", "cl_active", "cl_waiting", "cl_active_cancel_req", "cl_waiting_cancel_req", "sv_active", "sv_active_cancel", "sv_being_canceled", "sv_idle", "sv_used", "sv_tested", "sv_login", "maxwait", "maxwait_us", "pool_mode"];
        string[] v124 = [.. v118, "load_balance_hosts"];
        return new TheoryData<string, string[], string?>
        {
            { "1.12", v112, null },
            { "1.18", v118, null },
            { "1.24", v124, "7" },
            { "1.26", v124, "7" },
        };
    }

    [Theory]
    [MemberData(nameof(PoolColumns))]
    public async Task PoolColumns_AreReadByName_AndAMissingOneIsNull(string version, string[] columns, string? loadBalance)
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW VERSION"] = Fake.Table(["version"], [$"PgBouncer {version}.0"]);
        server.Replies["SHOW POOLS"] = Fake.Table(
            columns,
            columns.Select(c => c switch { "database" => "app", "cl_waiting" => "3", "maxwait_us" => "250", "load_balance_hosts" => "7", _ => "0" }).ToArray<string?>());

        var reading = await ReadAsync(server, PgBouncerCommand.Pools);

        var row = Assert.Single(reading.Results[PgBouncerCommand.Pools].Rows);
        Assert.Equal("app", row.GetText("database"));
        Assert.Equal(3, row.GetLong("cl_waiting"));
        Assert.Equal(250, row.GetLong("maxwait_us"));
        Assert.Equal(loadBalance, row.GetText("load_balance_hosts"));
    }

    [Fact]
    public async Task AnUnknownColumn_IsIgnored_AndANullValueStaysNull()
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW STATS"] = Fake.Table(["from_the_future", "database", "total_query_count"], ["x", "app", null]);

        var reading = await ReadAsync(server, PgBouncerCommand.Stats);

        var row = Assert.Single(reading.Results[PgBouncerCommand.Stats].Rows);
        Assert.Equal("app", row.GetText("database"));
        Assert.Null(row.GetLong("total_query_count"));
        Assert.Null(row.GetText("not_there"));
    }

    [Fact]
    public async Task ARefusedLogin_CarriesTheServersCleanedWords()
    {
        using var server = new FakePgBouncer { StartupError = ("08P01", "no such\nuser " + new string('x', 400)) }.Start();

        var reading = await ReadAsync(server);

        Assert.Equal(PgBouncerStatus.RefusedLogin, reading.Status);
        Assert.StartsWith("08P01: no such user", reading.Message, StringComparison.Ordinal);
        Assert.True(reading.Message.Length <= 300, reading.Message.Length.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Theory]
    [InlineData("08P01", "no more connections allowed (max_client_conn)", (int)PgBouncerStatus.Unreachable)]
    [InlineData("08P01", "server login has been failing, cached error: connect failed (server_login_retry)", (int)PgBouncerStatus.Unreachable)]
    [InlineData("08P01", "server shutting down", (int)PgBouncerStatus.Unreachable)]
    [InlineData("53300", "sorry, too many clients already", (int)PgBouncerStatus.Unreachable)]
    [InlineData("57P03", "the database system is starting up", (int)PgBouncerStatus.Unreachable)]
    [InlineData("58000", "could not open file", (int)PgBouncerStatus.Unreachable)]
    [InlineData("08P01", "password authentication failed", (int)PgBouncerStatus.RefusedLogin)]
    [InlineData("08P01", "SASL authentication failed", (int)PgBouncerStatus.RefusedLogin)]
    [InlineData("28P01", "password authentication failed", (int)PgBouncerStatus.RefusedLogin)]
    public async Task ASignInError_IsARefusedLoginOnlyWhenTheLoginIsAtFault(string state, string text, int expected)
    {
        using var server = new FakePgBouncer { StartupError = (state, text) }.Start();

        var reading = await ReadAsync(server);

        Assert.Equal((PgBouncerStatus)expected, reading.Status);
        Assert.Contains(text, reading.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task APlainPostgreSql_HasNoConsole()
    {
        using var noDatabase = new FakePgBouncer { StartupError = ("3D000", "database \"pgbouncer\" does not exist") }.Start();
        Assert.Equal(PgBouncerStatus.NoConsole, (await ReadAsync(noDatabase)).Status);

        using var hasDatabase = new FakePgBouncer().Start();
        hasDatabase.Replies["SHOW VERSION"] = Fake.Join(Fake.Error("42704", "unrecognized configuration parameter"), Fake.Ready());
        Assert.Equal(PgBouncerStatus.NoConsole, (await ReadAsync(hasDatabase, PgBouncerCommand.Pools)).Status);
        Assert.Equal(["SHOW VERSION"], hasDatabase.Queries);

        using var otherVersion = new FakePgBouncer().Start();
        otherVersion.Replies["SHOW VERSION"] = Fake.Table(["version"], ["Odyssey 1.3"]);
        Assert.Equal(PgBouncerStatus.NoConsole, (await ReadAsync(otherVersion)).Status);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(1024 * 1024 + 1)]
    public async Task AMessageLengthOutOfRange_IsRefused(int length)
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW POOLS"] = [(byte)'D', .. Fake.Int32(length)];

        var reading = await ReadAsync(server, PgBouncerCommand.Pools);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
        Assert.Contains("message length", reading.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task ARowWithTheWrongFieldCount_IsAnError(int fields)
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW POOLS"] = Fake.Join(
            Fake.Description("a", "b"), Fake.Row(Enumerable.Repeat<string?>("1", fields).ToArray()), Fake.Ready());

        var reading = await ReadAsync(server, PgBouncerCommand.Pools);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
        Assert.Contains("number of fields", reading.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(50_001, 1, 50_000)]
    [InlineData(18, 1_000_000, 16)]
    public async Task TheRowAndByteCaps_CutOffOneCommand_AndTheNextStillRuns(int sent, int width, int kept)
    {
        using var server = new FakePgBouncer().Start();
        var row = Fake.Row(new string('v', width));
        server.Replies["SHOW CLIENTS"] = Fake.Join([Fake.Description("a"), .. Enumerable.Repeat(row, sent), Fake.Ready()]);
        server.Replies["SHOW POOLS"] = Fake.Table(["database"], ["app"]);

        var reading = await ReadAsync(server, PgBouncerCommand.Clients, PgBouncerCommand.Pools);

        Assert.Equal(PgBouncerStatus.Ok, reading.Status);
        Assert.Contains("cut off", reading.Message, StringComparison.Ordinal);
        Assert.True(reading.Results[PgBouncerCommand.Clients].Truncated);
        Assert.Equal(kept, reading.Results[PgBouncerCommand.Clients].Rows.Count);
        Assert.Single(reading.Results[PgBouncerCommand.Pools].Rows);
    }

    [Fact]
    public async Task AnErrorOnOneShow_LeavesItWithoutRows_AndCarriesOn()
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW DATABASES"] = Fake.Join(Fake.Error("08P01", "admin access needed"), Fake.Ready());
        server.Replies["SHOW POOLS"] = Fake.Table(["database"], ["app"]);

        var reading = await ReadAsync(server, PgBouncerCommand.Databases, PgBouncerCommand.Pools);

        Assert.Equal(PgBouncerStatus.Ok, reading.Status);
        Assert.Empty(reading.Results[PgBouncerCommand.Databases].Rows);
        Assert.Contains("admin access needed", reading.Results[PgBouncerCommand.Databases].Error, StringComparison.Ordinal);
        Assert.Single(reading.Results[PgBouncerCommand.Pools].Rows);
    }

    [Fact]
    public async Task Config_KeepsOnlyTheKeysItNeeds()
    {
        using var server = new FakePgBouncer().Start();
        server.Replies["SHOW CONFIG"] = Fake.Table(
            ["key", "value"],
            ["auth_query", "SELECT secret"],
            ["default_pool_size", "20"],
            ["max_client_conn", "100"],
            ["query_wait_timeout", "120"],
            ["so_reuseport", "1"],
            ["auth_file", "/etc/userlist.txt"]);

        var reading = await ReadAsync(server, PgBouncerCommand.Config);

        Assert.Equal(
            ["default_pool_size", "max_client_conn", "query_wait_timeout", "so_reuseport"],
            reading.Results[PgBouncerCommand.Config].Rows.Select(r => r.GetText("key")));
    }

    [Fact]
    public void Options_NeverPrintThePassword() =>
        Assert.DoesNotContain("s3cret", new PgBouncerConsoleOptions("h", 6432, "u", "s3cret", PgBouncerTlsMode.Require).ToString(), StringComparison.Ordinal);
}

/// <summary>A server that never answers, against limits passed in short. Each case leaves the other limits long, so only the one named can end it.</summary>
[Collection("timing")]
public class PgBouncerConsoleTimeLimitTests
{
    private static readonly TimeSpan Short = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan Long = TimeSpan.FromSeconds(60);

    [Theory]
    [InlineData("connect")]
    [InlineData("command")]
    [InlineData("total")]
    public async Task AServerThatNeverAnswers_IsUnreachableWithinTheLimit(string which)
    {
        using var server = (which == "connect"
            ? new FakePgBouncer { Tls = FakeTls.Silent }
            : new FakePgBouncer { SilentOnQuery = true }).Start();
        var limits = which switch
        {
            "connect" => new PgBouncerLimits(Short, Long, Long),
            "command" => new PgBouncerLimits(Long, Short, Long),
            _ => new PgBouncerLimits(Long, Long, Short),
        };
        var watch = Stopwatch.StartNew();

        var reading = await PgBouncerConsole.ReadAsync(PgBouncerConsoleTests.Options(server), [], TestContext.Current.CancellationToken, limits)
            .WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        Assert.Equal(PgBouncerStatus.Unreachable, reading.Status);
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(20), watch.Elapsed.ToString());
    }

    [Fact]
    public async Task ACancelledCall_Throws()
    {
        using var server = new FakePgBouncer { SilentOnQuery = true }.Start();
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cancel.CancelAfter(Short);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            PgBouncerConsole.ReadAsync(PgBouncerConsoleTests.Options(server), [], cancel.Token)
                .WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
    }
}
