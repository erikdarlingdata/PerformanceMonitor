using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6170: the hypothetical-index check plans statements taken from pg_stat_statements, and planning can evaluate a function another
/// role created when its arguments are constants. The check therefore runs under its own login, never under the monitoring login.
/// </summary>
[Collection("darling-owned-secrets")]
public sealed class HypotheticalIndexLoginTests : IDisposable
{
    /* The password reference is read through the owned-secret check (#5240), which refuses every reference until a configuration has
       loaded. An empty owned set stands for a loaded configuration that owns nothing; the process-wide value is put back. */
    private readonly DarlingOwnedSet _ownedBefore = DarlingOwnedSecrets.Current;

    public HypotheticalIndexLoginTests() =>
        DarlingOwnedSecrets.Set(new DarlingOwnedSet(Array.Empty<string>(), Array.Empty<string>()));

    public void Dispose() => DarlingOwnedSecrets.Set(_ownedBefore);

    private const string MonitoringConnection =
        "Host=db.example;Port=5433;Database=app;Username=monitoring;Password=monitoring-secret;SSL Mode=Require;Options=-c search_path=pg_catalog,pg_temp";

    internal static MonitoredServer Server(string? user, string? reference) => new()
    {
        Name = "pg-one",
        Host = "db.example",
        Auth = "sql",
        Username = "monitoring",
        HypotheticalIndexUsername = user,
        HypotheticalIndexEncryptedPassword = reference,
    };

    [Theory]
    [InlineData(null, null)]
    [InlineData("check_login", null)]
    [InlineData(null, "env:PM6170_UNUSED")]
    [InlineData("  ", "env:PM6170_UNUSED")]
    public void WithNoLoginSetUp_TheCheckIsRefused_AndTheRefusalSaysWhatToSetUp(string? user, string? reference)
    {
        var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server(user, reference), MonitoringConnection);

        Assert.Null(connection);
        Assert.NotNull(refusal);
        Assert.Contains("hypotheticalIndexUsername", refusal, StringComparison.Ordinal);
        Assert.Contains("hypotheticalIndexEncryptedPassword", refusal, StringComparison.Ordinal);
        Assert.Contains("CONNECT", refusal, StringComparison.Ordinal);
        Assert.Contains("USAGE", refusal, StringComparison.Ordinal);
        Assert.Contains("SELECT", refusal, StringComparison.Ordinal);
        Assert.Contains("never runs under the monitoring login", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("monitoring-secret", refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void AStoredPassword_IsRefused_NotUsed()
    {
        var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server("check_login", "plain-password"), MonitoringConnection);

        Assert.Null(connection);
        Assert.Contains("env:NAME or file:path", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("plain-password", refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void AnUnsetVariable_IsRefused_WithoutRepeatingTheReference()
    {
        var (connection, refusal) = HypotheticalIndexLogin.Resolve(
            Server("check_login", "env:PM6170_DEFINITELY_NOT_SET_ANYWHERE"), MonitoringConnection);

        Assert.Null(connection);
        Assert.Contains("could not be read", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("PM6170_DEFINITELY_NOT_SET_ANYWHERE", refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void AFileReference_SignsInAsTheCheckLogin_OnTheMonitoringConnectionsServer()
    {
        var path = Path.Combine(Path.GetTempPath(), "pm6170-" + Guid.NewGuid().ToString("N") + ".txt");
        File.WriteAllText(path, "check-secret\n");
        try
        {
            var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server(" check_login ", "file:" + path), MonitoringConnection);

            Assert.Null(refusal);
            var parsed = new NpgsqlConnectionStringBuilder(connection);
            Assert.Equal("check_login", parsed.Username);
            Assert.Equal("check-secret", parsed.Password);
            Assert.Equal(HypotheticalIndexLogin.ApplicationName, parsed.ApplicationName);
            Assert.False(parsed.Pooling);
            Assert.Equal("db.example", parsed.Host);
            Assert.Equal(5433, parsed.Port);
            Assert.Equal("app", parsed.Database);
            /* #6170: the startup option that pins search_path is kept, so CreatePinnedConnection's check still applies to this connection. */
            Assert.True(MonitoredServerConnection.CarriesPin(parsed.Options));
            Assert.DoesNotContain("monitoring-secret", connection, StringComparison.Ordinal);
            Assert.DoesNotContain("Username=monitoring;", connection, StringComparison.Ordinal);
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>
    /// #12307: the request's database is the one the check signs in to, because the candidate's table lives there and not in the monitoring
    /// connection's database. A request without one (null or blank) keeps the monitoring connection's database.
    /// </summary>
    [Theory]
    [InlineData("app2", "app2")]
    [InlineData("  app2  ", "app2")]
    [InlineData(null, "postgres")]
    [InlineData("", "postgres")]
    [InlineData("   ", "postgres")]
    public void TheCheckSignsInToTheRequestsDatabase_AndToTheMonitoringDatabaseWhenTheRequestNamesNone(string? requestDatabase, string expected)
    {
        const string variable = "PM12307_DATABASE_PASSWORD";
        Environment.SetEnvironmentVariable(variable, "check-secret");
        try
        {
            var monitoring = "Host=db.example;Database=postgres;Username=monitoring;Password=monitoring-secret;SSL Mode=Require;Options=-c search_path=pg_catalog,pg_temp";

            var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server("check_login", "env:" + variable), monitoring, requestDatabase);

            Assert.Null(refusal);
            Assert.Equal(expected, new NpgsqlConnectionStringBuilder(connection).Database);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    [Theory]
    [InlineData("Prefer", "Require", "Require")]
    [InlineData("Require", "Require", "Require")]
    [InlineData("VerifyCA", "VerifyCA", "Require")]
    [InlineData("VerifyFull", "VerifyFull", "Prefer")]
    public void TheCheckSignsInWithScramOnly_AndRequiresChannelBindingUnlessTheCertificateIsVerifiedInFull(string monitoringSslMode, string sslMode, string channelBinding)
    {
        const string variable = "PM6170_SCRAM_RULE_PASSWORD";
        Environment.SetEnvironmentVariable(variable, "check-secret");
        try
        {
            var monitoring = $"Host=db.example;Database=app;Username=monitoring;Password=monitoring-secret;SSL Mode={monitoringSslMode};"
                + "Options=-c search_path=pg_catalog,pg_temp;Require Auth=Password,MD5,ScramSHA256;Channel Binding=Disable";

            var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server("check_login", "env:" + variable), monitoring);

            Assert.Null(refusal);
            var parsed = new NpgsqlConnectionStringBuilder(connection);
            /* Whatever the monitoring string carried (here: clear text and MD5 allowed, channel binding off), the check's own sign-in is SCRAM-SHA-256 only. */
            Assert.Equal("ScramSHA256", parsed.RequireAuth);
            Assert.Equal(Enum.Parse<ChannelBinding>(channelBinding), parsed.ChannelBinding);
            /* #10242: channel binding needs TLS, so a monitoring string that would fall back to plain text (Prefer) is lifted to Require. A failed TLS attempt is then reported as what it is, never retried in plain text and blamed on the missing channel binding. */
            Assert.Equal(Enum.Parse<SslMode>(sslMode), parsed.SslMode);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    /// <summary>
    /// #10242: every pair of the monitoring server's encryption settings. Whatever a server is monitored with, the check's own sign-in never allows a plain-text fallback.
    /// The setting is a string that the monitoring string reads with a null-conditional, so an unset one (null) is read as "not Optional" and is a pair too.
    /// </summary>
    [Theory]
    [InlineData("Optional", true)]
    [InlineData("Optional", false)]
    [InlineData("Mandatory", true)]
    [InlineData("Mandatory", false)]
    [InlineData("Strict", true)]
    [InlineData("Strict", false)]
    [InlineData(null, true)]
    [InlineData(null, false)]
    public void TheCheckNeverFallsBackToPlainText_WhateverTheMonitoredServersEncryptionSettings(string? encryptMode, bool trustServerCertificate)
    {
        const string variable = "PM10242_CHECK_PASSWORD";
        Environment.SetEnvironmentVariable(variable, "check-secret");
        try
        {
            var server = new MonitoredServer
            {
                Name = "pg-one",
                Engine = "postgres",
                Host = "db.example",
                Auth = "sql",
                Username = "monitoring",
                EncryptMode = encryptMode!,
                TrustServerCertificate = trustServerCertificate,
                HypotheticalIndexUsername = "check_login",
                HypotheticalIndexEncryptedPassword = "env:" + variable,
            };
            var monitoring = MonitoredServerConnection.BuildConnectionString(server, "monitoring-secret");

            var (connection, refusal) = HypotheticalIndexLogin.Resolve(server, monitoring);

            Assert.Null(refusal);
            var parsed = new NpgsqlConnectionStringBuilder(connection);
            Assert.Equal("ScramSHA256", parsed.RequireAuth);
            Assert.Contains(parsed.SslMode, new[] { SslMode.Require, SslMode.VerifyCA, SslMode.VerifyFull });
            /* Channel binding is required unless the certificate is verified in full, and then it is preferred: TLS is on either way. */
            Assert.Equal(parsed.SslMode == SslMode.VerifyFull ? ChannelBinding.Prefer : ChannelBinding.Require, parsed.ChannelBinding);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    [Theory]
    [InlineData(SslMode.Prefer, SslMode.Require)]
    [InlineData(SslMode.Allow, SslMode.Require)]
    [InlineData(SslMode.Disable, SslMode.Require)]
    [InlineData(SslMode.Require, SslMode.Require)]
    [InlineData(SslMode.VerifyCA, SslMode.VerifyCA)]
    [InlineData(SslMode.VerifyFull, SslMode.VerifyFull)]
    public void PreferAllowAndDisableAreRaisedToRequire_AndEveryOtherModeIsKept(SslMode monitoring, SslMode expected)
    {
        Assert.Equal(expected, HypotheticalIndexLogin.CheckSslMode(monitoring));
    }

    /// <summary>
    /// #10242: Disable is raised to Require like Prefer and Allow, so the check signs in over TLS whatever the monitoring connection string asks for.
    /// The sign-in requires SCRAM-SHA-256 and requires channel binding, which exists only on TLS.
    /// </summary>
    [Fact]
    public void ADisabledTlsMode_IsRaisedToRequire_AndTheCheckRequiresScramWithChannelBinding()
    {
        const string variable = "PM10242_DISABLE_PASSWORD";
        Environment.SetEnvironmentVariable(variable, "check-secret");
        try
        {
            var monitoring = "Host=db.example;Database=app;Username=monitoring;Password=monitoring-secret;SSL Mode=Disable;"
                + "Options=-c search_path=pg_catalog,pg_temp";

            var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server("check_login", "env:" + variable), monitoring);

            Assert.Null(refusal);
            var parsed = new NpgsqlConnectionStringBuilder(connection);
            Assert.Equal(SslMode.Require, parsed.SslMode);
            Assert.Equal(ChannelBinding.Require, parsed.ChannelBinding);
            Assert.Equal("ScramSHA256", parsed.RequireAuth);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    [Fact]
    public void ThePasswordIsUsedAsTheReferenceGivesIt_NotTrimmed()
    {
        const string variable = "PM6170_PADDED_PASSWORD";
        Environment.SetEnvironmentVariable(variable, " pad ded ");
        try
        {
            var (connection, refusal) = HypotheticalIndexLogin.Resolve(Server("check_login", "env:" + variable), MonitoringConnection);

            Assert.Null(refusal);
            Assert.Equal(" pad ded ", new NpgsqlConnectionStringBuilder(connection).Password);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    [Theory]
    [InlineData("SELECT 1", true)]
    [InlineData("  select * from t where id = $1", true)]
    [InlineData("/* trace */ -- note\nSELECT a FROM t", true)]
    [InlineData("WITH x AS (SELECT 1) SELECT * FROM x", true)]
    [InlineData("(SELECT 1) UNION (SELECT 2)", true)]
    [InlineData("INSERT INTO t VALUES ($1)", false)]
    [InlineData("UPDATE t SET a = $1", false)]
    [InlineData("DELETE FROM t WHERE id = $1", false)]
    [InlineData("/* SELECT */ DELETE FROM t", false)]
    [InlineData("-- SELECT\nUPDATE t SET a = 1", false)]
    [InlineData("selecting_is_not_select()", false)]
    [InlineData("", false)]
    public void OnlySelectStatementsAreTested(string text, bool expected)
    {
        Assert.Equal(expected, HypotheticalIndexExperiment.IsSelectStatement(text));
    }

    [Fact]
    public async Task AWriteStatement_IsRefusedWithAPlainSentence_BeforeAnythingIsSent()
    {
        await using var connection = new NpgsqlConnection("Host=127.0.0.1;Port=1;Timeout=1");

        var result = await HypotheticalIndexExperiment.RunAsync(
            connection, "UPDATE t SET a = $1 WHERE id = $2", "CREATE INDEX ON t (a)", 17,
            cancellationToken: TestContext.Current.CancellationToken);

        Assert.False(result.PlannerWouldUseIt);
        Assert.Contains("Only SELECT statements are tested", result.Explanation, StringComparison.Ordinal);
    }
}

/// <summary>
/// #6170: the password reference of the hypothetical-index login is checked where it resolves, like every other server secret (#5240). A
/// reference held in the store that names one of this service's own configuration files or secrets is refused before it is read, unless
/// darling.json declares that same reference for the same server. The owned set is process-wide state, so the class is in the
/// <c>darling-owned-secrets</c> collection and puts back what it found.
/// </summary>
[Collection("darling-owned-secrets")]
public sealed class HypotheticalIndexPasswordReferenceTests : IDisposable
{
    private const string OwnedVariable = "DARLING_TEST_OWNED_VARIABLE_6170";
    private const string OwnedVariableValue = "owned-variable-value-Q7";
    private const string OtherVariable = "DARLING_TEST_OTHER_VARIABLE_6170";
    private const string OtherVariableValue = "other-variable-value-Q7";

    private readonly string _root = Path.Combine(Path.GetTempPath(), "darling-hypo-ref-" + Guid.NewGuid().ToString("N"));
    private readonly DarlingOwnedSet _before = DarlingOwnedSecrets.Current;
    private readonly string _ownedFile;

    public HypotheticalIndexPasswordReferenceTests()
    {
        var ownedDirectory = Path.Combine(_root, "own");
        Directory.CreateDirectory(ownedDirectory);
        _ownedFile = Path.Combine(ownedDirectory, "secret.txt");
        File.WriteAllText(_ownedFile, "owned-file-value-Q7");
        Environment.SetEnvironmentVariable(OwnedVariable, OwnedVariableValue);
        Environment.SetEnvironmentVariable(OtherVariable, OtherVariableValue);
        DarlingOwnedSecrets.Set(new DarlingOwnedSet(new[] { ownedDirectory }, new[] { OwnedVariable }));
    }

    public void Dispose()
    {
        DarlingOwnedSecrets.Set(_before);
        Environment.SetEnvironmentVariable(OwnedVariable, null);
        Environment.SetEnvironmentVariable(OtherVariable, null);
        try
        {
            Directory.Delete(_root, true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* best effort; a leftover scratch directory under the temp path harms nothing */
        }
    }

    [Fact]
    public void AnOwnedEnvReference_IsRefusedBeforeItResolves()
    {
        var server = HypotheticalIndexLoginTests.Server("check_login", "env:" + OwnedVariable);

        var ex = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolveHypotheticalIndexPassword(server));

        Assert.Contains("hypotheticalIndexEncryptedPassword", ex.Message, StringComparison.Ordinal);
        Assert.Contains(DarlingOwnedSecrets.ReferenceRefusalText, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(OwnedVariable, ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(OwnedVariableValue, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnOwnedFileReference_IsRefusedBeforeItIsRead_AndTheCheckSaysSoWithoutThePath()
    {
        var server = HypotheticalIndexLoginTests.Server("check_login", "file:" + _ownedFile);

        var ex = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolveHypotheticalIndexPassword(server));
        Assert.Contains(DarlingOwnedSecrets.ReferenceRefusalText, ex.Message, StringComparison.Ordinal);

        var (connection, refusal) = HypotheticalIndexLogin.Resolve(server, "Host=db.example;Database=app");
        Assert.Null(connection);
        Assert.Contains("could not be read", refusal, StringComparison.Ordinal);
        Assert.DoesNotContain(_ownedFile, refusal, StringComparison.Ordinal);
        Assert.DoesNotContain("owned-file-value-Q7", refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void AnOwnedReferenceTheFileDeclaresForThisServer_StillResolves()
    {
        var server = HypotheticalIndexLoginTests.Server("check_login", "env:" + OwnedVariable);
        server.HypotheticalIndexEncryptedPasswordDeclaredByFile = true;

        Assert.Equal(OwnedVariableValue, DarlingSecrets.ResolveHypotheticalIndexPassword(server));
    }

    [Fact]
    public void AReferenceToSomethingThatIsNotOwned_Resolves()
    {
        var server = HypotheticalIndexLoginTests.Server("check_login", "env:" + OtherVariable);

        Assert.Equal(OtherVariableValue, DarlingSecrets.ResolveHypotheticalIndexPassword(server));
    }

    [Fact]
    public void AValueThatIsNotAReference_IsRefused_WithoutRepeatingIt()
    {
        var server = HypotheticalIndexLoginTests.Server("check_login", "a-stored-password");

        var ex = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolveHypotheticalIndexPassword(server));

        Assert.DoesNotContain("a-stored-password", ex.Message, StringComparison.Ordinal);
    }
}

/// <summary>
/// #6170: against a real cluster, a function another role created and a statement that calls it with constant arguments runs under the
/// check's own login, not under the monitoring login, in a read-only transaction, and the grant set the docs list (CONNECT, USAGE, SELECT)
/// is enough to plan. The cluster is the SCRAM-and-TLS one <see cref="ScramTlsCluster"/> boots, because the check signs in
/// with SCRAM-SHA-256 only, as the remediation login does: a server that asks for MD5 is refused before the password is sent.
/// </summary>
[Collection("darling-owned-secrets")]
public sealed class HypotheticalIndexLoginLiveTests : IClassFixture<ScramTlsCluster>, IDisposable
{
    private readonly ScramTlsCluster cluster;
    private readonly DarlingOwnedSet _ownedBefore = DarlingOwnedSecrets.Current;

    public HypotheticalIndexLoginLiveTests(ScramTlsCluster cluster)
    {
        this.cluster = cluster;
        /* A loaded configuration that owns nothing, so the password reference is not refused for want of a configuration (#5240). */
        DarlingOwnedSecrets.Set(new DarlingOwnedSet(Array.Empty<string>(), Array.Empty<string>()));
    }

    public void Dispose() => DarlingOwnedSecrets.Set(_ownedBefore);

    private const string Database = "pm6170_app";
    private const string PasswordVariable = "PM6170_CHECK_PASSWORD";

    private readonly string _tag = Guid.NewGuid().ToString("N")[..10];
    private string Owner => "pm6170_owner_" + _tag;
    private string Monitor => "pm6170_monitor_" + _tag;
    private string Check => "pm6170_check_" + _tag;
    private string Md5Login => "pmk_md5_" + _tag;

    private static string NewPassword() => "Aa1" + Guid.NewGuid().ToString("N");

    private static MonitoredServer ServerWithLogin(string user, string variable) => new()
    {
        Name = "pg-live",
        Host = "127.0.0.1",
        Auth = "sql",
        Username = "monitoring",
        HypotheticalIndexUsername = user,
        HypotheticalIndexEncryptedPassword = "env:" + variable,
    };

    [Fact]
    public async Task AFunctionAnotherRoleCreated_RunsUnderTheChecksOwnLogin_InAReadOnlyTransaction_AndNotUnderTheMonitoringLogin()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);

        var ct = TestContext.Current.CancellationToken;
        var admin = cluster.SuperuserConnectionString;
        var app = new NpgsqlConnectionStringBuilder(admin) { Database = Database }.ConnectionString;
        var ownerPassword = NewPassword();
        var monitorPassword = NewPassword();
        var checkPassword = NewPassword();

        try
        {
            var major = (int)(await ScalarAsync(admin, "SELECT pg_catalog.current_setting('server_version_num')::int / 10000", ct));
            Assert.SkipWhen(major < HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan, "EXPLAIN (GENERIC_PLAN) needs PostgreSQL 16.");

            await ExecAsync(admin, $"CREATE ROLE \"{Owner}\" LOGIN PASSWORD '{ownerPassword}'", ct);
            await ExecAsync(admin, $"CREATE ROLE \"{Monitor}\" LOGIN PASSWORD '{monitorPassword}'", ct);
            await ExecAsync(admin, $"GRANT pg_monitor TO \"{Monitor}\"", ct);
            await ExecAsync(admin, $"CREATE ROLE \"{Check}\" LOGIN PASSWORD '{checkPassword}'", ct);
            await ExecAsync(admin, $"CREATE DATABASE {Database}", ct);

            /* The grant set the docs list for the check's login, and nothing else: CONNECT, USAGE on the schema, SELECT on one table. */
            await ExecAsync(app, $"""
                REVOKE CONNECT ON DATABASE {Database} FROM PUBLIC;
                GRANT CONNECT ON DATABASE {Database} TO "{Owner}", "{Monitor}", "{Check}";
                CREATE SCHEMA app AUTHORIZATION "{Owner}";
                SET ROLE "{Owner}";
                CREATE TABLE app.t (id int PRIMARY KEY, v text);
                CREATE TABLE app.u (id int PRIMARY KEY, w text);
                /* Planning folds this constant call, so it runs while the statement is planned. It reports who called it. */
                CREATE FUNCTION app.who() RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
                BEGIN RAISE EXCEPTION 'who=%', session_user; END $$;
                /* The same for a STABLE function, which planning runs while it estimates selectivity. */
                CREATE FUNCTION app.who_stable() RETURNS text LANGUAGE plpgsql STABLE AS $$
                BEGIN RAISE EXCEPTION 'who_stable=%', session_user; END $$;
                /* It reports whether the transaction it runs in is read-only. */
                CREATE FUNCTION app.ro() RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
                BEGIN RAISE EXCEPTION 'ro=%', pg_catalog.current_setting('transaction_read_only'); END $$;
                RESET ROLE;
                GRANT USAGE ON SCHEMA app TO "{Monitor}", "{Check}";
                GRANT SELECT ON app.t TO "{Monitor}", "{Check}";
                """, ct);

            var monitoringConnectionString = new NpgsqlConnectionStringBuilder(cluster.ConnectionString(Monitor, monitorPassword))
            {
                Database = Database,
                Options = MonitoredServerConnection.PinnedSearchPathOption,
                Pooling = false,
            }.ConnectionString;
            Environment.SetEnvironmentVariable(PasswordVariable, checkPassword);
            var (checkConnectionString, refusal) = HypotheticalIndexLogin.Resolve(ServerWithLogin(Check, PasswordVariable), monitoringConnectionString);
            Assert.Null(refusal);

            const string callsTheFunction = "SELECT id FROM app.t WHERE id = $1 AND v = app.who()";

            /* Under the check's login the function runs as that login. */
            var underCheck = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(checkConnectionString!, callsTheFunction, major, ct));
            Assert.Contains($"who={Check}", underCheck.MessageText, StringComparison.Ordinal);
            Assert.DoesNotContain(Monitor, underCheck.MessageText, StringComparison.Ordinal);

            /* A STABLE function is run by planning too, and runs as the check's login. */
            var stable = await Assert.ThrowsAsync<PostgresException>(
                () => RunAsync(checkConnectionString!, "SELECT id FROM app.t WHERE id = $1 AND v = app.who_stable()", major, ct));
            Assert.Contains($"who_stable={Check}", stable.MessageText, StringComparison.Ordinal);

            /* The same statement over the monitoring login would run it as the monitoring login: the shape the separate login removes. */
            var underMonitor = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(monitoringConnectionString, callsTheFunction, major, ct));
            Assert.Contains($"who={Monitor}", underMonitor.MessageText, StringComparison.Ordinal);

            /* The experiment's transaction is read-only, so a function planning runs cannot write. */
            var readOnly = await Assert.ThrowsAsync<PostgresException>(
                () => RunAsync(checkConnectionString!, "SELECT id FROM app.t WHERE id = $1 AND v = app.ro()", major, ct));
            Assert.Contains("ro=on", readOnly.MessageText, StringComparison.Ordinal);

            /* The grant set is what planning needs: SELECT on the table the statement reads. A table it was not given is refused at planning. */
            var noSelect = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(checkConnectionString!, "SELECT id FROM app.u WHERE id = $1", major, ct));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, noSelect.SqlState);

            /* The login holds no read-all role and no write grant. */
            Assert.Equal(0L, await ScalarAsync(admin,
                $"SELECT pg_catalog.count(*) FROM pg_catalog.pg_auth_members m JOIN pg_catalog.pg_roles r ON r.oid = m.member WHERE r.rolname = '{Check}'", ct));
            Assert.Equal(0L, await ScalarAsync(app,
                $"SELECT (pg_catalog.has_table_privilege('{Check}', 'app.t', 'INSERT')::int + pg_catalog.has_table_privilege('{Check}', 'app.t', 'UPDATE')::int "
                + $"+ pg_catalog.has_table_privilege('{Check}', 'app.t', 'DELETE')::int)::bigint", ct));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PasswordVariable, null);
            await DropAsync(admin);
        }
    }

    [Fact]
    public async Task AServerThatAsksForMd5_IsRefused_BeforeThePasswordIsSent()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);

        var ct = TestContext.Current.CancellationToken;
        var admin = cluster.SuperuserConnectionString;
        var md5Password = NewPassword();
        const string variable = "PM6170_MD5_PASSWORD";

        try
        {
            /* A login whose password is stored as MD5, and a pg_hba line (TLS, 127.0.0.1) that asks it for MD5. The password is right: the
               sign-in would succeed if the check accepted MD5. */
            await ExecAsync(admin, $"SET password_encryption = 'md5'; CREATE ROLE \"{Md5Login}\" LOGIN PASSWORD '{md5Password}'; RESET password_encryption;", ct);

            var monitoringConnectionString = new NpgsqlConnectionStringBuilder(cluster.ConnectionString(Md5Login, md5Password))
            {
                Database = "postgres",
                Options = MonitoredServerConnection.PinnedSearchPathOption,
            }.ConnectionString;
            Environment.SetEnvironmentVariable(variable, md5Password);
            var (checkConnectionString, refusal) = HypotheticalIndexLogin.Resolve(ServerWithLogin(Md5Login, variable), monitoringConnectionString);
            Assert.Null(refusal);

            var ex = await Assert.ThrowsAsync<NpgsqlException>(async () =>
            {
                await using var connection = PostgresTargetProvider.CreatePinnedConnection(checkConnectionString!);
                await connection.OpenAsync(ct);
            });

            Assert.True(PostgresConnectionOpen.IsSignInRuleRefusal(ex), ex.Message);
            Assert.Contains("MD5", ex.Message, StringComparison.Ordinal);
            Assert.Contains("authentication method is not allowed", ex.Message, StringComparison.Ordinal);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
            await DropAsync(admin);
        }
    }

    /// <summary>
    /// #10242: a wrong password, under a monitoring connection that allows plain text (<c>SSL Mode=Prefer</c>, what Optional encryption gives). The
    /// server refuses the password and the sign-in says so. It is never retried in plain text, where channel binding cannot be had, and then reported
    /// as a server that is not strong enough.
    /// </summary>
    [Fact]
    public async Task AWrongPassword_IsRefusedAsAWrongPassword_WhenTheMonitoringConnectionAllowsPlainText()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);

        var ct = TestContext.Current.CancellationToken;
        var admin = cluster.SuperuserConnectionString;
        var rightPassword = NewPassword();
        const string variable = "PM10242_WRONG_PASSWORD";

        try
        {
            await ExecAsync(admin, $"CREATE ROLE \"{Check}\" LOGIN PASSWORD '{rightPassword}'", ct);

            /* #10736: the sign-in runs through a relay that reads the server's reply as soon as it is sent. A Windows PostgreSQL server resets
               the connection a few milliseconds after its FATAL reply (measured on a Windows test machine with a raw client that sends
               nothing after its startup message: a reply read at once arrived 30 times in 30, and one read 50 ms later was lost 30 times
               in 30 over TLS and 20 times in 30 without it). A client that is busy when the reply arrives, as the test client is on a loaded
               machine, therefore fails with a transport error and never sees the 28P01 this test is about. No client change avoids that:
               PostgresConnectionOpen opens a second time (#10242) and the second sign-in loses the reply in the same share of runs (with the
               machine loaded, 33 of 60 bare opens and 18 of 60 product opens failed). The relay is a reader that is never busy, and it closes
               its side to the client gracefully after forwarding, so the client reads the reply whenever it gets to it. */
            using var relay = new PromptReplyRelay(cluster.Port);
            var monitoringConnectionString = new NpgsqlConnectionStringBuilder(cluster.ConnectionString(Check, rightPassword))
            {
                Port = relay.Port,
                SslMode = SslMode.Prefer,
                Options = MonitoredServerConnection.PinnedSearchPathOption,
            }.ConnectionString;
            Environment.SetEnvironmentVariable(variable, NewPassword());
            var (checkConnectionString, refusal) = HypotheticalIndexLogin.Resolve(ServerWithLogin(Check, variable), monitoringConnectionString);
            Assert.Null(refusal);

            var ex = await Assert.ThrowsAsync<PostgresException>(async () =>
            {
                await using var connection = PostgresTargetProvider.CreatePinnedConnection(checkConnectionString!);
                /* The product's own open (DarlingWorker.TestHypotheticalIndex opens the same way). */
                await PostgresConnectionOpen.OpenAsync(connection, ct);
            });

            Assert.Equal(PostgresErrorCodes.InvalidPassword, ex.SqlState);
            Assert.False(PostgresConnectionOpen.IsSignInRuleRefusal(ex), ex.Message);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
            await DropAsync(admin);
        }
    }

    private static async Task RunAsync(string connectionString, string statement, int major, CancellationToken ct)
    {
        await using var connection = PostgresTargetProvider.CreatePinnedConnection(connectionString);
        await connection.OpenAsync(ct);
        await HypotheticalIndexExperiment.RunAsync(connection, statement, "CREATE INDEX ON app.t (v)", major, cancellationToken: ct);
    }

    private async Task DropAsync(string admin)
    {
        NpgsqlConnection.ClearAllPools();
        PostgresTargetProvider.ClearPools();
        /* No TimescaleDB job worker is left running in the database when the drop goes ahead (#5480). The helper returns at once
           when the database carries no TimescaleDB jobs, or is already gone. */
        await ScratchPostgres.QuiesceTimescaleJobsAsync(admin, Database);
        foreach (var sql in new[]
        {
            $"SELECT pg_catalog.pg_terminate_backend(pid) FROM pg_catalog.pg_stat_activity WHERE datname = '{Database}'",
            $"DROP DATABASE IF EXISTS {Database}",
            $"DROP ROLE IF EXISTS \"{Owner}\"",
            $"DROP ROLE IF EXISTS \"{Monitor}\"",
            $"DROP ROLE IF EXISTS \"{Check}\"",
            $"DROP ROLE IF EXISTS \"{Md5Login}\"",
        })
        {
            try
            {
                await ExecAsync(admin, sql, CancellationToken.None);
            }
            catch (PostgresException)
            {
                /* Best effort: the cluster is deleted when the class ends. */
            }
        }
    }

    private static async Task ExecAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }
}

/// <summary>
/// A loopback relay to a PostgreSQL server that reads the server's side on a thread of its own and forwards each read at once (#10736). A
/// Windows PostgreSQL server resets the connection a few milliseconds after a FATAL reply, which discards a reply the client has not read
/// yet. This relay reads it first, forwards it, then closes its side to the client with a FIN, so the client reads the reply at its own pace.
/// The threads are not pool threads, so a loaded machine that starves the pool does not delay the relay.
/// </summary>
internal sealed class PromptReplyRelay : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly int _target;

    public PromptReplyRelay(int target)
    {
        _target = target;
        _listener.Start();
        new Thread(Accept) { IsBackground = true }.Start();
    }

    public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

    public void Dispose() => _listener.Stop();

    private void Accept()
    {
        try
        {
            while (true)
            {
                var client = _listener.AcceptTcpClient();
                new Thread(() => Serve(client)) { IsBackground = true }.Start();
            }
        }
        catch (SocketException)
        {
            /* The listener is stopped when the relay is disposed. */
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private void Serve(TcpClient client)
    {
        using (client)
        using (var server = new TcpClient())
        {
            try
            {
                server.Connect(IPAddress.Loopback, _target);
                var up = new Thread(() => Copy(client, server)) { IsBackground = true };
                up.Start();
                Copy(server, client);
                /* The client's side stays open until the client closes it: closing it while the client's own close message is unread would reset it. */
                up.Join(TimeSpan.FromSeconds(30));
            }
            catch (SocketException)
            {
            }
            catch (IOException)
            {
            }
        }
    }

    private static void Copy(TcpClient from, TcpClient to)
    {
        var buffer = new byte[16384];
        try
        {
            var source = from.GetStream();
            var sink = to.GetStream();
            int read;
            while ((read = source.Read(buffer, 0, buffer.Length)) > 0)
                sink.Write(buffer, 0, read);
        }
        catch (IOException)
        {
            /* The server's reset after its reply: what it sent before was read and forwarded above. */
        }
        catch (ObjectDisposedException)
        {
        }
        finally
        {
            try
            {
                to.Client.Shutdown(SocketShutdown.Send);
            }
            catch (SocketException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }
}
