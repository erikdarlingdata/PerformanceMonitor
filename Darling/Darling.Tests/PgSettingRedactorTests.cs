// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4348 — the monitoring role's <c>pg_monitor</c> grant includes <c>pg_read_all_settings</c>, so
/// <c>PgServerConfigCollector</c> sees <c>GUC_SUPERUSER_ONLY</c> settings such as a standby's
/// <c>primary_conninfo</c>, which can carry a replication password in plain text. These pin
/// <see cref="PgSettingRedactor"/>'s rules directly, without a database, so the corpus runs on every build.
///
/// <para>The class runs in <c>[Collection("timing")]</c>, which does not run in parallel with any other collection: its scaling check compares wall-clock times, and
/// on a busy machine the rest of the suite could slow every repeat of the larger size past the bar (#4788).</para>
/// </summary>
[Collection("timing")]
public sealed class PgSettingRedactorTests
{
    /// <summary>
    /// Runs one <see cref="PgSettingRedactor.Redact"/> call with <see cref="PgSettingRedactor.MatchTimeoutForTest"/>
    /// forced to a generous 10s for just that call via <see cref="GenerousRedactorTimeout"/>, which restores
    /// whatever value was there before (not a hard null) once the <c>using</c> scope ends, even if the call
    /// throws — so a caller nested inside some other override is not clobbered once this call returns. Every
    /// exact-output correctness assertion in this class goes through this one seam (test-only flake fix, no
    /// issue number): the production 100ms
    /// <see cref="PgSettingRedactor.TimeBoundPattern"/> timeout is a real budget on a quiet box, but a loaded
    /// runner's own scheduling delay — not real backtracking — can push even genuinely linear matching past
    /// it, and <see cref="PgSettingRedactor.Redact"/> cannot tell that apart from catastrophic backtracking:
    /// both mask the value WHOLE, which then fails an exact-output equality check on otherwise-correct output
    /// (seen live: <c>RedactsPerTheRuling_AndIsIdempotent</c> with <c>name: "archive_command", value:
    /// "sshpass -p hunter2 ssh user@host"</c> failed on a loaded dev run and passed cleanly alone). Real
    /// catastrophic backtracking still blows past the 10s budget too, so this stays the primary guard against
    /// it (a planted catastrophic pattern proves this — see PR #4663's body for the RED run). A test whose
    /// whole point IS the production timeout — <c>ForcedTimeout_MasksWholeValue_AndNamesOnlyTheSetting</c>,
    /// <c>ForcedTimeout_ThrowingCallback_StillReturnsMaskAndDoesNotThrow</c> — sets its own short override
    /// instead of calling this helper.
    /// </summary>
    private static string? RedactUnderGenerousTimeout(string? name, string? value, Action<string?>? onMatchTimeout = null)
    {
        using var _ = GenerousRedactorTimeout.Begin();
        return PgSettingRedactor.Redact(name, value, onMatchTimeout);
    }

    [Fact]
    public void RulesVersionIsPinned()
    {
        Assert.Equal(4, PgSettingRedactor.RulesVersion);
    }

    [Fact]
    public void NullValue_StaysNull()
    {
        Assert.Null(RedactUnderGenerousTimeout("primary_conninfo", null));
    }

    /// <summary>
    /// Every case both matches its expected redaction and is idempotent — redacting an already-redacted
    /// value must be a no-op, because the collector (new rows) and the S1b scrub (old rows, #4348) call
    /// the same redactor, and the scrub can run over rows a newer collector already redacted.
    /// </summary>
    public static IEnumerable<object[]> RedactionCases()
    {
        // Rules version 4: a password-family key written as JSON or YAML inside a value that is not masked whole.
        yield return new object[] { "app.settings_json",
            "{\"host\": \"db1\", \"password\": \"Kept4348s3cret\", \"port\": 5432}",
            "{\"host\": \"db1\", \"password\": \"********\", \"port\": 5432}" };
        yield return new object[] { "app.settings_json",
            "{'db_passwd': 'Kept4348pw', 'credential': 'Kept4348cr'}",
            "{'db_passwd': '********', 'credential': '********'}" };
        yield return new object[] { "app.settings_yaml",
            "host: db1\npassphrase: Kept4348yaml\nport: 5432",
            "host: db1\npassphrase: ********\nport: 5432" };
        // Negative control: a key that only STARTS with the word is not a header-shaped secret.
        yield return new object[] { "app.settings_json",
            "{\"password_encryption\": \"scram-sha-256\", \"host\": \"db1\"}",
            "{\"password_encryption\": \"scram-sha-256\", \"host\": \"db1\"}" };
        // Rules version 4: a percent-encoded query key that decodes to a longer password-family name.
        yield return new object[] { "primary_conninfo",
            "postgresql://alice@host/db?sslpass%77ord=Kept4348pw&sslmode=require",
            "postgresql://alice@host/db?sslpass%77ord=********&sslmode=require" };
        yield return new object[] { "primary_conninfo",
            "postgresql://alice@host/db?api%5Fto%6Ben=Kept4348tok",
            "postgresql://alice@host/db?api%5Fto%6Ben=********" };
        // Negative control: encoded keys whose decoded name is harmless, including sslkey (a file path, not a secret).
        yield return new object[] { "primary_conninfo",
            "postgresql://alice@host/db?ssl%6Bey=/etc/ssl/client.key&app%5Fname=x",
            "postgresql://alice@host/db?ssl%6Bey=/etc/ssl/client.key&app%5Fname=x" };
        // Rules version 3: an HTTP credential header in a command keeps its name and scheme and masks the credential.
        yield return new object[] { "archive_command",
            "curl -sf -H \"Authorization: Bearer Kept4348tok\" -T %p https://backup.example.com/wal/%f",
            "curl -sf -H \"Authorization: Bearer ********\" -T %p https://backup.example.com/wal/%f" };
        yield return new object[] { "archive_command",
            "curl -sf -H 'Authorization: Basic Kept4348dXNlcjpw' -T %p https://b/%f",
            "curl -sf -H 'Authorization: Basic ********' -T %p https://b/%f" };
        yield return new object[] { "restore_command",
            "curl -sf -H \"X-Api-Key: Kept4348key\" https://b/%f -o %p",
            "curl -sf -H \"X-Api-Key: ********\" https://b/%f -o %p" };
        // Rules version 3: curl's --oauth2-bearer takes a credential as its next token.
        yield return new object[] { "archive_command",
            "curl -sf --oauth2-bearer Kept4348tok456 -T %p https://b/%f",
            "curl -sf --oauth2-bearer ******** -T %p https://b/%f" };
        // Rules version 3: an escaped space inside an unquoted libpq or shell value is part of the value.
        yield return new object[] { "primary_conninfo",
            "user=rep password=abc\\ Kept4348rest host=h1 port=5432",
            "user=rep password=******** host=h1 port=5432" };
        yield return new object[] { "archive_command",
            "PGPASSWORD=abc\\ Kept4348sh pg_receivewal",
            "PGPASSWORD=******** pg_receivewal" };
        // A URI with no path whose query holds an '@' is read the way libpq reads it: user h1, and a password that
        // runs to the '@' (5432?application_name=x). Both it and the password parameter are masked.
        yield return new object[] { "primary_conninfo",
            "postgresql://h1:5432?application_name=x@y&password=Kept4348z",
            "postgresql://h1:********@y&password=********" };
        yield return new object[] { "primary_conninfo",
            "postgresql://h1:5432/db?sslmode=require&password=Kept4348q&application_name=a@b",
            "postgresql://h1:5432/db?sslmode=require&password=********&application_name=a@b" };

        // A URI password runs to the last '@' of the authority, whatever it holds: '#', '?', both, or an '@'.
        yield return new object[] { "primary_conninfo",
            "postgresql://repl:Xy#9k?Lm2@host/db",
            "postgresql://repl:********@host/db" };
        yield return new object[] { "primary_conninfo",
            "postgresql://repl:Xy#9k?Lm2@primary:5432/postgres",
            "postgresql://repl:********@primary:5432/postgres" };
        yield return new object[] { "primary_conninfo",
            "postgresql://u:Kept#4348b@h/d",
            "postgresql://u:********@h/d" };
        yield return new object[] { "primary_conninfo",
            "postgresql://u:Kept?4348b@h/d",
            "postgresql://u:********@h/d" };
        yield return new object[] { "primary_conninfo",
            "postgresql://u:Kept#?4348b@h/d",
            "postgresql://u:********@h/d" };
        yield return new object[] { "primary_conninfo",
            "postgresql://u:Kept@4348b@h/d",
            "postgresql://u:********@h/d" };
        yield return new object[] { "primary_conninfo",
            "postgresql://:Xy#9k?Lm2@h/d",
            "postgresql://:********@h/d" };

        // An assignment's unquoted value ends at '&' only inside a URI's query; elsewhere it runs to the next space.
        yield return new object[] { "primary_conninfo",
            "Server=x;Password=ab&amp;cd;Database=y",
            "Server=x;Password=********" };
        yield return new object[] { "primary_conninfo",
            "Server=x;Password=ab&cd;Database=y",
            "Server=x;Password=********" };
        yield return new object[] { "archive_command",
            "PGPASSWORD=ab&cd pg_receivewal -h x",
            "PGPASSWORD=******** pg_receivewal -h x" };
        yield return new object[] { "primary_conninfo",
            "postgresql://h/db?sslmode=require&token=ab&application_name=a",
            "postgresql://h/db?sslmode=require&token=********&application_name=a" };

        // A secret HTTP header is masked after its name whatever scheme follows; a known scheme word is kept.
        yield return new object[] { "archive_command",
            "curl -H \"Authorization: Splunk Kept4348tok\" https://b/x",
            "curl -H \"Authorization: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"Authorization: SSWS Kept4348tok\" https://b/x",
            "curl -H \"Authorization: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"Authorization: SharedKey acct:Kept4348sig\" https://b/x",
            "curl -H \"Authorization: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIA/20260101/us/s3/aws4_request,SignedHeaders=host,Signature=Kept4348sig",
            "Authorization: ********" };
        yield return new object[] { "archive_command",
            "Authorization: Digest username=\"u\", realm=\"r\", response=\"Kept4348resp\"",
            "Authorization: Digest ********" };
        yield return new object[] { "archive_command",
            "Authorization: NTLM Kept4348tlm",
            "Authorization: NTLM ********" };
        yield return new object[] { "archive_command",
            "Authorization: Negotiate Kept4348neg",
            "Authorization: Negotiate ********" };
        yield return new object[] { "archive_command",
            "Proxy-Authorization: Basic Kept4348dXNlcjpw",
            "Proxy-Authorization: Basic ********" };
        yield return new object[] { "archive_command",
            "curl -H \"X-Vault-Token: Kept4348v\" https://b/x",
            "curl -H \"X-Vault-Token: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"X-Auth-Token: Kept4348a\" https://b/x",
            "curl -H \"X-Auth-Token: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"Private-Token: Kept4348p\" https://b/x",
            "curl -H \"Private-Token: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"X-Goog-Api-Key: Kept4348g\" https://b/x",
            "curl -H \"X-Goog-Api-Key: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"apikey: Kept4348k\" https://b/x",
            "curl -H \"apikey: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H \"Cookie: sid=Kept4348c; csrf=Kept4348d\" https://b/x",
            "curl -H \"Cookie: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "Set-Cookie: session=Kept4348s",
            "Set-Cookie: ********" };

        // A quoted cookie value, and curl's own cookie options.
        yield return new object[] { "archive_command",
            "curl -H 'Cookie: theme=\"dark\"; sid=Kept5698a' https://b/x",
            "curl -H 'Cookie: ********' https://b/x" };
        yield return new object[] { "archive_command",
            "Cookie: a=\"Kept5698b\"",
            "Cookie: ********" };
        yield return new object[] { "archive_command",
            "Set-Cookie: a=\"Kept5698c\"; Path=/",
            "Set-Cookie: ********" };
        yield return new object[] { "archive_command",
            "curl -H \"Cookie: a=\\\"Kept5698d\\\"\" https://b/x",
            "curl -H \"Cookie: ********\" https://b/x" };
        yield return new object[] { "archive_command",
            "curl -b sid=Kept5698e https://b/x",
            "curl -b ******** https://b/x" };
        yield return new object[] { "archive_command",
            "curl -s --cookie \"sid=Kept5698 f\" https://b/x",
            "curl -s --cookie ******** https://b/x" };
        yield return new object[] { "archive_command",
            "curl --cookie=sid=Kept5698g https://b/x",
            "curl --cookie ******** https://b/x" };
        yield return new object[] { "archive_command",
            "curl -H 'X: y' -b 'sid=\"Kept5698h\"' https://b/x",
            "curl -H 'X: y' -b ******** https://b/x" };
        yield return new object[] { "archive_command",
            "a=1;Authorization: Basic Kept4348z",
            "a=1;Authorization: Basic ********" };
        yield return new object[] { "archive_command",
            "x,Cookie: Kept4348z",
            "x,Cookie: ********" };
        yield return new object[] { "archive_command",
            "{\"Authorization\": \"Bearer Kept4348t\"}",
            "{\"Authorization\": \"Bearer ********\"}" };

        // libpq password keyword: unquoted, first / middle / last, spaces around '='.
        yield return new object[] { "primary_conninfo",
        "password=hunter2 host=127.0.0.1 port=5432 user=replicator application_name=s1a",
        "password=******** host=127.0.0.1 port=5432 user=replicator application_name=s1a" };
        yield return new object[] { "primary_conninfo",
        "host=127.0.0.1 password=hunter2 port=5432",
        "host=127.0.0.1 password=******** port=5432" };
        yield return new object[] { "primary_conninfo",
        "host=127.0.0.1 port=5432 password=hunter2",
        "host=127.0.0.1 port=5432 password=********" };
        yield return new object[] { "primary_conninfo",
        "host=a password = hunter2 user=b",
        "host=a password=******** user=b" };
        // libpq password keyword: quoted, with '\'' and '\\' escapes inside the quotes.
        yield return new object[] { "primary_conninfo",
        "password='hunter2' host=foo",
        "password=******** host=foo" };
        yield return new object[] { "primary_conninfo",
        @"password='it\'s\\a secret' host=foo",
        "password=******** host=foo" };
        // sslpassword — a distinct libpq keyword, not a substring match on "password".
        yield return new object[] { "primary_conninfo",
        "sslpassword=hunter2 sslmode=require",
        "sslpassword=******** sslmode=require" };
        yield return new object[] { "primary_conninfo",
        "sslpassword='hunter2' sslmode=require",
        "sslpassword=******** sslmode=require" };
        // URI form: user info with and without a password, several hosts, percent-encoding, a query parameter.
        yield return new object[] { "primary_conninfo",
        "postgresql://alice@host1:5432,host2:5432/db",
        "postgresql://alice@host1:5432,host2:5432/db" };
        yield return new object[] { "primary_conninfo",
        "postgresql://alice:hunter2@host1:5432,host2:5432/db",
        "postgresql://alice:********@host1:5432,host2:5432/db" };
        yield return new object[] { "primary_conninfo",
        "postgresql://alice:hun%40ter2@host/db",
        "postgresql://alice:********@host/db" };
        yield return new object[] { "primary_conninfo",
        "postgresql://alice@host/db?sslmode=require&password=hunter2",
        "postgresql://alice@host/db?sslmode=require&password=********" };
        // An empty user name in the URI's user info still carries a password to libpq.
        yield return new object[] { "primary_conninfo",
        "postgresql://:hunter2@primary:5432/db",
        "postgresql://:********@primary:5432/db" };
        // assignment / option whose NAME contains PASSWORD, PASSWD, SECRET or TOKEN.
        yield return new object[] { "archive_command",
        "PGPASSWORD=hunter2 psql -c 'select 1'",
        "PGPASSWORD=******** psql -c 'select 1'" };
        yield return new object[] { "archive_command",
        "AWS_SECRET_ACCESS_KEY=hunter2secret wal-g wal-push %p",
        "AWS_SECRET_ACCESS_KEY=******** wal-g wal-push %p" };
        yield return new object[] { "restore_command",
        "pg_dump --password=hunter2 --host=foo",
        "pg_dump --password=******** --host=foo" };
        yield return new object[] { "restore_command",
        @"pg_dump --password=""hunter 2"" --host=foo",
        "pg_dump --password=******** --host=foo" };
        // A space-separated option with no '='.
        yield return new object[] { "archive_command",
        "mycmd --password hunter2 %p",
        "mycmd --password ******** %p" };
        yield return new object[] { "archive_command",
        "aws s3 cp s3://b/%f %p --secret-access-key hunter2secret",
        "aws s3 cp s3://b/%f %p --secret-access-key ********" };
        // The spaced-option path uses the same name list as the assignment path.
        yield return new object[] { "archive_command",
        "gpg --passphrase S1 --decrypt %p",
        "gpg --passphrase ******** --decrypt %p" };
        yield return new object[] { "archive_command",
        "openssl enc -pass pass:S3 -d",
        "openssl enc -pass ******** -d" };
        yield return new object[] { "archive_command",
        "mycmd --encryption-key S4 %p",
        "mycmd --encryption-key ******** %p" };
        yield return new object[] { "archive_command",
        "mycmd --credentials S5 %p",
        "mycmd --credentials ******** %p" };
        yield return new object[] { "archive_command",
        "mycmd --no-password -h x %p",
        "mycmd --no-password -h x %p" };
        // A quoted value glued to a trailing ';' rather than whitespace.
        yield return new object[] { "archive_command",
        "export PGPASSWORD='hunter 2'; psql",
        "export PGPASSWORD=******** psql" };
        yield return new object[] { "primary_conninfo",
        "password='x'host=y",
        "password=********" };
        // Backup-tool secret variable names covered by the assignment list.
        yield return new object[] { "archive_command",
        "WALG_LIBSODIUM_KEY=hunter2 wal-g wal-push %p",
        "WALG_LIBSODIUM_KEY=******** wal-g wal-push %p" };
        yield return new object[] { "archive_command",
        "AZURE_STORAGE_ACCESS_KEY=hunter2 wal-g wal-push %p",
        "AZURE_STORAGE_ACCESS_KEY=******** wal-g wal-push %p" };
        yield return new object[] { "archive_command",
        "WALG_PGP_KEY_PASSPHRASE=hunter2 wal-g wal-push %p",
        "WALG_PGP_KEY_PASSPHRASE=******** wal-g wal-push %p" };
        yield return new object[] { "restore_command",
        "PGBACKREST_REPO1_CIPHER_PASS=hunter2 pgbackrest restore",
        "PGBACKREST_REPO1_CIPHER_PASS=******** pgbackrest restore" };
        // KEY is bounded to its own segment, so libpq's sslkey keyword is never touched.
        yield return new object[] { "primary_conninfo",
        "sslkey=/path/to/client.key sslmode=require",
        "sslkey=/path/to/client.key sslmode=require" };
        // ssl_passphrase_command: whole value masked; empty stays empty.
        yield return new object[] { "ssl_passphrase_command",
        "/usr/bin/cat /etc/ssl/passphrase-hunter2.txt",
        "********" };
        yield return new object[] { "ssl_passphrase_command",
        "",
        "" };
        // extension setting (dotted name): whole value masked when a segment names a secret.
        yield return new object[] { "anon.salt", "s0mesalt", "********" };
        yield return new object[] { "myext.api_key", "AKIAABCDEFG", "********" };
        // the substring decision, pinned: "key" matches wherever it appears in the last segment, not only as
        // its own word — myext.turkey_interval is not about a key at all, and is still masked in full.
        yield return new object[] { "myext.turkey_interval", "anything", "********" };
        // negative: myext.keep_alive does not contain any marker (password/passwd/passphrase/secret/salt/token/key/
        // credential/pwd) as a substring of "keep_alive", so its value is left alone.
        yield return new object[] { "myext.keep_alive", "30s", "30s" };
        // "credential" and "pwd" are whole-value markers, and a marker in ANY
        // dot-separated segment counts, not only the last one.
        yield return new object[] { "myext.api_credentials", "AKIAABCDEFG", "********" };
        yield return new object[] { "app.db_pwd", "hunter2", "********" };
        yield return new object[] { "vault.secret.value", "hunter2", "********" };
        // Edge forms, probe-confirmed.
        yield return new object[] { "primary_conninfo",
        "postgresql://u:pa S8@h/db",
        "postgresql://u:********@h/db" };
        yield return new object[] { "restore_command",
        "password = S16 host=foo",
        "password=******** host=foo" };
        // curl user:password in -u / --user: the password part is masked, the user name kept.
        yield return new object[] { "restore_command",
        "curl -u admin:S22",
        "curl -u admin:********" };
        // A quoted value with an embedded space is masked WHOLE, not just up to the space.
        yield return new object[] { "restore_command",
        "curl -u u:\"a b\"",
        "curl -u u:********" };
        // A backslash-escaped double quote inside the quoted value does not end it early.
        yield return new object[] { "restore_command",
        "curl --user \"u:it\\\"s\"",
        "curl --user u:********" };
        yield return new object[] { "primary_conninfo",
        "password='S5 unterminated",
        "password=********" };
        yield return new object[] { "primary_conninfo",
        "password='it\\\nhas a newline' host=foo",
        "password=******** host=foo" };
        // must not change at all.
        yield return new object[] { "password_encryption", "scram-sha-256", "scram-sha-256" };
        // PASS is a deliberately unbounded substring (unlike the bounded KEY segment test), so a libpq
        // passfile keyword is masked too (over-masking is the safe direction, #4348).
        yield return new object[] { "unix_socket_directories", "passfile=/x/.pgpass", "passfile=********" };
        yield return new object[] { "primary_conninfo", "host=a user=b", "host=a user=b" };
        yield return new object[] { "primary_conninfo", "", "" };
        // A percent-encoded key name in a URI query — %77 is 'w', so
        // pass%77ord decodes to "password". The key text itself stays encoded in the output; only the value
        // is masked. Untouched neighbour: an encoded key that does NOT decode to a password marker is left alone.
        yield return new object[] { "primary_conninfo",
        "postgresql://alice@host/db?pass%77ord=hunter2",
        "postgresql://alice@host/db?pass%77ord=********" };
        // Every key character percent-encoded — %70ass%77ord decodes to "password" the same way a
        // partially-encoded key does; the whole key stays encoded in the output.
        yield return new object[] { "primary_conninfo",
        "postgresql://alice@host/db?%70ass%77ord=hunter2",
        "postgresql://alice@host/db?%70ass%77ord=********" };
        yield return new object[] { "primary_conninfo",
        "postgresql://alice@host/db?us%65r=x",
        "postgresql://alice@host/db?us%65r=x" };
        // A double-quoted "password = x" assignment (quote before the name, spaces around '=').
        // Untouched neighbour: an adjacent unrelated quoted field stays as it is.
        yield return new object[] { "custom.json_blob",
        "{\"password\" = \"hunter2\", \"host\" = \"foo\"}",
        "{\"password\" = \"********\", \"host\" = \"foo\"}" };
        // An unquoted name with a double-quoted value and spaces around '=' is LibpqPasswordKeyword's
        // shape (no quote sits before the bare name "password", so QuotedSpacedAssignment never engages
        // here), and that rule tightens the spacing around '=' the same way the unquoted-value case at the
        // top of this list does ("host=a password = hunter2 user=b" -> "...password=******** ...") --
        // consistent tightening, not a special case for a quoted value.
        yield return new object[] { "custom.json_blob",
        "password = \"hunter2\"",
        "password=********" };
        // A whole assignment sharing ONE quote pair -- the name has no separate closing quote of its own, so
        // the value's only closing quote is the outer one coming back around.
        yield return new object[] { "custom.json_blob",
        "\"password = hunter2\"",
        "\"password = ********\"" };
        yield return new object[] { "custom.json_blob",
        "'pwd = abc'",
        "'pwd = ********'" };
        // Untouched neighbour: a quoted assignment whose name carries no secret marker is left alone.
        yield return new object[] { "custom.json_blob",
        "\"host = foo\"",
        "\"host = foo\"" };
        // curl -u user:x and --user user:x mask the part after the colon, not the user name.
        yield return new object[] { "archive_command",
        "curl -u admin:hunter2 https://x",
        "curl -u admin:******** https://x" };
        yield return new object[] { "archive_command",
        "curl --user admin:hunter2 https://x",
        "curl --user admin:******** https://x" };
        // Untouched neighbour: -u with no colon (no password at all) is left alone.
        yield return new object[] { "archive_command",
        "curl -u admin https://x",
        "curl -u admin https://x" };
        // A quoted value with an embedded space is masked whole, not just up to the first space.
        yield return new object[] { "archive_command",
        "curl -u \"admin:hunter 2\" https://x",
        "curl -u admin:******** https://x" };
        // Tightly-bound forms: -uuser:x, --user=user:x, --proxy-user, -U (case-sensitive), and untouched --USER.
        yield return new object[] { "archive_command",
        "curl -uadmin:hunter2 https://x",
        "curl -u admin:******** https://x" };
        yield return new object[] { "archive_command",
        "curl --user=admin:hunter2 https://x",
        "curl --user admin:******** https://x" };
        yield return new object[] { "archive_command",
        "curl --proxy-user admin:hunter2 https://x",
        "curl --proxy-user admin:******** https://x" };
        yield return new object[] { "archive_command",
        "curl -U admin:hunter2 https://x",
        "curl -U admin:******** https://x" };
        yield return new object[] { "archive_command",
        "curl --USER admin:hunter2 https://x",
        "curl --USER admin:hunter2 https://x" };
        // sshpass -p x, including the tightly-bound -px and the path-prefixed /usr/bin/sshpass.
        yield return new object[] { "archive_command",
        "sshpass -p hunter2 ssh user@host",
        "sshpass -p ******** ssh user@host" };
        yield return new object[] { "archive_command",
        "sshpass -phunter2 ssh user@host",
        "sshpass -p ******** ssh user@host" };
        yield return new object[] { "archive_command",
        "/usr/bin/sshpass -p hunter2 ssh user@host",
        "/usr/bin/sshpass -p ******** ssh user@host" };
        // A quoted sshpass value with an embedded space is masked whole.
        yield return new object[] { "archive_command",
        "sshpass -p \"hunter 2\" ssh user@host",
        "sshpass -p ******** ssh user@host" };
        // An earlier option before -p is allowed.
        yield return new object[] { "archive_command",
        "sshpass -v -p hunter2 ssh user@host",
        "sshpass -v -p ******** ssh user@host" };
        yield return new object[] { "archive_command",
        "sshpass -e -p hunter2 ssh user@host",
        "sshpass -e -p ******** ssh user@host" };
        // -p is case-sensitive: sshpass's own -P takes the SSH prompt text, not a password, so it stays
        // unmasked while the real -p value after it is masked.
        yield return new object[] { "archive_command",
        "sshpass -P prompt -p s3 ssh user@host",
        "sshpass -P prompt -p ******** ssh user@host" };
        // Untouched neighbour: sshpass with no -p at all (a file-based password) never matches.
        yield return new object[] { "archive_command",
        "sshpass -f /etc/sshpass.txt ssh user@host",
        "sshpass -f /etc/sshpass.txt ssh user@host" };
        // A quoted URI query password value with an embedded space is masked whole — the pre-existing
        // UriQueryPassword rule (fixed alongside the new ones, same quote-aware value alternation).
        yield return new object[] { "primary_conninfo",
        "https://x/db?sslmode=require&password=\"hunter 2\"",
        "https://x/db?sslmode=require&password=********" };
        // A quoted, percent-encoded-key query password with an embedded space is masked whole.
        yield return new object[] { "primary_conninfo",
        "https://x/db?pass%77ord=\"hunter 2\"",
        "https://x/db?pass%77ord=********" };
        // A SAS or pre-signed URL signature query parameter.
        yield return new object[] { "primary_conninfo",
        "https://acct.blob.core.windows.net/c/f?sig=abc123%2Fdef",
        "https://acct.blob.core.windows.net/c/f?sig=********" };
        yield return new object[] { "primary_conninfo",
        "https://b.s3.amazonaws.com/f?X-Amz-Signature=abc123",
        "https://b.s3.amazonaws.com/f?X-Amz-Signature=********" };
        yield return new object[] { "primary_conninfo",
        "https://storage.googleapis.com/b/f?X-Goog-Signature=abc123",
        "https://storage.googleapis.com/b/f?X-Goog-Signature=********" };
        // Untouched neighbour: an adjacent, unrelated query parameter next to a signature stays as it is.
        yield return new object[] { "primary_conninfo",
        "https://acct.blob.core.windows.net/c/f?sv=2024&sig=abc123",
        "https://acct.blob.core.windows.net/c/f?sv=2024&sig=********" };
        // Allowlist check against the new rules: an allowlisted policy name stays untouched by every new regex.
        yield return new object[] { "rds.accepted_password_auth_method", "md5+password", "md5+password" };

    }

    [Theory]
    [MemberData(nameof(RedactionCases))]
    public void RedactsPerTheRuling_AndIsIdempotent(string name, string value, string expected)
    {
        var actual = RedactUnderGenerousTimeout(name, value);

        Assert.Equal(expected, actual);

        // f(f(x)) == f(x): re-running the redactor over its own output changes nothing further.
        Assert.Equal(actual, RedactUnderGenerousTimeout(name, actual));
    }

    /// <summary>curl's cookie option is read only as curl's: a cookie file the command writes, and another command's
    /// <c>-b</c>, are not cookie values.</summary>
    [Theory]
    [InlineData("curl --cookie-jar jar.txt https://b/x")]
    [InlineData("curl -c jar.txt https://b/x")]
    [InlineData("pg_dump -b -Fc db")]
    [InlineData("Cookie-Policy: none")]
    public void ACookieOptionOfAnotherCommand_IsKept(string value)
    {
        Assert.Equal(value, RedactUnderGenerousTimeout("archive_command", value));
    }

    /// <summary>
    /// Every rule applies wherever the value's own text says so — not only to <c>primary_conninfo</c>.
    /// A password can hide behind an <c>archive_command</c> or <c>restore_command</c> just as easily.
    /// </summary>
    [Fact]
    public void EmbeddedSecretRulesAreNotGatedOnTheSettingName()
    {
        Assert.Equal(
            "PGPASSWORD=******** psql",
            RedactUnderGenerousTimeout("restore_command", "PGPASSWORD=hunter2 psql"));
    }

    [Fact]
    public void NeverThrows_OnEmptyName()
    {
        var result = RedactUnderGenerousTimeout(string.Empty, "password=hunter2");

        Assert.Equal("password=********", result);
    }

    [Fact]
    public void NeverThrows_OnNullName()
    {
        var result = RedactUnderGenerousTimeout(null, "password=hunter2");

        Assert.Equal("password=********", result);
    }

    // These three names are password POLICY settings, not secrets — the allowlist keeps them
    // unmasked even though "password" sits in the dotted name.
    [Theory]
    [InlineData("rds.accepted_password_auth_method", "md5+password")]
    [InlineData("RDS.ACCEPTED_PASSWORD_AUTH_METHOD", "md5+password")]
    [InlineData("rds.restrict_password_commands", "on")]
    [InlineData("passwordcheck.min_password_length", "8")]
    public void AllowlistedPolicyNames_AreNotMasked(string name, string value)
    {
        Assert.Equal(value, RedactUnderGenerousTimeout(name, value));
    }

    // Rules version 4: an extension-scoped setting whose name has one of these as a whole token is masked whole.
    [Theory]
    [InlineData("app.jwt", "eyJhbGciOiJIUzI1NiJ9.e30.Kept4348sig")]
    [InlineData("app.JWT", "eyJhbGciOiJIUzI1NiJ9.e30.Kept4348sig")]
    [InlineData("app.auth", "Kept4348")]
    [InlineData("web.bearer", "Kept4348")]
    [InlineData("web.session_cookie", "Kept4348")]
    [InlineData("web.oauth", "Kept4348")]
    [InlineData("tls.pem", "-----BEGIN CERTIFICATE-----")]
    [InlineData("tls.private", "Kept4348")]
    [InlineData("sign.hmac", "Kept4348")]
    [InlineData("sink.dsn", "https://k@o.example/1")]
    [InlineData("app.authorization", "Bearer Kept4348")]
    public void ExtensionSettingsNamedWithAWholeSecretTokenAreMasked(string name, string value)
    {
        Assert.Equal("********", RedactUnderGenerousTimeout(name, value));
    }

    // Negative control: the markers are whole tokens, so a harmless name that merely contains one is left readable, and
    // an undotted core setting is never masked by name.
    [Theory]
    [InlineData("app.authentication_timeout", "60")]
    [InlineData("app.privatelink_enabled", "on")]
    [InlineData("app.authority_count", "3")]
    [InlineData("app.pemission_mode", "0600")]
    [InlineData("auth_delay.milliseconds", "500")]
    [InlineData("authentication_timeout", "1min")]
    [InlineData("ssl_cert_file", "server.pem")]
    public void ExtensionSettingsThatOnlyContainASecretWordInsideAnotherWordAreNotMasked(string name, string value)
    {
        Assert.Equal(value, RedactUnderGenerousTimeout(name, value));
    }

    // Negative case: a REAL secret next to an allowlisted name in the same batch is still masked — the
    // allowlist is name-exact, not a blanket "don't touch anything dotted with .password. in it" escape.
    [Fact]
    public void AllowlistedPolicyName_DoesNotShieldARealSecretElsewhere()
    {
        Assert.Equal("md5+password", RedactUnderGenerousTimeout("rds.accepted_password_auth_method", "md5+password"));
        Assert.Equal("********", RedactUnderGenerousTimeout("app.db_password", "fake-secret-value"));
    }

    /// <summary>
    /// #4348: a frozen list of inputs whose expected output is hard-coded from dev's redactor (pre-lookahead),
    /// captured independently of <see cref="RedactionCases"/> above. Its job is narrower than that member's:
    /// it pins that the linear-pre-check change added to <c>AssignmentSecretName</c>, <c>OptionSecretSpaced</c>
    /// and <c>QuotedSpacedAssignment</c> (#4348) changed no match, only how the engine gets there. A
    /// regression there would show up here even if a future edit also touched the corpus above.
    /// </summary>
    [Theory]
    [InlineData("archive_command", "xpassword=s", "xpassword=********")]
    [InlineData("archive_command", "a.password=s", "a.password=********")]
    [InlineData("archive_command", "my-token=s", "my-token=********")]
    [InlineData("archive_command", "env PGPASSWORD=s cmd", "env PGPASSWORD=******** cmd")]
    [InlineData("archive_command", "--db.password=s", "--db.password=********")]
    [InlineData("archive_command", "-Dpassword=s", "-Dpassword=********")]
    [InlineData("archive_command", "foo.bar.PGPASSWORD=s", "foo.bar.PGPASSWORD=********")]
    [InlineData("archive_command", "a;PGPASSWORD=s", "a;PGPASSWORD=********")]
    [InlineData("archive_command", "sslkey=s", "sslkey=s")]
    [InlineData("archive_command", "ab-KEY-cd=s", "ab-KEY-cd=********")]
    [InlineData("archive_command", "abc--password=s", "abc--password=********")]
    [InlineData("archive_command", "password = \"hunter2\"", "password=********")]
    [InlineData("archive_command", "postgresql://u:p@h/db", "postgresql://u:********@h/db")]
    [InlineData("archive_command", "host=h password=p", "host=h password=********")]
    [InlineData("archive_command", "https://h/?password=p&x=1", "https://h/?password=********&x=1")]
    [InlineData("archive_command", "sshpass -p p ssh h", "sshpass -p ******** ssh h")]
    [InlineData("archive_command", "curl -u a:b", "curl -u a:********")]
    [InlineData("password_encryption", "password_encryption", "password_encryption")]
    [InlineData("archive_command", "host=localhost port=5432 dbname=mydb", "host=localhost port=5432 dbname=mydb")]
    [InlineData("archive_command", "application_name=myapp", "application_name=myapp")]
    [InlineData("archive_command", "sslmode=verify-full", "sslmode=verify-full")]
    [InlineData("archive_command", "passfile=/x/.pgpass", "passfile=********")]
    [InlineData("archive_command", "keep_alive=on", "keep_alive=on")]
    [InlineData("archive_command", "monkey=1", "monkey=1")]
    [InlineData("archive_command", "user=alice dbname=x", "user=alice dbname=x")]
    [InlineData("archive_command", "connect_timeout=10", "connect_timeout=10")]
    [InlineData("archive_command", "statement_timeout=5000", "statement_timeout=5000")]
    [InlineData("archive_command", "search_path=public", "search_path=public")]
    [InlineData("archive_command", "log_min_duration_statement=250", "log_min_duration_statement=250")]
    [InlineData("archive_command", "archive_command=/bin/true", "archive_command=/bin/true")]
    [InlineData("archive_command", "-Dpassword hunter2", "-Dpassword ********")]
    [InlineData("archive_command", "--passphrase secret123", "--passphrase ********")]
    [InlineData("archive_command", "openssl enc -pass pass:x", "openssl enc -pass ********")]
    [InlineData("archive_command", "rds.accepted_password_auth_method", "rds.accepted_password_auth_method")]
    [InlineData("vault.secret", "anything", "********")]
    [InlineData("anon.salt", "seedvalue", "********")]
    [InlineData("myext.api_key", "kv", "********")]
    [InlineData("myext.keep_alive", "on", "on")]
    [InlineData("ssl_passphrase_command", "echo x", "********")]
    [InlineData("archive_command", "pg_password=abc", "pg_password=********")]
    public void FrozenParityWithPreviousRedactor(string name, string value, string expectedFromDev)
    {
        Assert.Equal(expectedFromDev, RedactUnderGenerousTimeout(name, value));
    }

    /// <summary>
    /// #4348: a long, no-separator input must stay close to O(n) through <see cref="PgSettingRedactor.Redact"/>
    /// — not blow up catastrophically (quadratic-or-worse) the way an unguarded lookaround can on a run with no
    /// separator to anchor on. The previous version of this test asserted a fixed 50ms wall-clock budget at
    /// 32,000 characters; that is exactly what a loaded CI runner cannot promise even for genuinely linear
    /// work, and it went red at precisely 50ms during a loaded full-suite run while the class passed alone
    /// (test-only flake fix, no issue number). This version asserts two things instead, both measured in the
    /// same run so a loaded runner moves them together:
    /// <list type="bullet">
    /// <item>the redacted OUTPUT at each size is exactly what a linear, non-timed-out pass produces, checked
    /// through <see cref="RedactUnderGenerousTimeout"/> (see its doc comment for why) instead of calling
    /// <see cref="PgSettingRedactor.Redact"/> directly. This is still the primary guard: real catastrophic
    /// backtracking blows past that helper's 10s budget too, and THAT wrong output is what this assertion
    /// catches, independent of timing (a planted catastrophic pattern proves this -- see PR #4663's body for
    /// the RED run);</item>
    /// <item>elapsed time at 32,000 characters stays well under quadratic relative to a 2,000-character
    /// baseline, measured as the best ratio of several back-to-back pairs (a min, not a mean, so one GC pause or
    /// scheduler hiccup can't drag the number up). Linear scaling gives about a 16x ratio (32000 / 2000);
    /// catastrophic backtracking that stays just under the 100ms timeout at both sizes — where the output
    /// assertion above would not catch it — pushes the ratio toward 256x (16x squared). The bar sits at 64x:
    /// comfortably above the ~16x a linear pass measures, comfortably below the ~256x a quadratic one
    /// would. The baseline is floored at 1ms before dividing, because a 2,000-character pass can take a
    /// fraction of a millisecond, where timer noise would swing the ratio. So while the baseline is under
    /// 1ms the bar is really 64ms at 32,000 characters (still the minimum of the repeats), and a machine slow
    /// enough to push the baseline past 1ms raises the bar with it.</item>
    /// </list>
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void LongInputWithNoSeparator_ScalesNearLinearlyNotCatastrophically(bool trailingAssignment)
    {
        const int BaselineLength = 2000;
        const int LargeLength = 32000; // 16x the baseline.
        const int Repeats = 7;

        var baselineBody = string.Concat(Enumerable.Repeat("pass", BaselineLength / 4));
        var largeBody = string.Concat(Enumerable.Repeat("pass", LargeLength / 4));
        var baselineValue = trailingAssignment ? baselineBody + "=x" : baselineBody;
        var largeValue = trailingAssignment ? largeBody + "=x" : largeBody;
        var expectedBaseline = trailingAssignment ? baselineBody + "=********" : baselineBody;
        var expectedLarge = trailingAssignment ? largeBody + "=********" : largeBody;

        // Output check first, through the same RedactUnderGenerousTimeout helper every other exact-output
        // assertion in this class uses (see its doc comment for why). It no longer warms the compiled, timed
        // path below either way: with the override set, TimeBoundPattern.Replace builds a throwaway,
        // uncompiled Regex per pattern instead of touching the production _default instances, so the timing
        // loop's own MINIMUM of several repeats (below) absorbs any first-run cost on the production path
        // instead.
        Assert.Equal(expectedBaseline, RedactUnderGenerousTimeout("archive_command", baselineValue));
        Assert.Equal(expectedLarge, RedactUnderGenerousTimeout("archive_command", largeValue));

        // Timing repeats stay on the PRODUCTION path (no override): forcing the override here would make
        // every Redact call build a throwaway, uncompiled Regex per pattern, which would distort the
        // near-linear-scaling ratio this part measures.
        //
        // The two sizes alternate in pairs, baseline then large, and the best pair's ratio is judged. While the
        // baseline stays under the 1ms floor every pair divides by the floor, so the ratio is the large run's
        // milliseconds and the check is that the fastest of the repeats takes under 64ms: the baseline runs between the
        // large ones are too short to space them out. A baseline past the floor raises its own pair's bar, which is
        // the only case the pairing changes. The class runs alone in the timing collection, so no parallel class shares
        // its CPU, and a wrong output (the assertions above) is what catches a quadratic that stays under the bar.
        var bestRatio = double.MaxValue;
        var bestLargeMs = 0.0;
        var bestBaselineMs = 0.0;
        for (var pair = 0; pair < Repeats; pair++)
        {
            var baselineMs = MinElapsedMilliseconds(() => PgSettingRedactor.Redact("archive_command", baselineValue), 1);
            var largeMs = MinElapsedMilliseconds(() => PgSettingRedactor.Redact("archive_command", largeValue), 1);

            // Floored at 1ms: a sub-millisecond baseline is mostly timer noise (see the summary above).
            var ratio = largeMs / Math.Max(baselineMs, 1.0);
            if (ratio < bestRatio)
            {
                bestRatio = ratio;
                bestLargeMs = largeMs;
                bestBaselineMs = baselineMs;
            }
        }

        Assert.True(
            bestRatio < 64,
            $"Expected near-linear scaling (~16x, {LargeLength} chars / {BaselineLength} chars) well under " +
            $"quadratic (256x); the best of {Repeats} pairs was {bestRatio:F1}x ({bestLargeMs:F3}ms / {bestBaselineMs:F3}ms).");
    }

    /// <summary>Runs <paramref name="action"/> <paramref name="repeats"/> times and returns the MINIMUM elapsed
    /// wall-clock time, in milliseconds, across those runs — a min, not a mean, so a single GC pause or
    /// scheduler hiccup on a loaded runner can't drag the reported number up.</summary>
    private static double MinElapsedMilliseconds(Func<string?> action, int repeats)
    {
        var best = double.MaxValue;
        for (var i = 0; i < repeats; i++)
        {
            var stopwatch = Stopwatch.StartNew();
            _ = action();
            stopwatch.Stop();
            best = Math.Min(best, stopwatch.Elapsed.TotalMilliseconds);
        }

        return best;
    }

    /// <summary>A value longer than a setting can be is masked whole, before any pattern runs.</summary>
    [Fact]
    public void AValueLongerThanTheCap_IsMaskedWhole_WithoutReadingIt()
    {
        var timeouts = 0;
        var value = "host=h " + new string('a', PgSettingRedactor.MaxValueLength);

        Assert.Equal("********", PgSettingRedactor.Redact("primary_conninfo", value, _ => timeouts++));
        Assert.Equal(0, timeouts);
    }

    /// <summary>
    /// #4348: forcing a timeout via the <see cref="PgSettingRedactor.MatchTimeoutForTest"/> seam must mask
    /// the whole value, invoke the timeout callback with the setting's NAME only, and never throw.
    /// </summary>
    [Fact]
    public void ForcedTimeout_MasksWholeValue_AndNamesOnlyTheSetting()
    {
        var longValue = string.Concat(Enumerable.Repeat("ZQXV", 2000)) + "=x";
        string? loggedName = null;
        var callbackCount = 0;

        PgSettingRedactor.MatchTimeoutForTest = new TimeSpan(1);
        try
        {
            var result = PgSettingRedactor.Redact("archive_command", longValue, name =>
            {
                loggedName = name;
                callbackCount++;
            });

            Assert.Equal("********", result);
            Assert.Equal(1, callbackCount);
            Assert.Equal("archive_command", loggedName);
            Assert.DoesNotContain("ZQXV", loggedName ?? string.Empty);
        }
        finally
        {
            PgSettingRedactor.MatchTimeoutForTest = null;
        }
    }

    /// <summary>
    /// #4348: <see cref="PgSettingRedactor.Redact"/> is documented as never throwing. A callback that throws
    /// must not escape past a forced timeout — the value is already masked by that point.
    /// </summary>
    [Fact]
    public void ForcedTimeout_ThrowingCallback_StillReturnsMaskAndDoesNotThrow()
    {
        var longValue = string.Concat(Enumerable.Repeat("ZQXV", 2000)) + "=x";

        PgSettingRedactor.MatchTimeoutForTest = new TimeSpan(1);
        try
        {
            string? result = null;
            var ex = Record.Exception(() =>
                result = PgSettingRedactor.Redact("archive_command", longValue, _ => throw new InvalidOperationException("boom")));

            Assert.Null(ex);
            Assert.Equal("********", result);
        }
        finally
        {
            PgSettingRedactor.MatchTimeoutForTest = null;
        }
    }

    /// <summary>
    /// #4348: every <c>Compiled</c> pattern is warmed at type initialisation, before any real
    /// <see cref="PgSettingRedactor.Redact"/> call can return, so the first real call never pays a
    /// first-use JIT cost against the 100ms match timeout. This pins that the warmup ran (rather than
    /// re-deriving that fact from timing, which would be flaky by construction on a busy runner) and that a
    /// short, well-formed value is masked in PART, not masked whole, the way a spurious timeout would
    /// produce.
    /// </summary>
    [Fact]
    public void Warmup_RanBeforeFirstRealCall_AndShortValueIsNotMaskedWhole()
    {
        Assert.True(PgSettingRedactor.WarmedUp);

        // WarmedUp above is the timing-independent pin that warmup ran; this call only needs to confirm
        // ordinary correct redaction, same as every other exact-output assertion in this class, so it goes
        // through the same generous-timeout helper rather than the production timeout.
        var result = RedactUnderGenerousTimeout("archive_command", "PGPASSWORD=hunter2 psql -c 'select 1'");

        Assert.Equal("PGPASSWORD=******** psql -c 'select 1'", result);
    }

    /// <summary>
    /// #4348: warmup must reach each pattern's MATCH step, not only its scan (<c>TryFindNextPossibleStartingPosition</c>
    /// finding a candidate but <c>TryMatchAtCurrentPosition</c> never running). This pins that the warmup
    /// sample every <see cref="PgSettingRedactor.TimeBoundPattern"/> is warmed with actually produces at
    /// least one match for EVERY pattern in the list, so the match step is exercised, not skipped.
    /// </summary>
    [Fact]
    public void WarmupSample_MatchesEveryWarmedPattern()
    {
        Assert.NotEmpty(PgSettingRedactor.WarmedPatterns);

        foreach (var pattern in PgSettingRedactor.WarmedPatterns)
        {
            Assert.True(pattern.WarmupSampleMatches());
        }
    }
}
