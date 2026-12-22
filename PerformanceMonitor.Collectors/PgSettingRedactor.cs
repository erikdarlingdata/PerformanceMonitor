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
using System.Text.RegularExpressions;
using System.Threading;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Masks secrets out of a <c>pg_settings</c> / <c>pg_db_role_setting</c> value before it is stored (#4348):
/// <c>pg_monitor</c> reads superuser-only settings such as <c>primary_conninfo</c>, which holds a replication password.
/// <para>Only the secret is masked (libpq password keywords, URI passwords, secret-named assignments and options).
/// Host, port, user, dbname and application_name stay. <c>ssl_passphrase_command</c> and a dotted extension setting
/// with a secret-like segment are masked whole, a substring test that can only over-mask. Other core settings such as
/// <c>password_encryption</c> are not masked by name.</para>
/// <para>An already-masked marker maps onto itself, so <see cref="Redact"/> is idempotent: the one-time scrub of
/// stored rows may see redacted values.</para>
/// </summary>
public static class PgSettingRedactor
{
    /// <summary>
    /// Bumped when the rules above change so a value an older rule set left unmasked is masked. The one-time scrub
    /// (#4348) records the version it ran under, so a later change can tell which rows an older rule set scrubbed.
    /// </summary>
    public const int RulesVersion = 4;

    private const string Mask = "********";

    /// <summary>A sample that reaches every pattern's match step (#4348), used only to warm each compiled
    /// pattern's JIT ahead of the first real <see cref="Redact"/> call. Holds placeholder values only.</summary>
    private const string WarmupSample =
        "password=x sslpassword=y postgresql://u:p@h/?password=z&sig=s&X-Amz-Signature=t \"password\" = \"q\" --password w sshpass -p v curl -u a:b -H \"Authorization: Bearer c\" -b s=d -H 'Cookie: k=\"v\"'";

    /// <summary>An unquoted libpq or shell value: a run of non-whitespace in which a backslash escapes the next
    /// character, so an escaped space (<c>abc\ def</c>) is part of the value rather than its end. Earlier rules
    /// stopped at the first space and left the rest of such a value readable.</summary>
    private const string UnquotedValue = @"(?:\\[\s\S]|\S)*";

    /// <summary>The same for an assignment inside a URI's query string, which also ends at <c>&amp;</c>. Without it a URI's
    /// <c>token=...</c> value runs into the next parameter and masks it. Outside a query (a connection string's
    /// <c>Password=ab&amp;cd</c>, a shell assignment) <c>&amp;</c> belongs to the value, and the whole run to the next space
    /// is masked (<see cref="AssignmentSecretName"/>).</summary>
    private const string UnquotedQueryValue = @"(?:\\[\s\S]|[^\s&])*";

    /// <summary>The longest value <see cref="Redact"/> reads at all: a longer one is masked whole before any
    /// pattern runs. A setting's value is a few kB at most.</summary>
    internal const int MaxValueLength = 64 * 1024;

    /// <summary>
    /// A per-regex match-time bound (#4348): a pathological value could pin a lookaround-heavy pattern backtracking past
    /// the scrub's budget. Every pattern carries it, including the
    /// <see cref="System.Text.RegularExpressions.RegexOptions.NonBacktracking"/> ones, as a backstop.
    /// </summary>
    private static readonly TimeSpan MatchTimeout = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// A test seam (#4348): a test sets it to force <see cref="System.Text.RegularExpressions.RegexMatchTimeoutException"/>
    /// on a normal input. Null in production, where every pattern runs under its own <see cref="MatchTimeout"/>. A non-null
    /// value builds an uncompiled throwaway <see cref="Regex"/> per call. <see cref="AsyncLocal{T}"/> keeps parallel test
    /// classes from seeing each other's override.
    /// </summary>
    private static readonly AsyncLocal<TimeSpan?> _matchTimeoutForTest = new();

    internal static TimeSpan? MatchTimeoutForTest
    {
        get => _matchTimeoutForTest.Value;
        set => _matchTimeoutForTest.Value = value;
    }

    /// <summary>Wraps one lookaround-bearing pattern so it always runs under a match timeout, while still
    /// letting a test force a much shorter one via <see cref="MatchTimeoutForTest"/> without rebuilding
    /// every call on the production path.</summary>
    internal sealed class TimeBoundPattern
    {
        private readonly string _pattern;
        private readonly RegexOptions _options;
        private readonly Regex _default;

        public TimeBoundPattern(string pattern, RegexOptions options)
            : this(pattern, options, MatchTimeout)
        {
        }

        /// <summary>A pattern under its own timeout: <see cref="PgLogTextRedactor"/> reads fields up to 64 kB long
        /// and bounds its patterns more loosely than this type's 100&#160;ms.</summary>
        public TimeBoundPattern(string pattern, RegexOptions options, TimeSpan timeout)
        {
            _pattern = pattern;
            _options = options;
            _default = new Regex(pattern, options, timeout);
        }

        // The test seam's throwaway instance is interpreted: compiling a pattern per call would cost more than the
        // match it bounds, and the two engines match the same text the same way.
        private Regex Current => MatchTimeoutForTest is TimeSpan overrideTimeout
            ? new Regex(_pattern, _options & ~RegexOptions.Compiled, overrideTimeout)
            : _default;

        public string Replace(string input, MatchEvaluator evaluator) => Current.Replace(input, evaluator);

        public string Replace(string input, string replacement) => Current.Replace(input, replacement);

        public Match Match(string input) => Current.Match(input);

        public bool IsMatch(string input) => Current.IsMatch(input);

        /// <summary>Runs the default-timeout instance once on a sample that reaches every pattern's match step (#4348). A
        /// <see cref="RegexOptions.Compiled"/> pattern's IL is JITted on first use, and on a busy runner that can exceed
        /// <see cref="MatchTimeout"/> and spuriously mask the first real value. Warming at type initialisation pays it
        /// once. A timeout here is swallowed.</summary>
        public void Warmup()
        {
            // Catch-all, not only the timeout (#4348): ANY exception here, uncaught, would fail the static
            // constructor and leave the type permanently unusable (every later call throws
            // TypeInitializationException) — warmup exists to pre-pay a cost, never to gate whether the type
            // works at all.
            try
            {
                _default.IsMatch(WarmupSample);
            }
            catch
            {
            }
        }

        /// <summary>Runs <see cref="Warmup"/>'s sample through this pattern and reports whether it produced
        /// at least one match (#4348) — used only by the test that pins that warmup reaches every pattern's
        /// match step, not only its scan.</summary>
        internal bool WarmupSampleMatches() => _default.IsMatch(WarmupSample);
    }

    /// <summary>Names whose value is masked in full when the setting is extension-scoped (#4348), or when a
    /// marker sits in ANY dot-separated segment of the name, not only the last.</summary>
    private static readonly string[] WholeValueNameMarkers =
    {
        "password",
        "passwd",
        "passphrase",
        "secret",
        "salt",
        "token",
        "key",
        "credential",
        "pwd",
    };

    /// <summary>Markers that mask an extension-scoped setting's value in full only as a WHOLE token of its name (a run of
    /// letters and digits between separators, such as <c>app.jwt</c>). A substring test would mask harmless names:
    /// <c>auth</c> is inside <c>authentication_timeout</c>. The markers in <see cref="WholeValueNameMarkers"/> keep the
    /// substring test.</summary>
    private static readonly string[] WholeValueNameTokenList =
    {
        "auth",
        "authorization",
        "bearer",
        "cookie",
        "jwt",
        "oauth",
        "pem",
        "private",
        "hmac",
        "dsn",
    };

    private static readonly HashSet<string> WholeValueNameTokens =
        new(WholeValueNameTokenList, StringComparer.OrdinalIgnoreCase);

    /// <summary>Every word <see cref="IsWholeValueMasked"/> looks for in a dotted setting name: the substring markers
    /// plus the whole-token markers. The stored-row scrub's coarse name filter (<c>PgSettingScrub.CandidateNameTerms</c>)
    /// is built from THIS list, not from a copy, so a marker added here is selected there (#3684). A substring
    /// match is a superset of a whole-token match, which is what a coarse prefilter wants: the redactor decides.</summary>
    internal static IEnumerable<string> NameMarkerWords => WholeValueNameMarkers.Concat(WholeValueNameTokenList);

    /// <summary>A libpq <c>password</c>/<c>sslpassword</c> keyword inside a conninfo-shaped value. The keyword must start
    /// the string or follow whitespace, so this regex ignores <c>passfile</c>. <see cref="AssignmentSecretName"/> treats
    /// <c>PASS</c> as a substring and masks <c>passfile=...</c> whole, an accepted over-mask. The value is a libpq-quoted
    /// string (backslash escapes <c>\\</c> and <c>\'</c>, running to the end when the closing quote never arrives) plus any
    /// non-whitespace glued after the closing quote, or an unquoted non-whitespace run.</summary>
    private static readonly TimeBoundPattern LibpqPasswordKeyword = new(
        @"(?<=^|\s)(?<kw>sslpassword|password)\s*=\s*(?:'(?:\\[\s\S]|[^'\\])*(?:'|$)" + UnquotedValue + "|" + UnquotedValue + ")",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The password in a URI's user info, <c>scheme://user:secret@host</c> (the user may be empty). The class
    /// excludes only <c>/</c>: libpq reads user info up to the <c>@</c> before the first <c>/</c>, past <c>?</c>,
    /// <c>#</c>,
    /// spaces and NBSP. It runs to the LAST <c>@</c>, so a password holding <c>@</c> is masked whole.</summary>
    private static readonly TimeBoundPattern UriUserInfoPassword = new(
        @"://(?<user>[^:@/\s\u00A0]*):[^/]*@",
        RegexOptions.NonBacktracking | RegexOptions.CultureInvariant);

    /// <summary>A credential-bearing HTTP header in a command (<c>curl -H "Authorization: Bearer ..."</c>): any name
    /// ending in a secret word, masked to the closing quote or end of line. Only a leading auth scheme word is kept. A
    /// <c>Digest</c> value holds quotes of its own, so it is masked to the end of the line.</summary>
    private static readonly TimeBoundPattern HeaderSecret = new(
        @"(?<=^|[\s""'{,;(])(?<hdr>[\w-]*(?:Authorization|Token|Key|Secret|Auth|Cookie|Password|Passwd|Passphrase|Pwd|Credential))(?<nq>[""']?)[ \t]*:[ \t]*(?<q>[""']?)(?:(?<scheme>(?:Bearer|Basic|Token|Negotiate|NTLM)[ \t]+)(?<val>[^""'\r\n]+)|(?<scheme>Digest[ \t]+)(?<val>[^\r\n]+)|(?<val>[^""'\r\n]+))",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A <c>Cookie</c> or <c>Set-Cookie</c> header whose value is not opened by a quote of its own, so it can hold
    /// quoted cookie values (<c>Cookie: a="secret"</c>) that <see cref="HeaderSecret"/>'s value class stops at. The value
    /// is masked to the closing quote of the enclosing argument (a backslash-escaped quote does not end it), or to the end
    /// of the line outside a quoted argument. A value opened by its own quote (<c>{"Cookie": "a=1"}</c>) is
    /// <see cref="HeaderSecret"/>'s.</summary>
    private static readonly TimeBoundPattern CookieHeader = new(
        @"(?<=(?<open>[""'])|^|[\s{,;(])(?<hdr>[\w-]*Cookie)(?<nq>[""']?)[ \t]*:[ \t]*(?![""'])(?<val>(?(open)(?:\\.|(?!\k<open>)[^\r\n])+|[^\r\n]+))",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>curl's cookie option, <c>curl -b sid=x</c> or <c>--cookie "sid=x"</c> (<c>-b</c> also names a cookie file,
    /// masked as well). Scoped to the literal <c>curl</c> command name, as <see cref="SshpassOption"/> is, because
    /// <c>-b</c> alone is another command's flag (<c>pg_dump -b</c>). <c>--cookie-jar</c> and <c>-c</c> write a file and
    /// do not match. The value is a run of quoted segments and bare characters, so a quoted cookie with a space is masked
    /// whole.</summary>
    private static readonly TimeBoundPattern CurlCookieOption = new(
        @"(?<prefix>(?:^|(?<=/|\s))curl(?:\.exe)?(?:\s+\S+)*?\s+)(?<flag>-b|--cookie)(?:\s+|\s*=\s*)(?:""(?:\\[\s\S]|[^""\\])*(?:""|$)|'[^']*(?:'|$)|[^\s""'])+",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A <c>password</c> query parameter in a URI's query string. A quoted value
    /// (<c>?password="a b"</c>) is masked in full — quotes and all — via the same quote-aware value
    /// alternation the other rules use, rather than stopping at the first quote character and leaving the
    /// rest of the value readable.</summary>
    private static readonly TimeBoundPattern UriQueryPassword = new(
        @"(?<=[?&])(?<key>password)=(?:[""'][^""'&#]*(?:[""']|$)|[^&#\s'""]*)",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A <c>NAME=value</c> assignment whose name contains PASS, SECRET, TOKEN, CREDENTIAL, PWD or a standalone
    /// KEY segment. The KEY bounds keep libpq's <c>sslkey=/path</c> unmasked. The value takes libpq quoting, double
    /// quotes
    /// and any text glued after the closing quote. The leading <c>(?=[\w.-]*=)</c> fails fast, or a long name run with
    /// no <c>=</c> is quadratic (#4348).</summary>
    private static readonly TimeBoundPattern AssignmentSecretName = new(
        AssignmentPattern(@"(?<![\w.?&-])", UnquotedValue),
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The same assignment inside a URI's query string (preceded by <c>?</c> or <c>&amp;</c>), where an
    /// unquoted value ends at the next <c>&amp;</c>, so a secret parameter does not take its neighbours with it.
    /// An assignment anywhere else (<c>Server=x;Password=ab&amp;cd</c>) is <see cref="AssignmentSecretName"/>'s,
    /// which masks to the next space, the <c>&amp;</c> and what follows it included.</summary>
    private static readonly TimeBoundPattern AssignmentQuerySecretName = new(
        AssignmentPattern(@"(?<=[?&])", UnquotedQueryValue),
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static string AssignmentPattern(string before, string unquoted) =>
        before
        + @"(?=[\w.-]*=)(?<name>[\w.-]*(?:PASS|SECRET|TOKEN|BEARER|CREDENTIAL|PWD|(?<![A-Za-z0-9])KEY(?![A-Za-z0-9]))[\w.-]*)=(?:""(?:\\[\s\S]|[^""\\])*(?:""|$)"
        + unquoted
        + @"|'(?:\\[\s\S]|[^'\\])*(?:'|$)"
        + unquoted
        + "|"
        + unquoted
        + ")";

    /// <summary>A space-separated option whose name contains PASS, SECRET, TOKEN, CREDENTIAL, PWD, or a standalone KEY
    /// segment, the same name part as <see cref="AssignmentSecretName"/>, such as <c>gpg --passphrase x</c> or
    /// <c>--encryption-key x</c>. The value is the next whitespace-delimited token, so <c>--password hunter2</c> is not
    /// seen by <see cref="AssignmentSecretName"/>. <c>(?!-)</c> keeps a value-less flag such as <c>--no-password -h x</c>
    /// from swallowing the next option. The leading <c>(?=--?[\w.-]*\s)</c> changes no match and fails fast per start
    /// position, as in <see cref="AssignmentSecretName"/> (#4348).</summary>
    private static readonly TimeBoundPattern OptionSecretSpaced = new(
        @"(?<=^|\s)(?=--?[\w.-]*\s)(?<opt>--?[\w.-]*(?:PASS|SECRET|TOKEN|BEARER|CREDENTIAL|PWD|(?<![A-Za-z0-9])KEY(?![A-Za-z0-9]))[\w.-]*)\s+(?!-)(?:""(?:\\[\s\S]|[^""\\])*(?:""|$)" + UnquotedValue + @"|'(?:\\[\s\S]|[^'\\])*(?:'|$)" + UnquotedValue + @"|(?:\\[\s\S]|\S)+)",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A percent-encoded key name in a URI query string, such as <c>?pass%77ord=x</c>. The key is decoded before
    /// the <see cref="QueryKeySecretMarkers"/> test, so an encoded letter still matches. The raw key text is kept and only
    /// the value is masked, quotes included.</summary>
    private static readonly TimeBoundPattern UriQueryKeyAnyEncoding = new(
        @"(?<=[?&])(?<key>(?:%[0-9A-Fa-f]{2}|[\w.-])+)=(?:[""'][^""'&#]*(?:[""']|$)|[^&#\s'""]*)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A SAS or pre-signed URL signature query parameter — <c>sig</c> (Azure SAS),
    /// <c>X-Amz-Signature</c> (AWS presigned) or <c>X-Goog-Signature</c> (GCS presigned). These are
    /// capability tokens, not passwords by name, so they need their own key list rather than riding
    /// <see cref="WholeValueNameMarkers"/>'s substring test (none of those markers appear in "sig").</summary>
    private static readonly TimeBoundPattern UriQuerySignature = new(
        @"(?<=[?&])(?<key>sig|X-Amz-Signature|X-Goog-Signature)=[^&#\s'""]*",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>A quoted <c>"name = value"</c> assignment, a JSON/YAML-flavored shape with a quote immediately before the
    /// name and spaces around the <c>=</c>, unlike the tight <c>=</c> of <see cref="AssignmentSecretName"/>. The name's
    /// closing quote is optional (<c>{"password" = "hunter2"}</c> and <c>"password = x"</c> both match). The value is either
    /// separately quoted (<c>valq</c>) or bare and closed by the name's opening quote coming back around
    /// (<c>'pwd = abc'</c>, <c>\k&lt;q&gt;</c>). Only the value is masked. The leading <c>(?=[\w.-]*["']?\s*=)</c> changes
    /// no match and fails fast per start position (#4348).</summary>
    private static readonly TimeBoundPattern QuotedSpacedAssignment = new(
        @"(?<q>[""'])(?=[\w.-]*[""']?\s*=)(?<name>[\w.-]*(?:PASS|SECRET|TOKEN|CREDENTIAL|PWD|(?<![A-Za-z0-9])KEY(?![A-Za-z0-9]))[\w.-]*)(?<nameq>[""']?)\s*=\s*(?:(?<valq>[""'])(?<val>[^""']*)\k<valq>|(?<val>[^""']*)\k<q>)",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary><c>curl -u user:secret</c> / <c>--user user:secret</c>, including <c>-uuser:secret</c>,
    /// <c>--user=user:secret</c> and <c>--proxy-user</c>/<c>-U</c>. <c>-U</c> is upper-case only, because curl treats
    /// <c>-u</c> and <c>-U</c> as different flags. The user name is kept and the part after the colon is masked. A
    /// double-quoted value runs to the closing quote, so a backslash-escaped quote does not end it early and a second pass
    /// over the masked output is a no-op. An unquoted value consumes quoted segments glued to bare characters
    /// (<c>u:"a b"</c>). A bare <c>-u user</c> with no colon does not match.</summary>
    private static readonly TimeBoundPattern CurlUserColon = new(
        @"(?<=^|\s)(?:(?<flag>-u|--user|-U|--proxy-user)[\s=]*""(?<user>[^:""]+):(?<val>(?:\\.|[^""\\])*)""|(?<flag>-u|--user|-U|--proxy-user)[\s=]*'(?<user>[^:']+):(?<val>[^']*)'|(?<flag>-u|--user|-U|--proxy-user)[\s=]*(?<user>[^:\s]+):(?<val>(?:""[^""]*""|'[^']*'|\S)+))",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary><c>sshpass -p secret</c> and <c>-psecret</c>, with earlier options allowed. Scoped to <c>sshpass</c>
    /// because <c>-p</c> is too generic. <c>-p</c> is case-SENSITIVE: sshpass's <c>-P</c> takes a prompt text, and
    /// folding
    /// them would mask the prompt instead of the secret.</summary>
    private static readonly TimeBoundPattern SshpassOption = new(
        @"(?<prefix>(?:^|(?<=/|\s))sshpass(?:\s+\S+)*?\s+)(?-i:-p)\s*(?:""(?<val>[^""]*)""|'(?<val>[^']*)'|(?<val>\S+))",
        RegexOptions.IgnoreCase | RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>Markers a decoded URI query KEY is tested against for <see cref="UriQueryKeyAnyEncoding"/> —
    /// deliberately narrower than <see cref="WholeValueNameMarkers"/> (no bare "key", "token" etc.),
    /// since a query key is user-controlled and a substring test there would over-mask an ordinary parameter
    /// such as <c>apikey=</c> being conflated with something like <c>monkey=</c>; password-family words only.</summary>
    private static readonly string[] QueryKeySecretMarkers =
    {
        "password",
        "passwd",
        "passphrase",
        "pwd",
    };

    /// <summary>The name part <see cref="AssignmentSecretName"/> uses, for a query key that had to be percent-decoded
    /// first: <c>sslpass%77ord</c> is <c>sslpassword</c>, which the exact markers above do not equal, and the
    /// assignment rules never see an encoded key because <c>%</c> is not in their name class.</summary>
    private static readonly Regex DecodedQueryKeySecretName = new(
        @"PASS|SECRET|TOKEN|BEARER|CREDENTIAL|PWD|(?<![A-Za-z0-9])KEY(?![A-Za-z0-9])",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant,
        MatchTimeout);

    /// <summary>Set once before any real <see cref="Redact"/> call returns (#4348): the static constructor warms every
    /// <see cref="Compiled"/> pattern's first-use JIT cost. Exposed so a test can pin that the warmup ran first.</summary>
    internal static readonly bool WarmedUp;

    /// <summary>Every <see cref="TimeBoundPattern"/> warmed at type initialisation (#4348), exposed so a test can pin that
    /// the warmup sample reaches each one's match step. The static constructor warms from this list plus
    /// <see cref="UriUserInfoPassword"/>, so a pattern added here cannot be missed.</summary>
    internal static readonly TimeBoundPattern[] WarmedPatterns =
    {
        LibpqPasswordKeyword,
        UriQueryPassword,
        AssignmentSecretName,
        AssignmentQuerySecretName,
        OptionSecretSpaced,
        UriQueryKeyAnyEncoding,
        UriQuerySignature,
        QuotedSpacedAssignment,
        CurlUserColon,
        SshpassOption,
        HeaderSecret,
        CookieHeader,
        CurlCookieOption,
    };

    static PgSettingRedactor()
    {
        // Catch-all around every warm-up step, not only the timeout (#4348): ANY exception escaping the
        // static constructor fails type initialisation, and every later Redact call would then throw
        // TypeInitializationException forever — warmup exists to pre-pay JIT cost, never to gate whether the
        // type works at all.
        foreach (var pattern in WarmedPatterns)
        {
            pattern.Warmup();
        }

        UriUserInfoPassword.Warmup();

        // Warms the evaluator lambdas too (#4348): the match-timeout clock spans a whole Regex.Replace call,
        // including its MatchEvaluator. Safe in the static constructor because every field Redact reads is
        // field-initialised, and field initialisers run before this body.
        try
        {
            Redact(null, WarmupSample);
        }
        catch
        {
        }

        WarmedUp = true;
    }

    private static bool IsQueryKeySecret(string rawKey)
    {
        string decoded;
        try
        {
            decoded = Uri.UnescapeDataString(rawKey);
        }
        catch (FormatException)
        {
            decoded = rawKey;
        }

        foreach (var marker in QueryKeySecretMarkers)
        {
            if (string.Equals(decoded, marker, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        // Only an encoded key needs the broader name test: a plain one is the assignment rules' own.
        return rawKey.Contains('%') && DecodedQueryKeySecretName.IsMatch(decoded);
    }

    /// <summary>
    /// Masks the secret out of <paramref name="value"/> for the setting <paramref name="name"/>. Never throws.
    /// <para>Every pattern has a bounded match time or is linear (#4348). On a timeout the whole value is masked and
    /// <paramref name="onMatchTimeout"/> gets only the setting's NAME, never any of the value.</para>
    /// </summary>
    public static string? Redact(string? name, string? value, Action<string?>? onMatchTimeout = null)
    {
        return RedactCore(name, value, onMatchTimeout);
    }

    /// <summary>A masked libpq <c>password</c> or <c>sslpassword</c> keyword followed by a bare word. libpq
    /// conninfo is a run of <c>keyword=value</c> pairs, so a word with no <c>=</c> after a mask is the tail of a
    /// value that held a backslash-escaped space: rows stored under the earlier rules read such a value up to
    /// the space and kept the rest.</summary>
    private static readonly TimeBoundPattern MaskedKeywordStrayWord = new(
        @"(?:^|\s)(?:sslpassword|password)\s*=\s*\*{8}[ \t]+[^\s=&;'""\\\-][^\s=&;'""]*(?:\s|$)",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>
    /// <see cref="Redact"/> for a value already stored: one that still shows a masked keyword followed by a word
    /// of the value is masked whole, since the earlier rules ended a value at a backslash-escaped space.
    /// </summary>
    public static string? RedactStored(string? name, string? value, Action<string?>? onMatchTimeout = null)
    {
        var redacted = RedactCore(name, value, onMatchTimeout);
        if (string.IsNullOrEmpty(redacted) || string.Equals(redacted, Mask, StringComparison.Ordinal))
        {
            return redacted;
        }

        try
        {
            return MaskedKeywordStrayWord.IsMatch(redacted) ? Mask : redacted;
        }
        catch (RegexMatchTimeoutException)
        {
            try
            {
                onMatchTimeout?.Invoke(name);
            }
            catch
            {
            }

            return Mask;
        }
    }

    private static string? RedactCore(string? name, string? value, Action<string?>? onMatchTimeout)
    {
        if (string.IsNullOrEmpty(value))
        {
            return value;
        }

        if (IsWholeValueMasked(name))
        {
            return Mask;
        }

        // Read no further than a setting can be long: a longer value is masked whole before any pattern runs.
        if (value.Length > MaxValueLength)
        {
            return Mask;
        }

        try
        {
            var redacted = LibpqPasswordKeyword.Replace(value, static m => m.Groups["kw"].Value + "=" + Mask);
            redacted = UriUserInfoPassword.Replace(redacted, static m => "://" + m.Groups["user"].Value + ":" + Mask + "@");
            redacted = UriQueryPassword.Replace(redacted, static m => m.Groups["key"].Value + "=" + Mask);
            redacted = UriQueryKeyAnyEncoding.Replace(redacted, static m => IsQueryKeySecret(m.Groups["key"].Value)
                ? m.Groups["key"].Value + "=" + Mask
                : m.Value);
            redacted = UriQuerySignature.Replace(redacted, static m => m.Groups["key"].Value + "=" + Mask);
            redacted = QuotedSpacedAssignment.Replace(redacted, static m =>
            {
                var head = m.Groups["q"].Value + m.Groups["name"].Value + m.Groups["nameq"].Value + " = ";

                // A separately quoted value ("password" = "hunter2") keeps its own quote pair around the mask. A bare
                // value ("password = hunter2") shares one quote pair with the name, so only the trailing quote follows
                // the mask.
                return m.Groups["valq"].Success
                    ? head + m.Groups["valq"].Value + Mask + m.Groups["valq"].Value
                    : head + Mask + m.Groups["q"].Value;
            });
            redacted = AssignmentQuerySecretName.Replace(redacted, static m => m.Groups["name"].Value + "=" + Mask);
            redacted = AssignmentSecretName.Replace(redacted, static m => m.Groups["name"].Value + "=" + Mask);
            redacted = OptionSecretSpaced.Replace(redacted, static m => m.Groups["opt"].Value + " " + Mask);
            redacted = CurlUserColon.Replace(redacted, static m => m.Groups["flag"].Value + " " + m.Groups["user"].Value + ":" + Mask);
            redacted = SshpassOption.Replace(redacted, static m => m.Groups["prefix"].Value + "-p " + Mask);
            redacted = CurlCookieOption.Replace(redacted, static m => m.Groups["prefix"].Value + m.Groups["flag"].Value + " " + Mask);
            redacted = CookieHeader.Replace(redacted, static m => m.Groups["hdr"].Value + m.Groups["nq"].Value + ": " + Mask);
            redacted = HeaderSecret.Replace(
                redacted,
                static m => m.Groups["hdr"].Value + m.Groups["nq"].Value + ": " + m.Groups["q"].Value + m.Groups["scheme"].Value + Mask);

            return redacted;
        }
        catch (RegexMatchTimeoutException)
        {
            // The value is already masked below; a logging callback that throws must not surface past this
            // method, which is documented to never throw.
            try
            {
                onMatchTimeout?.Invoke(name);
            }
            catch
            {
            }

            return Mask;
        }
    }

    /// <summary>Names that would trip <see cref="WholeValueNameMarkers"/>'s dotted-name test but carry no secret, a
    /// password POLICY setting. Exact match, case-insensitive. Anything else with a marker in a dot-separated segment is
    /// still masked whole, even beside one of these.</summary>
    private static readonly string[] NonSecretAllowlist =
    {
        "rds.accepted_password_auth_method",
        "rds.restrict_password_commands",
        "passwordcheck.min_password_length",
        // The contrib module's delay in milliseconds after a failed authentication: its extension name is the token "auth".
        "auth_delay.milliseconds",
    };

    private static bool IsWholeValueMasked(string? name)
    {
        if (string.IsNullOrEmpty(name))
        {
            return false;
        }

        if (string.Equals(name, "ssl_passphrase_command", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        foreach (var allowed in NonSecretAllowlist)
        {
            if (string.Equals(name, allowed, StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }
        }

        // Extension-scoped settings only: a bare core GUC such as password_encryption never matches here,
        // no matter what its name contains — only a dotted name is tested at all. A marker in
        // ANY dot-separated segment counts, not only the last one (vault.secret.value), so the whole name is
        // tested as a substring rather than slicing off just the last part.
        var dot = name.IndexOf('.');
        if (dot < 0)
        {
            return false;
        }

        foreach (var marker in WholeValueNameMarkers)
        {
            if (name.Contains(marker, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return NameHasMarkerToken(name);
    }

    private static bool NameHasMarkerToken(string name)
    {
        var start = -1;
        for (var i = 0; i <= name.Length; i++)
        {
            var inToken = i < name.Length && char.IsAsciiLetterOrDigit(name[i]);
            if (inToken)
            {
                if (start < 0)
                {
                    start = i;
                }
            }
            else if (start >= 0)
            {
                if (WholeValueNameTokens.Contains(name.Substring(start, i - start)))
                {
                    return true;
                }

                start = -1;
            }
        }

        return false;
    }
}
