/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net;
using System.Threading;

namespace PerformanceMonitor.Common;

/// <summary>
/// The one definition of which statement text the monitor withholds (#4348), shared by every place that keeps or shows
/// it. A POSIX ARE run by PostgreSQL (<c>~*</c>), with no backslash so <c>standard_conforming_strings</c> cannot matter.
/// <para><b>Append-only.</b> Every statement an earlier pattern named stays named.</para>
/// </summary>
public static partial class SensitiveStatements
{
    /// <summary>What may separate two SQL tokens: whitespace, a block comment or a line comment. Used only by
    /// <see cref="Pattern"/>, a blocklist, where reading a comment short can only add matches.</summary>
    private const string TokenGap = "([[:space:]]|/[*]([^*]|[*]+[^*/])*[*]+/|--[^[:cntrl:]]*)";

    /// <summary>
    /// The statements whose text can carry a credential, as a case-insensitive POSIX regex.
    /// <para>A1-A4: role, user, group, subscription or server DDL, <c>PASSWORD</c> literals, libpq and URI secrets.
    /// T1-T10: logins, credentials, secret-named literals and typed declarations, <c>PWD=</c>, secret-taking procedures and
    /// built-ins, <c>OPENDATASOURCE</c>, <c>OPENROWSET</c>. T11-T18: client-tool switches, pgcrypto calls with literals
    /// (two calls deep is missed), PGP keys, secret <c>SET</c>s and password hash compares.</para>
    /// <para>T15 must stay the last alternative: the .NET judge cuts it off the end, so T16-T18 sit before it.</para>
    /// <para><b>No backslash, on purpose.</b> A parameter (<c>password = $1</c>) carries no value and is not a hit.</para>
    /// </summary>
    public const string Pattern =
        "[[:<:]](create|alter)" + TokenGap + "+(role|user|group|subscription|server)[[:>:]]"                    // A1
        + "|[[:<:]]password[[:>:]]" + TokenGap + "*(=|to)?" + TokenGap + "*(e?'|u&'|[$][^0-9])"                 // A2
        + "|[[:<:]](pg)?password[[:space:]]*=[[:space:]]*[^$[:space:]]"                                        // A3
        + "|[a-z][a-z0-9+.-]*://[^[:space:]/@:]+:[^[:space:]/@]+@"                                             // A4
        + "|[[:<:]](create|alter)" + TokenGap + "+(login|credential)[[:>:]]"                                   // T1
        + "|[[:<:]]scoped" + TokenGap + "+credential[[:>:]]"                                                   // T2
        + "|[[:<:]]([a-z0-9_]*(password|passwd|pwd|secret)|key_source)[[:>:]]" + TokenGap + "*(=|to)?"
            + TokenGap + "*(n?'|e'|u&'|0x|[$][^0-9])"                                                         // T3
        + "|[[:<:]]pwd[[:space:]]*=[[:space:]]*[^$@[:space:]]"                                                // T4
        + "|[[:<:]](sp_addlogin|sp_password|sp_addlinkedsrvlogin|sp_addapprole|sp_approlepassword|sp_setapprole"
            + "|sp_change_users_login|sp_adddistributor|sp_changedistributor_password|sp_adddistpublisher"
            + "|sp_addsubscriber|sp_link_publication|sp_control_dbmasterkey_password|sp_xp_cmdshell_proxy_account)[[:>:]]" // T5
        + "|[[:<:]](encryptbypassphrase|decryptbypassphrase|decryptbykeyautocert|decryptbykeyautoasymkey"
            + "|decryptbyasymkey|decryptbycert|signbycert|signbyasymkey|pwdencrypt|pwdcompare)[[:>:]]"        // T6
        + "|[[:<:]]opendatasource[[:>:]]"                                                                      // T7
        + "|[[:<:]]openrowset" + TokenGap + "*[(]" + TokenGap + "*n?'"                                         // T8
        + "|[[:<:]][a-z0-9_]*(password|passwd|pwd|secret)(]|\")" + TokenGap + "*=" + TokenGap
            + "*(n?'|e'|u&'|0x)"                                                                              // T9
        + "|[[:<:]]([a-z0-9_]*(password|passwd|pwd|secret)|key_source)" + TokenGap + "+((as|constant)" + TokenGap + "+)?"
            + "[[]?[a-z_][a-z0-9_.]*]?([[:space:]]*[(][[:space:]0-9a-z,]{0,20}[)])?" + TokenGap
            + "*(:?=|default[[:>:]])" + TokenGap + "*(n?'|e'|u&'|0x|[$][^0-9])"                               // T10
        + "|[[:<:]](ssl|sqlcmd)password[[:space:]]*=[[:space:]]*[^[:space:]]"                                  // T11
        + "|[[:<:]](crypt|hmac|encrypt|decrypt|encrypt_iv|decrypt_iv|pgp_sym_encrypt|pgp_sym_encrypt_bytea"
            + "|pgp_sym_decrypt|pgp_sym_decrypt_bytea|pgp_pub_encrypt|pgp_pub_encrypt_bytea|pgp_pub_decrypt"
            + "|pgp_pub_decrypt_bytea)" + TokenGap + "*[(]([^()]|[(][^()]*[)])*([(][^()]*)?('|[$][^0-9])"     // T12
        + "|-----begin[[:space:]]+pgp[[:space:]]+private[[:space:]]+key[[:space:]]+block"                      // T13
        + "|[[:space:]]-u[[:space:]]*[^[:space:]-][^[:space:]]*[[:space:]]+-p[[:space:]]*[^[:space:]-]"        // T14
        + "|[[:<:]]set" + TokenGap + "+((session|local)" + TokenGap + "+)?[a-z0-9_.]*(key|secret|passphrase|token)"
            + "[a-z0-9_.]*" + TokenGap + "*(=|to)" + TokenGap + "*(e?'|u&'|[$][^0-9])"                         // T16
        + "|[[:<:]]set_config" + TokenGap + "*[(]" + TokenGap + "*e?'[^']*(key|secret|password|passphrase|token)[^']*'"
            + TokenGap + "*," + TokenGap + "*(e?'|u&'|[$][^0-9])"                                             // T17
        + "|[[:<:]][a-z0-9_]*(pass|pwd)[a-z0-9_]*(]|\")?" + TokenGap + "*=" + TokenGap + "*(hashbytes" + TokenGap
            + "*[(]" + TokenGap + "*n?'[^']*'" + TokenGap + "*," + TokenGap + "*n?'|digest" + TokenGap + "*[(]"
            + TokenGap + "*(e?'|u&'))"                                                                        // T18
        + "|" + ToolPasswordAlternative;                                                                       // T15, always last

    /// <summary>The tool names T15 looks for: the command-line clients that take a password in <c>-P</c>.</summary>
    private const string ToolWord = "[[:<:]](bcp|sqlcmd|osql|isql)[[:>:]]";

    /// <summary>What follows the tool name in T15: a <c>-P</c> or <c>/P</c> switch with a value that does not
    /// start with <c>-</c> (another switch).</summary>
    internal const string ToolPasswordTail = "[[:space:]][-/]p[[:space:]]*[^[:space:]-]";

    /// <summary>T15 as <see cref="Pattern"/> spells it, always the last alternative: a tool name, anything, then a
    /// <c>-P</c> or <c>/P</c> value. The .NET judge runs it apart from the others (see <see cref="ToolWord"/> and
    /// <see cref="ToolPasswordTail"/>) because a backtracking engine rescans the rest of the text from every tool name
    /// in it, which is quadratic. PostgreSQL reads it as it stands.</summary>
    internal const string ToolPasswordAlternative = ToolWord + ".*" + ToolPasswordTail;

    /// <summary>
    /// How many leading alternatives of <see cref="Pattern"/> (A1-A4, T1-T9) form the .NET judge's first regex (#5320). The
    /// split is for speed: past a size the runtime stops optimizing. A test pins that the two parts rejoin to the pattern.
    /// </summary>
    internal const int JudgeHeadAlternatives = 13;

    /// <summary>What a collector or reader stores or returns in place of a statement <see cref="Pattern"/>
    /// names. Fixed, so a reader never has to distinguish "withheld" from "not captured yet" by anything other
    /// than this literal.</summary>
    public const string PlaceholderText = "-- statement text withheld (#4348)";

    /// <summary>What a plan window says, in place of a plan, for a plan the filter withheld whole (the document's own
    /// value is <see cref="PlaceholderText"/>). The viewers show it as the empty state and refuse to save the plan with
    /// it, so "withheld" is never read as "could not be read". One sentence, so the apps and the tests share it.</summary>
    public const string WithheldPlanSentence = "This plan was withheld by the statement filter.";

    /// <summary>Whether a plan document is the whole-plan marker (what <see cref="Xml(string?, int)"/> returns for a
    /// plan it withholds whole) rather than a plan. A real plan is never equal to it.</summary>
    public static bool IsWithheldPlan(string? planXml) =>
        planXml is not null && string.Equals(planXml.Trim(), PlaceholderText, StringComparison.Ordinal);

    /// <summary>What <see cref="Json"/> returns when it cannot read a result. Fixed, so a caller can tell a refusal
    /// from withheld text, and never the input.</summary>
    public const string JsonRefusal = "Output withheld: the sensitive-statement filter could not read this result.";

    /// <summary>The floor of one read-time budget (the outermost <see cref="Xml"/> or <see cref="Json"/> call; every
    /// nested value shares it). The budget grows by 0.5 s per 1,048,576 characters of each distinct document it judges,
    /// up to <see cref="JudgeBudget.MaxLimit"/> (10 s), so a call is bounded by about 10 s plus one value's match
    /// timeout (#5477).</summary>
    internal static readonly TimeSpan ReadBudget = TimeSpan.FromMilliseconds(1500);

    /// <summary>
    /// Judges every value of a plan, report or event XML document (<see cref="XmlCore"/>), returning the SAME instance when
    /// nothing is named. Never throws. A read that overruns its budget comes back as <see cref="PlaceholderText"/>.
    /// </summary>
    /// <param name="xml">The document or fragment.</param>
    /// <param name="maxOutputChars">Where the caller will cut the result, so work stops once nothing before it can change.</param>
    public static string? Xml(string? xml, int maxOutputChars = int.MaxValue) =>
        string.IsNullOrEmpty(xml) ? xml : Xml(xml, NewReadBudget(), maxOutputChars);

    /// <summary>
    /// Judges every string (and key) of a whole tool result (see <see cref="JsonCore"/>), returning the SAME instance
    /// when nothing is named. Never throws: an unreadable result comes back as <see cref="JsonRefusal"/>.
    /// </summary>
    public static string Json(string output) => Json(output, NewReadBudget());

    /* A test seam for the clock only: the time limit and the judge stay the product's. AsyncLocal, so a test's clock reaches
       its own call chain and never a test running beside it (#13212). */
    private static readonly AsyncLocal<Func<TimeSpan>?> s_readClock = new();

    /// <summary>Test seam (#13212): every <see cref="Xml(string?, int)"/> and <see cref="Json(string)"/> call on this logical
    /// flow measures its budget on <paramref name="clock"/> until the returned scope is disposed.</summary>
    internal static IDisposable UseReadClock(Func<TimeSpan> clock)
    {
        ArgumentNullException.ThrowIfNull(clock);
        var previous = s_readClock.Value;
        s_readClock.Value = clock;
        return new ReadClockScope(previous);
    }

    /// <summary>A fresh budget for one outermost call, on the real clock unless a test set one.</summary>
    internal static JudgeBudget NewReadBudget() => new(ReadBudget, clock: s_readClock.Value);

    private sealed class ReadClockScope(Func<TimeSpan>? previous) : IDisposable
    {
        public void Dispose() => s_readClock.Value = previous;
    }

    internal const int MemoXml = 0;
    internal const int MemoJson = 1;
    internal const int MemoText = 2;

    /// <summary><see cref="Xml(string?, int)"/> under a budget the caller owns, so one outermost call can share it
    /// across every value it judges. A budget-taking entry point (#5477): the document earns the budget its time and
    /// is judged once, so a repeat of the same text returns the first result.</summary>
    internal static string? Xml(string? xml, JudgeBudget budget, int maxOutputChars = int.MaxValue)
    {
        if (string.IsNullOrEmpty(xml)) return xml;
        if (budget.TryRecall(MemoXml, xml, maxOutputChars, out var recalled)) return recalled;
        // A capped call judges only up to the cut (and its slack), so only that much earns time (#5477).
        budget.Earn(maxOutputChars == int.MaxValue ? xml.Length : (int)Math.Min(xml.Length, (long)maxOutputChars + XmlCutSlack));
        var result = XmlWalk(xml, budget, maxOutputChars);
        budget.Remember(MemoXml, xml, maxOutputChars, result);
        return result;
    }

    /// <summary>The walk itself. Nested values inside a document come here, so they neither earn nor memo (#5477).</summary>
    private static string? XmlWalk(string? xml, JudgeBudget budget, int maxOutputChars)
    {
        if (string.IsNullOrEmpty(xml)) return xml;
        if (RawTextHoldsNothingNamed(budget, xml)) return xml;
        try
        {
            return XmlCore(
                xml,
                value => IsNamedUnder(budget, value),
                () => budget.Spent,
                PlaceholderText,
                budget.AddElapsed,
                maxOutputChars,
                clock: budget.Clock);
        }
#pragma warning disable CA1031 // fail closed
        catch (Exception)
#pragma warning restore CA1031
        {
            return PlaceholderText;
        }
    }

    /// <summary><see cref="Json(string)"/> under a budget the caller owns. A budget-taking entry point (#5477): the
    /// whole result earns the budget its time once, and the values and XML documents inside it neither earn nor memo.</summary>
    internal static string Json(string output, JudgeBudget budget)
    {
        if (string.IsNullOrEmpty(output)) return JsonWalk(output, budget);
        if (budget.TryRecall(MemoJson, output, 0, out var recalled)) return recalled!;
        budget.Earn(output.Length);
        var result = JsonWalk(output, budget);
        budget.Remember(MemoJson, output, 0, result);
        return result;
    }

    private static string JsonWalk(string output, JudgeBudget budget) =>
        JsonCore(output, value => TextWalk(budget, value), value => XmlWalk(value, budget, int.MaxValue), JsonRefusal);

    /// <summary>True when <paramref name="value"/>, or its HTML-decoded form, is named or not judged in time.</summary>
    private static bool IsNamedUnder(JudgeBudget budget, string value) =>
        budget.Judge(value) != Verdict.Clean
        || (value.Contains('&', StringComparison.Ordinal) && budget.Judge(WebUtility.HtmlDecode(value)) != Verdict.Clean);

    /// <summary><see cref="Text(string?)"/> under a budget: a spent budget or a failed match gives the marker.</summary>
    internal static string? TextUnder(JudgeBudget budget, string? value)
    {
        if (string.IsNullOrEmpty(value)) return value;
        if (budget.TryRecall(MemoText, value, 0, out var recalled)) return recalled;
        budget.Earn(value.Length);
        var result = TextWalk(budget, value);
        budget.Remember(MemoText, value, 0, result);
        return result;
    }

    /// <summary>The judge for one value inside a walk: no earning and no memo (#5477).</summary>
    private static string? TextWalk(JudgeBudget budget, string? value)
    {
        if (string.IsNullOrEmpty(value)) return value;
        try
        {
            return IsNamedUnder(budget, value) ? PlaceholderText : value;
        }
#pragma warning disable CA1031 // fail closed
        catch (Exception)
#pragma warning restore CA1031
        {
            return PlaceholderText;
        }
    }
}
