/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12150: <c>PgTargetAdvice.Static</c> is what a finding row with no frozen advice reads, and it composes with an empty fact set. A composer that reads a
/// number off the fact must not print the zero it falls back to, or recommend a setting value it made up.
/// </summary>
public sealed class PgStaticAdviceTests
{
    /// <summary>A figure the empty fact set turns into zero, a placeholder, or a setting value nobody measured.</summary>
    private static readonly Regex s_invented = new(
        @"\b0 of 0\b|(?<![\d.,])0(\.0+)? (B|kB|KB|MB|GB|ms|s|min|calls|times|hours)\b|(?<![\d.,])0%|\b0 of the last\b|\? percent|= 0\b|\b(fingerprint|queryid) unknown\b|ALTER SYSTEM SET \S+ = \d",
        RegexOptions.CultureInvariant);

    [Theory]
    [InlineData(PgTargetFactKeys.WalSenderHeadroom)]
    [InlineData(PgTargetFactKeys.ReplicationSlotHeadroom)]
    [InlineData(PgTargetFactKeys.LockTableHeadroom)]
    [InlineData(PgTargetFactKeys.BackgroundWorkerHeadroom)]
    [InlineData(PgTargetFactKeys.PreparedTransactionHeadroom)]
    [InlineData(PgTargetFactKeys.PreparedTransactionAge)]
    [InlineData(PgTargetFactKeys.WalDirectoryGrowth)]
    [InlineData(PgTargetFactKeys.JitShare)]
    [InlineData(PgTargetFactKeys.SlowerDatabase)]
    [InlineData(PgTargetFactKeys.ConfigStatStatementsEviction)]
    public void TheStaticBlock_StatesNoFigureItDidNotRead(string key)
    {
        var block = PgTargetAdvice.Static(key);

        Assert.NotNull(block);
        foreach (var text in new[] { block!.Headline, block.Investigation, block.Remediation })
        {
            var match = s_invented.Match(text);
            Assert.False(match.Success, $"{key} states '{match.Value}': {text}");
        }
    }
}
