/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11214: which runs of a pattern <see cref="DarlingMcpFindQueriesByTextTools.IndexPieces"/> hands the trigram index. A piece is a run of
/// six letters or digits or more, because a shorter one carries one or two common trigrams and the recheck then reads every candidate the
/// index returns. No store: the choice is a function of the pattern.
/// </summary>
public sealed class FindQueriesByTextIndexPiecesTests
{
    /// <summary>A long pattern of common words, whose longest runs are <c>value</c> (five) and <c>the</c> (three), gives the index nothing,
    /// so the statement is the one the pattern had before pieces. With a three-character floor it returned <c>value</c> and <c>the</c>.</summary>
    [Fact]
    public void ALongPatternOfCommonShortWords_HasNoPieces()
    {
        const string pattern = "the value is in a to of it, or is as an if by me";
        Assert.Equal(48, pattern.Length);

        Assert.Empty(DarlingMcpFindQueriesByTextTools.IndexPieces(pattern));
        var (sql, pieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(pattern, indexReady: true);
        Assert.Empty(pieces);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.QueryStoreSql, sql);
    }

    /// <summary>One long identifier in an otherwise short pattern is the piece.</summary>
    [Fact]
    public void ALongIdentifier_IsThePiece()
    {
        const string pattern = "FROM dbo.OrderLineTotals AS t";
        Assert.Equal(29, pattern.Length);

        Assert.Equal(["OrderLineTotals"], DarlingMcpFindQueriesByTextTools.IndexPieces(pattern));
    }

    /// <summary>The floor is six characters: a run of six is a piece and a run of five is not.</summary>
    [Fact]
    public void ARunOfSixIsAPiece_AndARunOfFiveIsNot()
    {
        Assert.Equal(["abcdef"], DarlingMcpFindQueriesByTextTools.IndexPieces("select * from t where x = 'abcdef' -- note"));
        Assert.Empty(DarlingMcpFindQueriesByTextTools.IndexPieces("select * from t where x = 'abcde' -- note"));
    }

    /// <summary>A long pattern with pieces, on a store whose Query Store text index is not Ready (the default): the statement is the zero-piece
    /// one and binds no piece. A piece narrows nothing without the index, but its ILIKE lowers the planner's row estimate and moves it from walking
    /// the key to the cap onto reading the whole scope and sorting it. Ready, the same pattern gets its pieces.</summary>
    [Fact]
    public void ALongPatternWithPieces_GetsThemOnlyWhileTheIndexIsReady()
    {
        const string pattern = "SELECT * FROM dbo.OrderLineTotals WHERE CustomerRegion = 'North'";
        Assert.NotEmpty(DarlingMcpFindQueriesByTextTools.IndexPieces(pattern));

        var (offSql, offPieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(pattern, indexReady: false);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.QueryStoreSql, offSql);
        Assert.Empty(offPieces);

        var (onSql, onPieces) = DarlingMcpFindQueriesByTextTools.QueryStoreStatementFor(pattern, indexReady: true);
        Assert.NotEqual(DarlingMcpFindQueriesByTextTools.QueryStoreSql, onSql);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.IndexPieces(pattern), onPieces);
    }
}
