/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Finds the <c>@name</c> references in a statement's code, in order, repeats included. A reference is an
/// <c>@</c> followed by word characters (the set .NET's <c>\w</c> matches). String literals (<c>'...'</c>,
/// <c>N'...'</c>, <c>''</c> inside), <c>--</c> comments, nested <c>/* */</c> comments, <c>"quoted"</c>
/// identifiers and <c>[bracketed]</c> names are stepped over whole, since an <c>@</c> inside is text. At a
/// <c>@@</c> function the token is the name after the second <c>@</c>, and each caller handles that.
/// </summary>
public static class VariableReferenceScanner
{
    public static List<string> Scan(string? text)
    {
        var names = new List<string>();
        foreach (var token in Tokenize(text))
        {
            if (token.Kind == TokenKind.Variable)
                names.Add(token.Text);
        }

        return names;
    }

    /// <summary>
    /// <see cref="Scan"/> without the names the statement only puts a value into (the target of a SELECT, SET or
    /// UPDATE SET <c>=</c>, a DECLAREd name, a FETCH INTO name, an EXECUTE argument's name or return code) and without
    /// <c>@@</c> functions. A name that is also read is listed for the places that read it, and a compound assignment
    /// such as <c>+=</c> reads its target.
    /// </summary>
    public static List<string> ScanReads(string? text)
    {
        var names = new List<string>();
        foreach (var (name, use) in ScanUses(text))
        {
            if (use == VariableUse.Read)
                names.Add(name);
        }

        return names;
    }

    /// <summary>
    /// The names the text only puts a value into and does not declare itself, each once: the query runs only with a
    /// declaration for them, and needs no value (#14563). A called procedure's own parameter names are not among them.
    /// </summary>
    public static List<string> ScanAssignedOnly(string? text)
    {
        var uses = ScanUses(text);
        var skip = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, use) in uses)
        {
            if (use is VariableUse.Read or VariableUse.Declared)
                skip.Add(name);
        }

        var names = new List<string>();
        foreach (var (name, use) in uses)
        {
            if (use == VariableUse.Assigned && skip.Add(name))
                names.Add(name);
        }

        return names;
    }

    private static List<(string Name, VariableUse Use)> ScanUses(string? text)
    {
        var uses = new List<(string Name, VariableUse Use)>();
        var tokens = Tokenize(text);
        var outer = new Stack<(ListKind List, bool Expect)>();
        var list = ListKind.None;
        var expect = false; // the next name starts an item of the list
        var previous = "";
        var inExec = StartsWithProcedureName(tokens);

        for (var i = 0; i < tokens.Count; i++)
        {
            var token = tokens[i];
            var word = token.Kind == TokenKind.Variable ? "" : token.Text.ToUpperInvariant();

            if (token.Kind == TokenKind.Variable)
            {
                var assigned = i + 1 < tokens.Count && tokens[i + 1].Text == "=";
                var isFunction = token.Start > 0 && text![token.Start - 1] == '@';
                if (!isFunction)
                {
                    var use = inExec && assigned
                        ? previous is "EXEC" or "EXECUTE" ? VariableUse.Assigned : VariableUse.ProcedureParameter
                        : expect && list == ListKind.Declare ? VariableUse.Declared
                        : expect && (list == ListKind.FetchInto || assigned) ? VariableUse.Assigned
                        : VariableUse.Read;
                    uses.Add((token.Text, use));
                }

                expect = false;
            }
            else if (word == "(")
            {
                // The group in "TOP (n)" stands between SELECT and the first item.
                outer.Push((list, expect && previous == "TOP"));
                list = ListKind.None;
                expect = false;
            }
            else if (word == ")")
            {
                if (outer.Count > 0)
                    (list, expect) = outer.Pop();
            }
            else if (word is "SELECT" or "SET" or "DECLARE")
            {
                list = word == "SELECT" ? ListKind.Select : word == "SET" ? ListKind.Set : ListKind.Declare;
                expect = true;
            }
            else if (word == "FETCH")
            {
                list = ListKind.Fetch;
                expect = false;
            }
            else if (word == "INTO" && list == ListKind.Fetch)
            {
                list = ListKind.FetchInto;
                expect = true;
            }
            else if (word == ",")
            {
                expect = list is ListKind.Select or ListKind.Set or ListKind.Declare or ListKind.FetchInto;
            }
            else if (word is ";" or "WHERE" or "ORDER" or "GROUP" or "HAVING" or "OPTION" or "UNION" or "EXCEPT" or "INTERSECT"
                     || (word == "FROM" && list != ListKind.Fetch))
            {
                list = ListKind.None;
                expect = false;
            }
            else if (word is not ("DISTINCT" or "ALL" or "TOP" or "PERCENT" or "WITH" or "TIES")
                     && !(previous == "TOP" && char.IsDigit(word[0])))
            {
                expect = false;
            }

            if (word is "EXEC" or "EXECUTE")
                inExec = true;
            else if (EndsStatement(word))
                inExec = false;

            previous = word;
        }

        return uses;
    }

    /// <summary>
    /// The names a <c>CREATE</c> or <c>ALTER</c> procedure or function header declares, when <paramref name="text"/>
    /// opens with one, as the first statement of a cached module plan does (#12920). The header ends at the <c>AS</c>
    /// that follows the list, or for a function at <c>BEGIN</c> or <c>RETURN</c>, or where the text is cut off.
    /// </summary>
    public static List<string> HeaderDeclaredNames(string? text)
    {
        var names = new List<string>();
        var tokens = Tokenize(text);
        bool At(int index, string word) => index < tokens.Count && Is(tokens[index], word);

        var i = HeaderKeywordIndex(tokens);
        if (i < 0)
            return names;

        var isFunction = At(i, "FUNCTION");
        var depth = 0;
        for (i++; i < tokens.Count; i++)
        {
            if (tokens[i].Kind == TokenKind.Variable)
                names.Add(tokens[i].Text);
            else if (At(i, "("))
                depth++;
            else if (At(i, ")"))
                depth--;
            else if (depth == 0 && ((At(i, "AS") && tokens[i - 1].Kind != TokenKind.Variable) // not "@a AS int"
                                    || (isFunction && (At(i, "BEGIN") || At(i, "RETURN")))))
                break;
        }

        return names;
    }

    /// <summary>True when <paramref name="text"/> opens with a procedure or function header, with parameters or without.</summary>
    public static bool OpensWithHeader(string? text) => HeaderKeywordIndex(Tokenize(text)) >= 0;

    /// <summary>The index of <c>PROCEDURE</c>, <c>PROC</c> or <c>FUNCTION</c> in an opening header, or -1.</summary>
    private static int HeaderKeywordIndex(List<Token> tokens)
    {
        bool At(int index, string word) => index < tokens.Count && Is(tokens[index], word);

        var i = At(0, "CREATE") && At(1, "OR") && At(2, "ALTER") ? 3 : At(0, "CREATE") || At(0, "ALTER") ? 1 : 0;
        return i > 0 && (At(i, "PROCEDURE") || At(i, "PROC") || At(i, "FUNCTION")) ? i : -1;
    }

    /// <summary>A batch can call a procedure without the word EXEC: <c>dbo.p @a = 1</c>.</summary>
    private static bool StartsWithProcedureName(List<Token> tokens)
    {
        if (tokens.Count < 2 || tokens[0].Kind == TokenKind.Variable || tokens[0].Text == "(")
            return false;

        return (tokens[1].Text == "." || tokens[1].Kind == TokenKind.Variable)
            && !EndsStatement(tokens[0].Text.ToUpperInvariant());
    }

    /// <summary>A statement needs no semicolon, so the words that can start the next one end it too.</summary>
    private static bool EndsStatement(string word) =>
        word is ";" or "DECLARE" or "SELECT" or "INSERT" or "UPDATE" or "DELETE" or "MERGE" or "WITH" or "SET" or "IF"
            or "ELSE" or "WHILE" or "BEGIN" or "END" or "PRINT" or "RAISERROR" or "RETURN" or "CREATE";

    /// <summary>
    /// The variables an <c>OPTIMIZE FOR (...)</c> list gives <c>UNKNOWN</c>, in the order they are named.
    /// <c>OPTIMIZE FOR UNKNOWN</c> has no list and names none.
    /// </summary>
    public static List<string> OptimizeForUnknownNames(string? text)
    {
        var names = new List<string>();
        var tokens = Tokenize(text);
        for (var i = 0; i + 2 < tokens.Count; i++)
        {
            if (!Is(tokens[i], "OPTIMIZE") || !Is(tokens[i + 1], "FOR") || !Is(tokens[i + 2], "("))
                continue;

            var depth = 1;
            for (var t = i + 3; t < tokens.Count && depth > 0; t++)
            {
                if (Is(tokens[t], "("))
                    depth++;
                else if (Is(tokens[t], ")"))
                    depth--;
                else if (tokens[t].Kind == TokenKind.Variable && t + 1 < tokens.Count && Is(tokens[t + 1], "UNKNOWN")
                         && !names.Exists(n => n.Equals(tokens[t].Text, StringComparison.OrdinalIgnoreCase)))
                    names.Add(tokens[t].Text);
            }
        }

        return names;
    }

    private static bool Is(Token token, string text) => token.Text.Equals(text, StringComparison.OrdinalIgnoreCase);

    private enum TokenKind { Variable, Word, Other }

    private enum VariableUse { Read, Assigned, Declared, ProcedureParameter }

    private enum ListKind { None, Select, Set, Declare, Fetch, FetchInto }

    private readonly record struct Token(int Start, string Text, TokenKind Kind);

    /// <summary>The code of <paramref name="text"/> as names, words and single characters. Comments give no token, and a
    /// literal or delimited name gives one.</summary>
    private static List<Token> Tokenize(string? text)
    {
        var tokens = new List<Token>();
        if (string.IsNullOrEmpty(text))
            return tokens;

        var i = 0;
        while (i < text.Length)
        {
            var c = text[i];
            var start = i;
            if (c == '\'' || c == '"' || c == '[')
            {
                i = SkipDelimited(text, i, c == '[' ? ']' : c);
                tokens.Add(new Token(start, text[start..i], TokenKind.Other));
            }
            else if (c == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                while (i < text.Length && text[i] != '\n' && text[i] != '\r')
                    i++;
            }
            else if (c == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                i = SkipBlockComment(text, i);
            }
            else if (c == '@' && i + 1 < text.Length && IsWordCharacter(text[i + 1]))
            {
                i += 2;
                while (i < text.Length && IsWordCharacter(text[i]))
                    i++;
                tokens.Add(new Token(start, text[start..i], TokenKind.Variable));
            }
            else if (IsWordCharacter(c))
            {
                while (i < text.Length && IsWordCharacter(text[i]))
                    i++;
                tokens.Add(new Token(start, text[start..i], TokenKind.Word));
            }
            else
            {
                i++;
                if (!char.IsWhiteSpace(c))
                    tokens.Add(new Token(start, text[start..i], TokenKind.Other));
            }
        }

        return tokens;
    }

    /// <summary>
    /// The index past the delimited run that opens at <paramref name="open"/>, where a doubled closer is one
    /// closer inside the run; a run with no closer reaches the end of the text.
    /// </summary>
    private static int SkipDelimited(string text, int open, char close)
    {
        var i = open + 1;
        while (i < text.Length)
        {
            if (text[i] == close)
            {
                if (i + 1 < text.Length && text[i + 1] == close)
                {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return text.Length;
    }

    /// <summary>
    /// The index past the block comment that opens at <paramref name="open"/>, counting nested openers; a comment
    /// with no closer reaches the end of the text.
    /// </summary>
    private static int SkipBlockComment(string text, int open)
    {
        var depth = 0;
        var i = open;
        while (i < text.Length)
        {
            if (text[i] == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                depth++;
                i += 2;
            }
            else if (text[i] == '*' && i + 1 < text.Length && text[i + 1] == '/')
            {
                depth--;
                i += 2;
                if (depth == 0)
                    return i;
            }
            else
            {
                i++;
            }
        }
        return text.Length;
    }

    private static bool IsWordCharacter(char c) => char.GetUnicodeCategory(c) switch
    {
        UnicodeCategory.UppercaseLetter or UnicodeCategory.LowercaseLetter or UnicodeCategory.TitlecaseLetter
            or UnicodeCategory.ModifierLetter or UnicodeCategory.OtherLetter
            or UnicodeCategory.DecimalDigitNumber or UnicodeCategory.NonSpacingMark or UnicodeCategory.ConnectorPunctuation => true,
        _ => false,
    };
}
