/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Takes the PLAN PER VALUE query hint out of a query text (#12723). SQL Server adds it to the text of a
/// Parameter Sensitive Plan variant, and on SQL Server 2025 of an optional parameter plan, and a query that
/// holds it fails with "Incorrect syntax near 'PLAN'".
/// </summary>
public static class PlanPerValueHint
{
    private enum TokenKind { Space, LineComment, BlockComment, Word, Quoted, Open, Close, Comma, Semicolon, Other }

    private readonly record struct Token(TokenKind Kind, int Start, int End);

    /* One entry of an OPTION list, as code-token positions, and the comma that follows it (-1 for the last). */
    private readonly record struct Entry(int First, int Last, int Comma);

    /// <summary>
    /// <paramref name="queryText"/> without the hint. Other hints of the same OPTION list stay, and the whole
    /// clause goes when the hint was all it held. A text that can't be read with certainty (cut off inside a
    /// string, a comment or the clause, for example) comes back as it is.
    /// </summary>
    public static string Remove(string queryText)
    {
        if (queryText.IndexOf("VALUE", StringComparison.OrdinalIgnoreCase) < 0)
            return queryText;

        var tokens = Tokenize(queryText);
        return tokens == null ? queryText : new Walk(queryText, tokens).Run();
    }

    /* Strings, comments and bracketed or quoted names are single tokens, so nothing inside one can look
       like the hint or unbalance a parenthesis. A run that never closes returns null. */
    private static List<Token>? Tokenize(string text)
    {
        var tokens = new List<Token>();
        var i = 0;
        while (i < text.Length)
        {
            var start = i;
            var c = text[i];
            TokenKind kind;
            if (char.IsWhiteSpace(c))
            {
                while (i < text.Length && char.IsWhiteSpace(text[i]))
                    i++;
                kind = TokenKind.Space;
            }
            else if (c == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                while (i < text.Length && text[i] != '\r' && text[i] != '\n')
                    i++;
                kind = TokenKind.LineComment;
            }
            else if (c == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                i = EndOfBlockComment(text, i);
                if (i < 0)
                    return null;
                kind = TokenKind.BlockComment;
            }
            else if (c is '\'' or '"' or '[')
            {
                i = EndOfQuoted(text, i, c == '[' ? ']' : c);
                if (i < 0)
                    return null;
                kind = TokenKind.Quoted;
            }
            else if (IsWordCharacter(c))
            {
                while (i < text.Length && IsWordCharacter(text[i]))
                    i++;
                kind = TokenKind.Word;
            }
            else
            {
                i++;
                kind = c switch
                {
                    '(' => TokenKind.Open,
                    ')' => TokenKind.Close,
                    ',' => TokenKind.Comma,
                    ';' => TokenKind.Semicolon,
                    _ => TokenKind.Other,
                };
            }
            tokens.Add(new Token(kind, start, i));
        }
        return tokens;
    }

    private static bool IsWordCharacter(char c) => char.IsLetterOrDigit(c) || c is '_' or '@' or '#' or '$';

    /* The index past the run that opens at open, where a doubled closer is one closer inside the run, or -1. */
    private static int EndOfQuoted(string text, int open, char close)
    {
        for (var i = open + 1; i < text.Length; i++)
        {
            if (text[i] != close)
                continue;
            if (i + 1 < text.Length && text[i + 1] == close)
            {
                i++;
                continue;
            }
            return i + 1;
        }
        return -1;
    }

    /* The index past the block comment that opens at open, counting nested openers, or -1. */
    private static int EndOfBlockComment(string text, int open)
    {
        var depth = 0;
        var i = open;
        while (i + 1 < text.Length)
        {
            if (text[i] == '/' && text[i + 1] == '*')
            {
                depth++;
                i += 2;
            }
            else if (text[i] == '*' && text[i + 1] == '/')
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
        return -1;
    }

    private sealed class Walk
    {
        private readonly string _text;
        private readonly List<Token> _tokens;
        private readonly List<int> _code = new();
        private readonly int[] _closing;
        private readonly int[] _enclosing;
        private readonly bool[] _removed;

        public Walk(string text, List<Token> tokens)
        {
            _text = text;
            _tokens = tokens;
            _removed = new bool[tokens.Count];

            for (var i = 0; i < tokens.Count; i++)
            {
                if (tokens[i].Kind is not (TokenKind.Space or TokenKind.LineComment or TokenKind.BlockComment))
                    _code.Add(i);
            }

            /* Where each "(" closes and which "(" holds each code token, in one pass. */
            _closing = new int[_code.Count];
            _enclosing = new int[_code.Count];
            Array.Fill(_closing, -1);
            var open = new Stack<int>();
            for (var c = 0; c < _code.Count; c++)
            {
                _enclosing[c] = open.Count > 0 ? open.Peek() : -1;
                var kind = tokens[_code[c]].Kind;
                if (kind == TokenKind.Open)
                    open.Push(c);
                else if (kind == TokenKind.Close && open.Count > 0)
                    _closing[open.Pop()] = c;
            }
        }

        public string Run()
        {
            var changed = false;
            for (var c = 0; c + 1 < _code.Count; c++)
            {
                if (IsWord(c, "OPTION") && KindAt(c + 1) == TokenKind.Open && _closing[c + 1] >= 0 && RemoveHints(c))
                    changed = true;
            }
            if (!changed)
                return _text;

            var sb = new StringBuilder(_text.Length);
            for (var i = 0; i < _tokens.Count; i++)
            {
                if (!_removed[i])
                    sb.Append(_text, _tokens[i].Start, _tokens[i].End - _tokens[i].Start);
            }
            return sb.ToString();
        }

        /* Marks the hint entries of the OPTION list that starts at code token option. All of a list's hints are
           found before any is marked, so each takes one comma and the list stays valid. */
        private bool RemoveHints(int option)
        {
            var list = option + 1;
            var end = _closing[list];

            var entries = new List<Entry>();
            var first = list + 1;
            for (var c = list + 1; c <= end; c++)
            {
                if (c != end && !(KindAt(c) == TokenKind.Comma && _enclosing[c] == list))
                    continue;
                entries.Add(new Entry(first, c - 1, c == end ? -1 : c));
                first = c + 1;
            }

            var isHint = new bool[entries.Count];
            var any = false;
            var lastKept = -1;
            for (var i = 0; i < entries.Count; i++)
            {
                isHint[i] = IsHint(entries[i]);
                any |= isHint[i];
                if (!isHint[i])
                    lastKept = i;
            }
            if (!any)
                return false;

            if (lastKept < 0)
            {
                RemoveClause(option, end);
                return true;
            }

            for (var i = 0; i < entries.Count; i++)
            {
                if (!isHint[i])
                    continue;
                for (var t = _code[entries[i].First]; t <= _code[entries[i].Last]; t++)
                    _removed[t] = true;

                /* A hint before the last kept entry takes the comma after it, one after it the comma before. */
                RemoveComma(i < lastKept ? entries[i].Comma : entries[i - 1].Comma);
            }
            return true;
        }

        private bool IsHint(Entry e) =>
            e.Last - e.First >= 4
            && IsWord(e.First, "PLAN") && IsWord(e.First + 1, "PER") && IsWord(e.First + 2, "VALUE")
            && KindAt(e.First + 3) == TokenKind.Open && _closing[e.First + 3] == e.Last;

        /* The comma and the space after it. */
        private void RemoveComma(int c)
        {
            var t = _code[c];
            _removed[t] = true;
            for (var i = t + 1; i < _tokens.Count && _tokens[i].Kind == TokenKind.Space; i++)
                _removed[i] = true;
        }

        /* OPTION through its ")". Comments stay, and so does the line break that ends a line comment. */
        private void RemoveClause(int option, int close)
        {
            var first = _code[option];
            var last = _code[close];
            for (var i = first; i <= last; i++)
            {
                var kind = _tokens[i].Kind;
                if (kind is TokenKind.LineComment or TokenKind.BlockComment)
                    continue;
                if (kind == TokenKind.Space && _tokens[i - 1].Kind == TokenKind.LineComment)
                    continue;
                _removed[i] = true;
            }

            /* The space before the clause goes with it when nothing is left to keep apart. */
            if (last + 1 < _tokens.Count && _tokens[last + 1].Kind is not (TokenKind.Space or TokenKind.Semicolon))
                return;
            var start = first;
            while (start > 0 && _tokens[start - 1].Kind == TokenKind.Space)
                start--;
            if (start > 0 && _tokens[start - 1].Kind == TokenKind.LineComment)
                return;
            for (var i = start; i < first; i++)
                _removed[i] = true;
        }

        private TokenKind KindAt(int c) => _tokens[_code[c]].Kind;

        private bool IsWord(int c, string word)
        {
            var token = _tokens[_code[c]];
            return token.Kind == TokenKind.Word
                && token.End - token.Start == word.Length
                && string.Compare(_text, token.Start, word, 0, word.Length, StringComparison.OrdinalIgnoreCase) == 0;
        }
    }
}
