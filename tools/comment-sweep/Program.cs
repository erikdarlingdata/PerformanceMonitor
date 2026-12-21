using System.Diagnostics;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

// Comment-sweep guard: every changed .cs file must have the same code as the base, comments and whitespace aside.
// Usage: CommentSweepGuard <baseRef> [repoRoot]    compares <merge-base of baseRef and HEAD> with HEAD
//        CommentSweepGuard --self-test
// Exit 0: all changed files match. Exit 1: a file's code changed, was added, deleted or would not parse. Exit 2: usage or git error.
return args.Length >= 1 && args[0] == "--self-test" ? SelfTest() : Run(args);

static int Run(string[] args)
{
    if (args.Length < 1 || args.Length > 2)
    {
        Console.Error.WriteLine("usage: CommentSweepGuard <baseRef> [repoRoot]  |  CommentSweepGuard --self-test");
        return 2;
    }

    string root = args.Length == 2 ? args[1] : Directory.GetCurrentDirectory();
    string? mergeBase = Git(root, "merge-base", args[0], "HEAD")?.Trim();
    if (string.IsNullOrEmpty(mergeBase))
    {
        Console.Error.WriteLine("no merge base between " + args[0] + " and HEAD");
        return 2;
    }

    string? status = Git(root, "diff", "--name-status", "-M", "-z", mergeBase, "HEAD");
    if (status == null)
    {
        return 2;
    }

    // -z output: status NUL path NUL, and for a rename status NUL old NUL new NUL.
    string[] parts = status.Split('\0', StringSplitOptions.RemoveEmptyEntries);
    var failures = new List<string>();
    int checkedFiles = 0;
    for (int i = 0; i < parts.Length;)
    {
        string code = parts[i++];
        string oldPath = parts[i++];
        string newPath = oldPath;
        if (code[0] == 'R' || code[0] == 'C')
        {
            newPath = parts[i++];
        }

        if (!newPath.EndsWith(".cs", StringComparison.OrdinalIgnoreCase) && !oldPath.EndsWith(".cs", StringComparison.OrdinalIgnoreCase))
        {
            continue;
        }

        // The guard's own source is reviewed in the PR that changes it, and would otherwise flag itself as added.
        if (newPath.StartsWith("tools/comment-sweep/", StringComparison.Ordinal))
        {
            continue;
        }

        checkedFiles++;
        if (code[0] == 'A' || code[0] == 'D')
        {
            failures.Add(newPath + "  (" + (code[0] == 'A' ? "added" : "deleted") + ", a sweep PR changes comments only)");
            continue;
        }

        string? before = Git(root, "show", mergeBase + ":" + oldPath);
        string? after = Git(root, "show", "HEAD:" + newPath);
        if (before == null || after == null)
        {
            return 2;
        }

        string? diff = FirstCodeDifference(before, after);
        if (diff != null)
        {
            failures.Add(newPath + "  " + diff);
        }
    }

    foreach (string f in failures)
    {
        Console.WriteLine("CODE CHANGED: " + f);
    }

    Console.WriteLine("comment-sweep guard: " + checkedFiles + " changed .cs files checked, " + failures.Count + " with code changes");
    return failures.Count == 0 ? 0 : 1;
}

// Null when the two texts differ only in comments and whitespace. Otherwise a short description of the first difference.
static string? FirstCodeDifference(string before, string after)
{
    List<string> a = CodeStream(before);
    List<string> b = CodeStream(after);
    int n = Math.Min(a.Count, b.Count);
    for (int i = 0; i < n; i++)
    {
        if (a[i] != b[i])
        {
            return "token " + i + ": '" + Clip(a[i]) + "' became '" + Clip(b[i]) + "'";
        }
    }

    return a.Count == b.Count ? null : "token count " + a.Count + " became " + b.Count;
}

static string Clip(string s) => (s.Length > 40 ? s[..40] + "..." : s).Replace("\r", "\\r").Replace("\n", "\\n");

// Every token (kind and exact text) plus every trivia that is neither a comment nor whitespace, in order.
// Roslyn lexes strings first, so a // inside a string literal is part of the string token, never a comment.
// Preprocessor directives and disabled-text trivia stay in the stream: comment edits inside an inactive #if branch are flagged.
static List<string> CodeStream(string text)
{
    SyntaxTree tree = CSharpSyntaxTree.ParseText(text.TrimStart('\uFEFF'));
    var list = new List<string>();
    foreach (SyntaxToken token in tree.GetRoot().DescendantTokens(descendIntoTrivia: false))
    {
        foreach (SyntaxTrivia t in token.LeadingTrivia)
        {
            AddTrivia(list, t);
        }

        list.Add(token.Kind() + ":" + token.Text);
        foreach (SyntaxTrivia t in token.TrailingTrivia)
        {
            AddTrivia(list, t);
        }
    }

    foreach (Diagnostic d in tree.GetDiagnostics())
    {
        if (d.Severity == DiagnosticSeverity.Error)
        {
            list.Add("PARSE-ERROR:" + d.Id);
            break;
        }
    }

    return list;
}

static void AddTrivia(List<string> list, SyntaxTrivia t)
{
    switch (t.Kind())
    {
        case SyntaxKind.SingleLineCommentTrivia:
        case SyntaxKind.MultiLineCommentTrivia:
        case SyntaxKind.SingleLineDocumentationCommentTrivia:
        case SyntaxKind.MultiLineDocumentationCommentTrivia:
        case SyntaxKind.WhitespaceTrivia:
        case SyntaxKind.EndOfLineTrivia:
            return;
        default:
            list.Add("trivia " + t.Kind() + ":" + t.ToString());
            return;
    }
}

static string? Git(string root, params string[] gitArgs)
{
    var psi = new ProcessStartInfo("git")
    {
        WorkingDirectory = root,
        RedirectStandardOutput = true,
        RedirectStandardError = true,
        StandardOutputEncoding = Encoding.UTF8,
    };
    foreach (string a in gitArgs)
    {
        psi.ArgumentList.Add(a);
    }

    using Process p = Process.Start(psi)!;
    Task<string> err = p.StandardError.ReadToEndAsync();
    string output = p.StandardOutput.ReadToEnd();
    p.WaitForExit();
    if (p.ExitCode != 0)
    {
        Console.Error.WriteLine("git " + string.Join(' ', gitArgs) + " failed: " + err.Result.Trim());
        return null;
    }

    return output;
}

static int SelfTest()
{
    string baseText = "class C { string S = \"a // b\"; /* x */ int M() { return 1; } }\n";
    var cases = new (string Name, string Text, bool ShouldMatch)[]
    {
        ("comments and whitespace removed", "// header\nclass C {\n  /// <summary>x</summary>\n  string S = \"a // b\";\n  int M() { return 1; } // tail\n}\n", true),
        ("// inside a string edited", "class C { string S = \"a // c\"; int M() { return 1; } }\n", false),
        ("string content cut at //", "class C { string S = \"a \"; int M() { return 1; } }\n", false),
        ("code changed", "class C { string S = \"a // b\"; int M() { return 2; } }\n", false),
        ("statement added", "class C { string S = \"a // b\"; int M() { Foo(); return 1; } }\n", false),
    };
    int bad = 0;
    foreach (var c in cases)
    {
        bool match = FirstCodeDifference(baseText, c.Text) == null;
        bool ok = match == c.ShouldMatch;
        Console.WriteLine((ok ? "ok   " : "FAIL ") + c.Name);
        if (!ok)
        {
            bad++;
        }
    }

    return bad == 0 ? 0 : 1;
}
