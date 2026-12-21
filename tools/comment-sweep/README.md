# Comment-sweep guard

Proves a comment-only change touched no code. For every `.cs` file changed between a base ref and `HEAD`, it parses the old and new text with Roslyn, drops all comment and whitespace trivia, and requires the two token streams to be identical. A `//` inside a string literal is part of the string token, so it counts as code. An added or deleted `.cs` file fails (a sweep PR changes comments only). A file whose old and new paths are both under `tools/comment-sweep/` is skipped, so a file renamed into that folder is still compared. A file that does not parse at the base or at `HEAD` fails, even with the same error on both sides.

Run it on a committed branch, from the repo root, on the build machine: `dotnet run --project tools/comment-sweep -c Release -- origin/dev` (exit 0 passes, 1 lists each `CODE CHANGED` file, 2 is a git or usage error). `-- --self-test` checks the guard itself. Every comment-sweep PR runs it and puts the result line in its body.
