dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q 2>&1 | grep -E "Build succeeded|error CS|Warning\(s\)" | sed "s/^/Total: /"
cd Darling/Darling.Tests/bin/Debug/net10.0-windows
rm -f "$TEMP/lab11062.txt" "$TEMP/lab11062-plans.txt"
DARLING_LAB=1 ./Darling.Tests.exe -class "*ProcedureStatsDayReadLab*" 2>&1 | grep -E "FAIL|Total:|rror" | head -20
cat "$(cygpath -u "$TEMP")/lab11062.txt" | sed "s/^/Total: /"
cp "$(cygpath -u "$TEMP")/lab11062-plans.txt" /c/runner/lab11062-plans.txt 2>&1 | head -2
