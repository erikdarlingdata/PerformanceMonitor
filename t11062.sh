dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q 2>&1 | grep -E 'Build succeeded|error CS|Warning\(s\)' | sed 's/^/Total: /'
cd Darling/Darling.Tests/bin/Debug/net10.0-windows
./Darling.Tests.exe -class "*$1*" 2>&1 | grep -E 'FAIL|Total:|Assert|seed|more than' | cut -c1-300 | head -30
