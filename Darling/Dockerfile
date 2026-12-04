# The Darling service container (#1804) — builds from source so `docker build` works from any checkout:
#
#   docker build -f Darling/Dockerfile -t performancemonitor-darling .
#
# Build context is the REPO ROOT (the service references PerformanceMonitor.Common / .Collectors /
# .Analysis / Darling.Storage by project). The runtime stage is the official aspnet image (the service
# hosts the web dashboard + MCP endpoint on Kestrel) and sets DOTNET_RUNNING_IN_CONTAINER, which is what
# the bind ladder's container gate keys on — network exposure with the mandatory token/CIDR works here
# under postgres.managed = false, because the compose port mapping is the boundary.
#
# The bundled zero-admin store is Windows-only BY DESIGN and never runs in this image: pair the container
# with the official timescale/timescaledb image (see the compose file) and keep postgres.managed = false.
# Secrets never land in darling.json — use env:/file: references (#1804 stage 1), which are compose
# `secrets:`-friendly.

# Pinned to the SDK global.json asks for, NOT the floating :10.0 tag. global.json names an SDK version
# as a minimum (rollForward latestMajor), and the floating tag moves to a newer SDK whenever Microsoft
# refreshes the image. Once that move crossed a feature band and every container build died with "A compatible .NET
# SDK was not found ... Installed SDKs: 10.0.400" and a bare exit code 155. It broke dev and both open PRs at once,
# and it broke on a Microsoft image refresh rather than on any commit here. The container builds on the pinned SDK,
# the same one CI builds on.
#
# The runner-side build never saw it because setup-dotnet resolves its SDK FROM global.json; only the
# container had an independent opinion about which SDK to use. Pinning removes that second opinion: bump
# this line and global.json together, deliberately, instead of being bumped by an upstream tag move.
# Dependabot's dotnet-sdk updates edit only global.json, so DockerfileSdkPinTests fails their pull request
# until this line matches (#3906).
FROM mcr.microsoft.com/dotnet/sdk:10.0.404 AS build

# The msbuild version property for the publish below, threaded in by nightly.yml (#3455) so the
# service compiled into a :nightly image stamps the same 3.7.0-nightly.<date>.<run> string its image
# tag carries. The informational version is what --version prints and what get_collection_health's
# service block serves, so a container answering with the clean release string while running a
# nightly is the defect that issue documents on the zip, one artifact over. Empty by default ON
# PURPOSE: the shell expansion below then adds no flag at all, the publish inherits the version
# Directory.Build.props declares, and every other consumer of this Dockerfile — build.yml's release
# image, a hand-run docker build — produces byte-for-byte the command it produced before the ARG
# existed.
ARG VERSION=
WORKDIR /src

# #7100: restore from only the files that decide WHAT is restored (the build-wide props, the SDK pin, the feed, and the
# project files of the service's closure), in a layer of its own, so a source-only change reuses the restored packages
# instead of downloading them again (darling-linux-store.yml carries the layer cache across runs). Nothing here can break
# the build: the publish below restores again, so a project the service newly references and this list lacks costs the
# cached layer for that project, not a failure.
COPY global.json Directory.Build.props Directory.Packages.props nuget.config ./
COPY Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj Darling/PerformanceMonitor.Darling.Service/
COPY Darling/PerformanceMonitor.Darling.Analysis/PerformanceMonitor.Darling.Analysis.csproj Darling/PerformanceMonitor.Darling.Analysis/
COPY Darling/PerformanceMonitor.Darling.Remediation/PerformanceMonitor.Darling.Remediation.csproj Darling/PerformanceMonitor.Darling.Remediation/
COPY Darling/PerformanceMonitor.Darling.Storage/PerformanceMonitor.Darling.Storage.csproj Darling/PerformanceMonitor.Darling.Storage/
COPY PerformanceMonitor.Alerting/PerformanceMonitor.Alerting.csproj PerformanceMonitor.Alerting/
COPY PerformanceMonitor.Analysis/PerformanceMonitor.Analysis.csproj PerformanceMonitor.Analysis/
COPY PerformanceMonitor.Collectors/PerformanceMonitor.Collectors.csproj PerformanceMonitor.Collectors/
COPY PerformanceMonitor.Common/PerformanceMonitor.Common.csproj PerformanceMonitor.Common/
COPY PerformanceMonitor.Notifications/PerformanceMonitor.Notifications.csproj PerformanceMonitor.Notifications/
COPY PerformanceMonitor.PlanAnalysis/PerformanceMonitor.PlanAnalysis.csproj PerformanceMonitor.PlanAnalysis/
RUN dotnet restore Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj

COPY . .

# The commit the image's service is built from (#9591), threaded in by nightly.yml and build.yml. The build context carries no .git
# (.dockerignore drops it), so the SDK finds no source revision inside the image and the service would stamp no commit: it would
# answer null on /version and in the service-start history. Passed as -p:SourceRevisionId, which the SDK keeps over its own lookup,
# and which Directory.Build.props stamps as the SourceCommit assembly metadata. Empty by default ON PURPOSE, like VERSION above:
# the shell expansion then adds no flag, and a hand-run docker build stamps no commit rather than a wrong one. The ARG sits after the restore layer
# and before the publish, because a RUN after an ARG misses the layer cache when the value changes: here a new commit misses only the publish layer, which a new COPY . . misses anyway.
ARG SOURCE_COMMIT=
RUN dotnet publish Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj \
    -c Release -o /app/publish ${VERSION:+-p:Version=$VERSION} ${SOURCE_COMMIT:+-p:SourceRevisionId=$SOURCE_COMMIT}

FROM mcr.microsoft.com/dotnet/aspnet:10.0
# Microsoft.Data.SqlClient probes the Kerberos GSSAPI library at connect time on Linux — even for SQL
# auth — and the aspnet base image does not carry it. Found the hard way in the #1804 container smoke.
RUN apt-get -o Acquire::Retries=5 update \
    && apt-get -o Acquire::Retries=5 install -y --no-install-recommends libgssapi-krb5-2 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /app/publish .

# #3914: where the service keeps the passwords of the least-privilege roles it provisions on the compose store.
# Created owner-only here and given to $APP_UID, because Docker seeds a new named volume from the image's directory,
# owner and mode included, so the compose file's darling-credentials volume starts owned by $APP_UID, mode 0700.
# The service creates each file 0600, and keeps the store's log-hash key there as well (#4004).
# The file log lives under CommonApplicationData, which is /usr/share on Linux, so that folder is given to $APP_UID too.
# A volume created by an earlier release is owned by root and is not reseeded: it needs the documented chown to $APP_UID,
# and until then the service stops collection and says so (#8141).
RUN mkdir -p /var/lib/darling/credentials /usr/share/PerformanceMonitorDarling/logs \
    && chown -R $APP_UID:$APP_UID /var/lib/darling /usr/share/PerformanceMonitorDarling \
    && chmod 700 /var/lib/darling/credentials
USER $APP_UID

# The config mount point the compose file uses; override DARLING_CONFIG to relocate.
ENV DARLING_CONFIG=/config/darling.json

# Web dashboard + MCP (both opt-in via darling.json; exposed here only behind their token gates).
EXPOSE 5153 5152

ENTRYPOINT ["dotnet", "PerformanceMonitor.Darling.Service.dll"]
