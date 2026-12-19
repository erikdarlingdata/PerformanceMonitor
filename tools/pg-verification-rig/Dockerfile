# A PostgreSQL TARGET with every instrument this product reads, for verifying collectors against a real
# self-hosted server (#2622, #2623, #2625, #2629, #2630 were all found this way).
#
# The extensions come from the PGDG apt repository as PACKAGES, except system_stats, which is built at the end. Building them from source is the obvious
# approach and the wrong one: it turns a two-minute image into a twenty-minute one and pins you to whatever
# compiler flags you guessed, when Debian already ships them built against this exact server.
ARG PG_MAJOR=17
FROM postgres:${PG_MAJOR}
ARG PG_MAJOR

RUN apt-get -o Acquire::Retries=5 update \
 && apt-get -o Acquire::Retries=5 install -y --no-install-recommends \
      postgresql-${PG_MAJOR}-pg-wait-sampling \
      postgresql-${PG_MAJOR}-pg-stat-kcache \
      postgresql-${PG_MAJOR}-pg-qualstats \
      postgresql-${PG_MAJOR}-hypopg \
      postgresql-${PG_MAJOR}-cron \
 && rm -rf /var/lib/apt/lists/*

# system_stats (#12100) has no PGDG apt package: apt.postgresql.org carries none, and the PGDG list holds only an RPM
# (system_stats_17). It is built from EnterpriseDB's tagged source with PGXS, and the build tools leave the image after.
ARG SYSTEM_STATS_TAG=v4.1
RUN apt-get -o Acquire::Retries=5 update \
 && apt-get -o Acquire::Retries=5 install -y --no-install-recommends \
      build-essential git ca-certificates postgresql-server-dev-${PG_MAJOR} \
 && git clone --depth 1 --branch "${SYSTEM_STATS_TAG}" https://github.com/EnterpriseDB/system_stats.git /tmp/system_stats \
 && make -C /tmp/system_stats USE_PGXS=1 \
 && make -C /tmp/system_stats USE_PGXS=1 install \
 && rm -rf /tmp/system_stats \
 && apt-get purge -y --auto-remove build-essential git postgresql-server-dev-${PG_MAJOR} \
 && rm -rf /var/lib/apt/lists/*
