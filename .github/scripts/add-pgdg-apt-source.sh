#!/usr/bin/env bash
set -euo pipefail

# Add PostgreSQL's own apt repository (apt.postgresql.org, "PGDG") for this
# runner's Ubuntu release, so that `apt-get install postgresql-16` works on a
# release whose own archive no longer carries PostgreSQL 16 (Ubuntu 26.04, the
# organization's self-hosted runners). Blacksmith's Ubuntu 24.04 image already
# installs postgresql-16 from this repository, so the same packages are used.
#
# apt checks the repository against .github/apt/apt.postgresql.org.asc, the
# repository's signing key as published at
# https://www.postgresql.org/media/keys/ACCC4CF8.asc (fingerprint
# B97B 0AFC AA1A 47F0 44F2 44A0 7FCC 7D46 ACCC 4CF8). If the repository ever
# signs with another key, `apt-get update` fails here rather than installing
# anything unverified; replace the file with the new key after checking its
# fingerprint on www.postgresql.org.
#
# The packages' scripts would otherwise create and try to start a default
# "main" cluster on port 5432, where the job's PostgreSQL service listens; the
# tests start their own clusters, so none is created.
#
# Usage: bash .github/scripts/add-pgdg-apt-source.sh

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
KEY="${SCRIPT_DIR}/../apt/apt.postgresql.org.asc"

SUDO=()
if [[ "$(id -u)" -ne 0 ]]; then
  SUDO=(sudo)
fi

# shellcheck source=/dev/null
codename="$(. /etc/os-release && printf '%s' "${VERSION_CODENAME:-}")"
if [[ -z "${codename}" ]]; then
  printf '::error::add-pgdg-apt-source: cannot tell the Ubuntu release from /etc/os-release\n' >&2
  exit 1
fi

"${SUDO[@]}" install -d -m 0755 /etc/apt/keyrings /etc/postgresql-common/createcluster.d
"${SUDO[@]}" install -m 0644 -- "${KEY}" /etc/apt/keyrings/apt.postgresql.org.asc
printf 'create_main_cluster = false\n' |
  "${SUDO[@]}" tee /etc/postgresql-common/createcluster.d/no-main-cluster.conf >/dev/null
printf 'Types: deb\nURIs: https://apt.postgresql.org/pub/repos/apt\nSuites: %s-pgdg\nComponents: main\nSigned-By: /etc/apt/keyrings/apt.postgresql.org.asc\n' \
  "${codename}" | "${SUDO[@]}" tee /etc/apt/sources.list.d/pgdg.sources >/dev/null
printf 'add-pgdg-apt-source: added https://apt.postgresql.org/pub/repos/apt %s-pgdg\n' "${codename}"
