#!/usr/bin/env bash
set -euo pipefail

# Prepare a runner whose Ubuntu release no longer carries PostgreSQL 16
# (Ubuntu 26.04, the organization's self-hosted runners) for
# `apt-get install postgresql-16`, so the packages and what they install are
# the ones Blacksmith's Ubuntu 24.04 image has:
#
# - PostgreSQL's own apt repository (apt.postgresql.org, "PGDG") for this
#   release; Blacksmith's image installs postgresql-16 from it too. apt checks
#   it against .github/apt/apt.postgresql.org.asc, the repository's signing
#   key as published at https://www.postgresql.org/media/keys/ACCC4CF8.asc
#   (fingerprint B97B 0AFC AA1A 47F0 44F2 44A0 7FCC 7D46 ACCC 4CF8). If the
#   repository ever signs with another key, `apt-get update` fails rather
#   than installing anything unverified; replace the file with the new key
#   after checking its fingerprint on www.postgresql.org.
# - PostgreSQL 16's message catalogs. The image is a minimized one whose dpkg
#   settings leave out every /usr/share/locale/*/LC_MESSAGES/*.mo; a test
#   starts a cluster whose messages are German (table_locks'
#   on_a_server_whose_messages_are_german_a_timeout_is_still_told_from_a_cancel).
# - No default cluster: the packages' scripts would otherwise create a "main"
#   cluster and try to start it on port 5432, where the job's PostgreSQL
#   service listens. The tests start their own clusters.
#
# Usage: bash .github/scripts/prepare-postgresql-16.sh

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
KEY="${SCRIPT_DIR}/../apt/apt.postgresql.org.asc"

SUDO=()
if [[ "$(id -u)" -ne 0 ]]; then
  SUDO=(sudo)
fi

# shellcheck source=/dev/null
codename="$(. /etc/os-release && printf '%s' "${VERSION_CODENAME:-}")"
if [[ -z "${codename}" ]]; then
  printf '::error::prepare-postgresql-16: cannot tell the Ubuntu release from /etc/os-release\n' >&2
  exit 1
fi

"${SUDO[@]}" install -d -m 0755 /etc/apt/keyrings /etc/postgresql-common/createcluster.d /etc/dpkg/dpkg.cfg.d
"${SUDO[@]}" install -m 0644 -- "${KEY}" /etc/apt/keyrings/apt.postgresql.org.asc
printf 'Types: deb\nURIs: https://apt.postgresql.org/pub/repos/apt\nSuites: %s-pgdg\nComponents: main\nSigned-By: /etc/apt/keyrings/apt.postgresql.org.asc\n' \
  "${codename}" | "${SUDO[@]}" tee /etc/apt/sources.list.d/pgdg.sources >/dev/null
# dpkg reads dpkg.cfg.d in name order, so this comes after the image's own
# exclusions.
printf 'path-include=/usr/share/locale/*/LC_MESSAGES/*-16.mo\n' |
  "${SUDO[@]}" tee /etc/dpkg/dpkg.cfg.d/zz-postgresql-16-messages >/dev/null
printf 'create_main_cluster = false\n' |
  "${SUDO[@]}" tee /etc/postgresql-common/createcluster.d/no-main-cluster.conf >/dev/null
printf 'prepare-postgresql-16: added https://apt.postgresql.org/pub/repos/apt %s-pgdg\n' "${codename}"
