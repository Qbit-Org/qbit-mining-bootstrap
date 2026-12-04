#!/usr/bin/env bash
set -euo pipefail

# Run a job's tests as an unprivileged user when the job's steps run as root.
#
# PostgreSQL's initdb, pg_ctl and postgres refuse to run as root, and some
# tests take a permission away from themselves (share_archive's 0300
# directory), which root ignores. The organization's self-hosted runners run
# every step as root; Blacksmith's and GitHub's runners run them as their own
# unprivileged user `runner`, and there both commands below change nothing.
#
#   run-as-test-user.sh setup
#       As root: create the user `runner` (unless the image has one) and give
#       it what the tests write: the checkout (with target/), Cargo's and
#       rustup's homes, and PRISM_TEST_GATE_MANIFEST. Every directory above
#       those is made traversable. CARGO_HOME and RUSTUP_HOME are written to
#       GITHUB_ENV, so the user reaches the toolchain root installed.
#
#   run-as-test-user.sh run COMMAND [ARGUMENT...]
#       As root: run COMMAND as that user with its own HOME, USER and LOGNAME
#       and the rest of the environment unchanged. GITHUB_STEP_SUMMARY, which
#       the runner owns, is replaced by a file the user can write, appended to
#       the real summary afterwards. Exits with COMMAND's status. As any other
#       user: run COMMAND as is.

TEST_USER=runner

usage() {
  printf 'usage: run-as-test-user.sh setup | run COMMAND [ARGUMENT...]\n' >&2
  exit 2
}

[[ $# -ge 1 ]] || usage
mode="$1"
shift

if [[ "$(id -u)" -ne 0 ]]; then
  case "${mode}" in
    setup) exit 0 ;;
    run) [[ $# -ge 1 ]] || usage; exec "$@" ;;
    *) usage ;;
  esac
fi

test_home() {
  getent passwd "${TEST_USER}" | cut -d: -f6
}

setup() {
  local cargo_home rustup_home home owner path dir
  if ! id -u "${TEST_USER}" >/dev/null 2>&1; then
    useradd --create-home --user-group --shell /bin/bash "${TEST_USER}"
  fi
  home="$(test_home)"
  owner="${TEST_USER}:$(id -gn "${TEST_USER}")"
  if [[ ! -d "${home}" ]]; then
    mkdir -p -- "${home}"
    chown "${owner}" "${home}"
  fi
  cargo_home="${CARGO_HOME:-${HOME}/.cargo}"
  rustup_home="${RUSTUP_HOME:-${HOME}/.rustup}"
  for path in "${GITHUB_WORKSPACE}" "${RUNNER_TEMP}" "${cargo_home}" "${rustup_home}"; do
    dir="$(dirname -- "${path}")"
    while [[ "${dir}" != / ]]; do
      chmod o+x -- "${dir}"
      dir="$(dirname -- "${dir}")"
    done
  done
  chmod o+rx -- "${RUNNER_TEMP}"
  chown -R "${owner}" "${GITHUB_WORKSPACE}" "${cargo_home}" "${rustup_home}"
  if [[ -n "${PRISM_TEST_GATE_MANIFEST:-}" ]]; then
    touch -- "${PRISM_TEST_GATE_MANIFEST}"
    chown "${owner}" "${PRISM_TEST_GATE_MANIFEST}"
  fi
  printf 'CARGO_HOME=%s\nRUSTUP_HOME=%s\n' "${cargo_home}" "${rustup_home}" >> "${GITHUB_ENV:?}"
  printf 'run-as-test-user: tests run as %s (uid %s, home %s); Cargo %s, rustup %s\n' \
    "${TEST_USER}" "$(id -u "${TEST_USER}")" "${home}" "${cargo_home}" "${rustup_home}"
}

run() {
  local home group summary status=0
  [[ $# -ge 1 ]] || usage
  home="$(test_home || true)"
  if [[ -z "${home}" ]]; then
    printf '::error::run-as-test-user: no user %s; run "run-as-test-user.sh setup" first\n' "${TEST_USER}" >&2
    exit 1
  fi
  group="$(id -gn "${TEST_USER}")"
  if [[ -z "${GITHUB_STEP_SUMMARY:-}" ]]; then
    exec setpriv --reuid="${TEST_USER}" --regid="${group}" --init-groups \
      env HOME="${home}" USER="${TEST_USER}" LOGNAME="${TEST_USER}" "$@"
  fi
  summary="$(mktemp)"
  chown "${TEST_USER}:${group}" "${summary}"
  setpriv --reuid="${TEST_USER}" --regid="${group}" --init-groups \
    env HOME="${home}" USER="${TEST_USER}" LOGNAME="${TEST_USER}" GITHUB_STEP_SUMMARY="${summary}" "$@" ||
    status=$?
  cat -- "${summary}" >> "${GITHUB_STEP_SUMMARY}"
  rm -f -- "${summary}"
  exit "${status}"
}

case "${mode}" in
  setup) [[ $# -eq 0 ]] || usage; setup ;;
  run) run "$@" ;;
  *) usage ;;
esac
