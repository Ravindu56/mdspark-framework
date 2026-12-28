#!/usr/bin/env bash
# Starts a container as one rank of a job (contract C5).
#
#   driver                 waits for mpirun to start a rank over SSH
#   coordinator ARGS...    waits for the drivers, then runs `mdspark-rank ARGS...` on all ranks
#   allocate ARGS...       prints the limits for the drivers of a job; needs no key and no drivers
#   anything else          runs that command
#
# Both roles need the job's private key in /run/secrets/mdspark-ssh/id. The coordinator also needs
# MDSPARK_DRIVER_HOSTS, a comma-separated list with one host per driver.
set -euo pipefail

fail() { echo "mdspark: $*" >&2; exit 2; }

setup_ssh() {
  local secret=/run/secrets/mdspark-ssh/id public
  [ -r "$secret" ] || fail "cannot read the job's SSH key at $secret"
  # SSH accepts only a private copy that belongs to this user.
  install -d -m 700 ~/.ssh
  install -m 600 "$secret" ~/.ssh/id
  public="$(ssh-keygen -y -f ~/.ssh/id)"
  echo "$public" > ~/.ssh/authorized_keys
  echo "* $public" > ~/.ssh/known_hosts
  install -m 600 /opt/mdspark/ssh/ssh_config ~/.ssh/config
}

# Values that differ between containers, for bin/mdspark-rank. mpirun would pass on the
# coordinator's values.
write_rank_env() {
  local name
  : > ~/.mdspark-rank-env
  for name in MDSPARK_NODE MDSPARK_IN_CONTAINER MDSPARK_REQUESTED_CPU \
              MDSPARK_REQUESTED_MEMORY_MIB; do
    [ -z "${!name:-}" ] || printf 'export %s=%q\n' "$name" "${!name}" >> ~/.mdspark-rank-env
  done
}

coordinator() {
  [ -n "${MDSPARK_DRIVER_HOSTS:-}" ] || fail "MDSPARK_DRIVER_HOSTS is not set"
  [ $# -gt 0 ] || fail "the coordinator needs a command, such as: run --workload kmeans ..."
  local -a drivers forward=()
  local host name timeout="${MDSPARK_START_TIMEOUT:-120}"
  IFS=, read -ra drivers <<< "$MDSPARK_DRIVER_HOSTS"

  SECONDS=0
  for host in "${drivers[@]}"; do
    until ssh "$host" true 2>/dev/null; do
      [ "$SECONDS" -lt "$timeout" ] || {
        echo "mdspark: driver '$host' did not answer within $timeout s" >&2; exit 1; }
      sleep 1
    done
  done

  # Rank 0 runs here and each driver host gets one rank, in the order of the list.
  { echo "$(hostname) slots=1"; printf '%s slots=1\n' "${drivers[@]}"; } > ~/hostfile
  for name in SPARK_DRIVER_MEMORY MDSPARK_COORDINATOR_MEMORY SLOTS_OVERRIDE MPJ_SHARED_STORAGE \
              MDSPARK_GIT_COMMIT MDSPARK_MPI_LIBRARY MDSPARK_PREDICTOR_VERSION \
              MDSPARK_DEPLOY_VERSION; do
    [ -z "${!name:-}" ] || forward+=(-x "$name")
  done
  # When a driver's container disappears, mpirun of Open MPI 5.0 sometimes returns 0. So success
  # needs a sign from rank 0 as well, which runs in this container.
  export MDSPARK_SUCCESS_FILE=~/job-succeeded
  export MDSPARK_PENDING_RECORD=~/pending-record.json
  rm -f "$MDSPARK_SUCCESS_FILE" "$MDSPARK_PENDING_RECORD"
  local status=0 launcher
  mpirun -x MDSPARK_SUCCESS_FILE -x MDSPARK_PENDING_RECORD --hostfile ~/hostfile \
    -np $(( ${#drivers[@]} + 1 )) --bind-to none \
    "${forward[@]}" /opt/mdspark/bin/mdspark-rank "$@" &
  launcher=$!
  trap 'kill -TERM "$launcher"' TERM INT
  wait "$launcher" || status=$?
  # A signal ends the first wait early; mpirun still has to stop the ranks.
  while kill -0 "$launcher" 2>/dev/null; do wait "$launcher" || status=$?; done
  if [ "$status" = 0 ] && [ ! -e "$MDSPARK_SUCCESS_FILE" ]; then
    echo "mdspark: mpirun returned 0, but the job did not finish" >&2
    status=1
  fi
  # mpirun can kill rank 0 before it records the failure.
  if [ -e "$MDSPARK_PENDING_RECORD" ]; then
    /opt/mdspark/bin/mdspark-rank record-failure "$MDSPARK_PENDING_RECORD" || true
  fi
  exit "$status"
}

case "${1:-}" in
  driver) setup_ssh; write_rank_env; exec /usr/sbin/sshd -D -e -f /opt/mdspark/ssh/sshd_config ;;
  coordinator) shift; setup_ssh; write_rank_env; coordinator "$@" ;;
  allocate) exec /opt/mdspark/bin/mdspark-rank "$@" ;;
  *) exec "$@" ;;
esac
