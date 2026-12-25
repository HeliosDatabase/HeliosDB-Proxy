# shellcheck shell=bash
# The backend of the user-path benchmark: which server is measured, and how
# psql/pgbench reach it. Sourced by scripts/regress/bench-usertp.sh and
# scripts/perf-gate-userpath.sh; it starts, stops and changes no server.
#
# Env (the names and defaults of scripts/regress/run.sh):
#   BK=pg    (default) PostgreSQL 18.4: PG_BACKEND_HOST, _PORT, _USER, _PASSWORD
#            and _DB (default 127.0.0.1 25433 bench benchpass benchdb)
#   BK=nano  HeliosDB-Nano: NANO_BACKEND_HOST, _PORT, _USER, _PASSWORD and _DB
#            (default 127.0.0.1 54320 postgres, no password, postgres). Without
#            a password name the server with REGRESS_BACKEND.
#   REGRESS_BACKEND=host:port:user:password:db  replaces all five values, for
#            either BK; the password may be empty. Prefer an IP address to a host
#            name: the proxy resolves a name on an extra thread, which then is
#            counted with its worker threads.
#   CLIENT_TIMEOUT_SECS=120  a psql call that takes longer is ended, and so is a
#            pgbench run that takes this much longer than its own duration: a
#            server or proxy that hangs must end a run, not hold it for ever

IMG="postgres:18.4-bookworm"   # client image (psql, pgbench)
CLIENT_TIMEOUT_SECS="${CLIENT_TIMEOUT_SECS:-120}"
CLIENT_KILL_SECS=5             # after which a client that ignores SIGTERM is killed

# usertp_backend: set BK PGHOST PGPORT BUSER BPASS BDB. Returns 2 with a message
# when the values cannot name a server.
usertp_backend(){
  BK="${BK:-pg}"
  case "$BK" in
    pg)
      PGHOST="${PG_BACKEND_HOST:-127.0.0.1}"
      PGPORT="${PG_BACKEND_PORT:-25433}"
      BUSER="${PG_BACKEND_USER:-bench}"
      BPASS="${PG_BACKEND_PASSWORD:-benchpass}"
      BDB="${PG_BACKEND_DB:-benchdb}"
      ;;
    nano)
      PGHOST="${NANO_BACKEND_HOST:-127.0.0.1}"
      PGPORT="${NANO_BACKEND_PORT:-54320}"
      BUSER="${NANO_BACKEND_USER:-postgres}"
      BPASS="${NANO_BACKEND_PASSWORD:-}"
      BDB="${NANO_BACKEND_DB:-postgres}"
      ;;
    *) echo "FATAL: unknown BK=$BK (use pg or nano)" >&2; return 2 ;;
  esac
  if [ -n "${REGRESS_BACKEND:-}" ]; then
    IFS=: read -r PGHOST PGPORT BUSER BPASS BDB <<<"$REGRESS_BACKEND"
  elif [ "$BK" = nano ] && [ -z "$BPASS" ]; then
    echo "FATAL: BK=nano requires NANO_BACKEND_PASSWORD or REGRESS_BACKEND=host:port:user:password:db" >&2
    return 2
  fi
  [[ "$PGHOST" =~ ^[A-Za-z0-9._-]+$ ]] \
    || { echo "FATAL: backend host '$PGHOST' is not a host name or an IPv4 address" >&2; return 2; }
  [[ "$PGPORT" =~ ^[0-9]+$ ]] \
    || { echo "FATAL: backend port '$PGPORT' is not a number" >&2; return 2; }
  [[ "$CLIENT_TIMEOUT_SECS" =~ ^[1-9][0-9]*$ ]] \
    || { echo "FATAL: CLIENT_TIMEOUT_SECS must be a whole number of seconds, 1 or more" >&2; return 2; }
  [ -n "$BUSER" ] || { echo "FATAL: the backend user is empty" >&2; return 2; }
  [ -n "$BDB" ] || { echo "FATAL: the backend database is empty" >&2; return 2; }
}

# Run a client command in the client image. The password goes through the
# environment, so it is on no command line. `timeout` runs in the container: the
# client has to end there, not only the docker command that waits for it.
pg(){
  PGPASSWORD="$BPASS" docker run --rm --network host -e PGPASSWORD "$IMG" \
    timeout -k "$CLIENT_KILL_SECS" "$CLIENT_TIMEOUT_SECS" "$@"
}

# usertp_check_backend: ask the server what it is, and set BACKEND_VERSION and
# BACKEND_DURABILITY (synchronous_commit of a session with this run's PGOPTIONS
# on PostgreSQL, the server's durable_commit on Nano). Returns 2 with a message
# when nothing answers or when the server is not what BK says.
usertp_check_backend(){
  local show answer
  case "$BK" in nano) show="show durable_commit" ;; *) show="show synchronous_commit" ;; esac
  answer="$(PGPASSWORD="$BPASS" PGOPTIONS="${PGOPTIONS:-}" \
    docker run --rm --network host -e PGPASSWORD -e PGOPTIONS "$IMG" \
    timeout -k "$CLIENT_KILL_SECS" "$CLIENT_TIMEOUT_SECS" \
    psql -h "$PGHOST" -p "$PGPORT" -U "$BUSER" -d "$BDB" -qAt -c "select version()" -c "$show" 2>/dev/null)"
  BACKEND_VERSION="$(printf '%s\n' "$answer" | sed -n 1p)"
  BACKEND_DURABILITY="$(printf '%s\n' "$answer" | sed -n 2p)"
  BACKEND_DURABILITY="${BACKEND_DURABILITY:-unknown}"
  if [ -z "$BACKEND_VERSION" ]; then
    echo "FATAL: backend $PGHOST:$PGPORT (BK=$BK, db $BDB, user $BUSER) does not answer. The harness does not start a backend; see CLAUDE.md Resource Constraints." >&2
    return 2
  fi
  case "$BK:$BACKEND_VERSION" in
    nano:*"HeliosDB Nano"*) ;;
    nano:*)
      echo "FATAL: BK=nano, but $PGHOST:$PGPORT is no HeliosDB-Nano: $BACKEND_VERSION" >&2
      return 2 ;;
    pg:*HeliosDB*)
      echo "FATAL: BK=pg, but $PGHOST:$PGPORT is no PostgreSQL: $BACKEND_VERSION" >&2
      return 2 ;;
  esac
}
