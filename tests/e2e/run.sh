#!/usr/bin/env bash
# Runs the end-to-end tests against the afs:dev image.
# Usage: run.sh uring|epoll   (PYTEST names another pytest)
set -euo pipefail
cd "$(dirname "$0")/../.."

export AFS_ACCESS_KEY=afsadmin AFS_SECRET_KEY=afssecret123
export AFS_E2E_ENDPOINT=http://127.0.0.1:9000
files=(-f docker/compose.yaml)
case "${1:-}" in
  uring) backend=io_uring ;;
  epoll) backend=epoll files+=(-f tests/e2e/compose.epoll.yaml) ;;
  *) echo "usage: $0 uring|epoll" >&2; exit 2 ;;
esac
compose() { docker compose "${files[@]}" "$@"; }
finish() {
  status=$?
  [ $status = 0 ] || compose logs
  compose down -t 5
  exit $status
}
trap finish EXIT

compose up -d --no-build --wait --wait-timeout 60
compose logs | grep "backend=$backend\$"
"${PYTEST:-pytest}" -q tests/e2e

id=$(compose ps -q)
start=$(date +%s%N)
docker stop "$id" >/dev/null
took=$((($(date +%s%N) - start) / 1000000))
code=$(docker inspect -f '{{.State.ExitCode}}' "$id")
echo "stopped in ${took} ms with exit code $code"
[ "$code" = 0 ] && [ "$took" -lt 2000 ]
