#!/bin/sh
# Runs the CronJob in a Kubernetes of its own, a k3s in a container, and checks what becomes of it: when its machine goes away in the middle,
# when the database does, and when nobody has made the tables. Needs Docker, with about 2 GB of memory. At the end everything is removed but
# what Docker keeps of a build for the next one.
set -eu
cd "$(dirname "$0")/../../.."
name="${NAME:-batchwright-try}"
trap '{ docker rm -f -v "$name-k3s" "$name-pg" "$name-service"; docker rmi "$name-settle" "$name-service"; } >/dev/null 2>&1' EXIT
fail() { echo "WRONG: $*"; kubectl get pods; kubectl logs --tail=5 --prefix -l app=settle; exit 1; }
kubectl() { docker exec -i "$name-k3s" kubectl "$@"; }
sql() { docker exec -i "$name-pg" psql -qtAv ON_ERROR_STOP=1 -U postgres -c "$1"; }
address() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$name-$1"; }
# Waits for so many seconds until the command says yes.
until_() { seconds=$1; shift; while ! "$@" >/dev/null 2>&1; do seconds=$((seconds - 1)); [ $seconds -gt 0 ] || fail "$*"; sleep 1; done; }
start() { kubectl create job --from=cronjob/settle "$1" >/dev/null; }
codes() { kubectl get pods -l "job-name=$1" -o 'jsonpath={.items[*].status.containerStatuses[0].state.terminated.exitCode}'; }

jobs="--build-arg CARGO_BUILD_JOBS=${JOBS:-2}"
# shellcheck disable=SC2086
docker build -q $jobs -f examples/cronjob/Dockerfile -t "$name-settle" . >/dev/null
# shellcheck disable=SC2086
docker build -q $jobs -f examples/cronjob/Dockerfile --target service -t "$name-service" . >/dev/null
docker run -d --name "$name-pg" --memory 300m -e POSTGRES_PASSWORD=batch postgres:17-alpine >/dev/null
docker run -d --name "$name-service" --memory 64m "$name-service" >/dev/null
docker run -d --name "$name-k3s" --privileged --memory 1200m rancher/k3s:v1.37.4-k3s1 \
    server --disable traefik --disable metrics-server --disable servicelb >/dev/null
until_ 60 docker exec "$name-pg" pg_isready -h 127.0.0.1 -U postgres
until_ 90 kubectl wait --for=condition=Ready node --all --timeout=1s
until_ 30 kubectl get serviceaccount default

# What is only for this try: the image, two days of files, and who may do what in the database.
images() { docker exec -i "$name-k3s" ctr -n k8s.io images "$@" >/dev/null; }
docker save "$name-settle" | images import -
images tag "docker.io/library/$name-settle:latest" docker.io/library/settle:latest
days=$(sql "select (now() at time zone 'UTC')::date - back from unnest(array[2, 1]) as back")
docker exec "$name-k3s" mkdir /orders
for day in $days; do
    { echo id,customer,amount; seq 1 15000 | awk '{ print $1 ",C" $1 % 3000 "," $1 }'; } |
        docker exec -i "$name-k3s" sh -c "cat > /orders/orders-$day.csv"
done
sql "create role settle login password 'settle'"
database="$(address pg)/postgres?sslmode=disable"
kubectl create secret generic settle --from-literal="database-url=postgres://settle:settle@$database"
kubectl create secret generic settle-owner --from-literal="database-url=postgres://postgres:batch@$database"
kubectl apply -f - <<'YAML'
apiVersion: v1
kind: PersistentVolume
metadata: { name: orders }
spec: { capacity: { storage: 1Gi }, accessModes: [ReadOnlyMany], storageClassName: "", hostPath: { path: /orders } }
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: { name: orders }
spec: { accessModes: [ReadOnlyMany], storageClassName: "", resources: { requests: { storage: 1Gi } } }
YAML
kubectl apply -f - < examples/cronjob/k8s/cronjob.yaml
kubectl set env cronjob/settle "FIRST_DAY=$(echo "$days" | head -1)" "SERVICE=http://$(address service):8080/invoices" >/dev/null

echo "Without tables it ends with 78, and no other pod tries it again."
start early
until_ 60 kubectl wait --for=condition=failed job/early --timeout=1s
[ "$(codes early)" = 78 ] || fail "$(codes early)"

kubectl apply -f - < examples/cronjob/k8s/prepare.yaml
until_ 60 kubectl wait --for=condition=complete job/settle-prepare --timeout=1s

echo "Its machine goes away in the middle. That is no failure, and the next pod goes on."
start moved
sent() { [ "$(sql 'select count(receipt) from invoice')" -gt "$1" ]; }
until_ 60 sent 100
kubectl drain --all --ignore-daemonsets --delete-emptydir-data --force >/dev/null 2>&1 || true
sent 5999 && fail "that was too late"
kubectl uncordon "$(kubectl get nodes -o 'jsonpath={.items[0].metadata.name}')" >/dev/null
until_ 90 kubectl wait --for=condition=complete job/moved --timeout=1s
[ -z "$(kubectl get job moved -o 'jsonpath={.status.failed}')" ] || fail "it counts as a failure"
sent 5999 || fail "not every invoice has a receipt"

echo "The database goes away. The pods end with 75, until one finds it again."
docker pause "$name-pg" >/dev/null
start later
until_ 90 sh -c "docker exec $name-k3s kubectl get pods -l job-name=later | grep Error"
docker unpause "$name-pg" >/dev/null
until_ 120 kubectl wait --for=condition=complete job/later --timeout=1s
case "$(codes later)" in *75*) ;; *) fail "$(codes later)" ;; esac
echo "All is well."
