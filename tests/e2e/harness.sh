#!/usr/bin/env bash
# Local test harness: PostgreSQL 16, Redis, Kafka (KRaft) and a bare Kubernetes control plane
# (etcd + kube-apiserver + kube-controller-manager, no kubelet) with this repo's guardrails applied.
#
#   tests/e2e/harness.sh start     start everything and write $H/env.sh
#   tests/e2e/harness.sh stop
#   source $H/env.sh && pytest tests/e2e
#
# Needs (override the defaults through the environment):
#   PG_BIN      PostgreSQL 16 bin dir             (default /usr/lib/postgresql/16/bin)
#   REDIS       redis-server binary               (default: redis-server on PATH)
#   KAFKA_TGZ   kafka_2.13-3.9.0.tgz, and Java 17+ on PATH
#   K8S_BIN     dir holding etcd, kube-apiserver, kube-controller-manager (v1.30+)
#   kubectl, openssl on PATH.  Run as root (PostgreSQL runs as the postgres user) or as a user that can run initdb.
# There is no kubelet: tests play the kubelet by patching pod status (tests/e2e/kubelet.py).
set -euo pipefail
H=${JOBSCHED_HARNESS_DIR:-/tmp/jobsched-harness}
PG_BIN=${PG_BIN:-/usr/lib/postgresql/16/bin}
REDIS=${REDIS:-redis-server}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
PGPORT=5433; REDISPORT=6390; KAFKAPORT=9092; APIPORT=6443
if [ "$(id -u)" = 0 ]; then PGDIR=/var/lib/postgresql/jobsched-harness; AS_PG=(su postgres -c); else PGDIR=$H/pg; AS_PG=(bash -c); fi

wait_port() { for _ in $(seq 1 ${3:-60}); do (exec 3<>/dev/tcp/127.0.0.1/$1) 2>/dev/null && return 0; sleep 1; done; echo "timeout waiting for $2 on :$1" >&2; return 1; }

start_pg() {
  mkdir -p "$PGDIR"; [ "$(id -u)" = 0 ] && chown postgres "$PGDIR"
  if [ ! -d "$PGDIR/data" ]; then "${AS_PG[@]}" "$PG_BIN/initdb -D $PGDIR/data -A trust -U postgres >/dev/null"; fi
  "${AS_PG[@]}" "$PG_BIN/pg_ctl -D $PGDIR/data -o '-p $PGPORT -k $PGDIR -c listen_addresses=127.0.0.1' -l $PGDIR/log -w start >/dev/null" || true
  wait_port $PGPORT postgres
  "${AS_PG[@]}" "psql -h 127.0.0.1 -p $PGPORT -U postgres -qc \"CREATE ROLE jobsched SUPERUSER LOGIN\"" 2>/dev/null || true
  "${AS_PG[@]}" "psql -h 127.0.0.1 -p $PGPORT -U postgres -qc 'DROP DATABASE IF EXISTS jobsched WITH (FORCE)' -c 'CREATE DATABASE jobsched OWNER jobsched'"
}
start_redis() { mkdir -p "$H/redis"; "$REDIS" --port $REDISPORT --bind 127.0.0.1 --save "" --appendonly no --dir "$H/redis" --daemonize yes --logfile "$H/redis/log" >/dev/null; wait_port $REDISPORT redis; }
start_kafka() {
  local K=$H/kafka; mkdir -p "$K"
  [ -x "$K/bin/kafka-server-start.sh" ] || tar xzf "${KAFKA_TGZ:?set KAFKA_TGZ}" -C "$K" --strip-components=1
  cat > "$K/jobsched.properties" <<CFG
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:$KAFKAPORT,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:$KAFKAPORT
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$H/kafka-data
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
CFG
  rm -rf "$H/kafka-data"; "$K/bin/kafka-storage.sh" format -t "$("$K/bin/kafka-storage.sh" random-uuid)" -c "$K/jobsched.properties" >/dev/null
  KAFKA_HEAP_OPTS="-Xms256m -Xmx768m" "$K/bin/kafka-server-start.sh" -daemon "$K/jobsched.properties"
  wait_port $KAFKAPORT kafka 90
}
start_k8s() {
  local K=$H/k8s; mkdir -p "$K/pki"; cd "$K"
  if [ ! -f pki/ca.crt ]; then
    # Python 3.13 verifies strictly (RFC 5280): the CA needs basicConstraints + keyUsage, the server cert needs serverAuth.
    openssl req -x509 -newkey rsa:2048 -nodes -keyout pki/ca.key -out pki/ca.crt -days 7 -subj "/CN=jobsched-test-ca" \
        -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
    openssl req -newkey rsa:2048 -nodes -keyout pki/apiserver.key -out pki/apiserver.csr -subj "/CN=kube-apiserver" 2>/dev/null
    printf "subjectAltName=IP:127.0.0.1,IP:10.0.0.1,DNS:localhost,DNS:kubernetes.default.svc\nextendedKeyUsage=serverAuth\nkeyUsage=critical,digitalSignature,keyEncipherment\nbasicConstraints=CA:FALSE" > pki/ext.cnf
    openssl x509 -req -in pki/apiserver.csr -CA pki/ca.crt -CAkey pki/ca.key -CAcreateserial -out pki/apiserver.crt -days 7 -extfile pki/ext.cnf 2>/dev/null
    openssl genrsa -out pki/sa.key 2048 2>/dev/null; openssl rsa -in pki/sa.key -pubout -out pki/sa.pub 2>/dev/null
    echo "admintoken,admin,admin,system:masters" > pki/tokens.csv
  fi
  rm -rf etcd-data
  nohup "${K8S_BIN:?set K8S_BIN}/etcd" --data-dir etcd-data --listen-client-urls http://127.0.0.1:2379 --advertise-client-urls http://127.0.0.1:2379 \
        --listen-peer-urls http://127.0.0.1:2380 > etcd.log 2>&1 &
  wait_port 2379 etcd
  nohup "$K8S_BIN/kube-apiserver" --etcd-servers=http://127.0.0.1:2379 --secure-port=$APIPORT --bind-address=127.0.0.1 --advertise-address=127.0.0.1 \
        --tls-cert-file=pki/apiserver.crt --tls-private-key-file=pki/apiserver.key --client-ca-file=pki/ca.crt --token-auth-file=pki/tokens.csv \
        --authorization-mode=Node,RBAC --service-account-key-file=pki/sa.pub --service-account-signing-key-file=pki/sa.key \
        --service-account-issuer=https://kubernetes.default.svc --service-cluster-ip-range=10.0.0.0/24 \
        --enable-admission-plugins=NamespaceLifecycle,LimitRanger,ServiceAccount,ResourceQuota,ValidatingAdmissionPolicy,PodSecurity,Priority,DefaultTolerationSeconds \
        --admission-control-config-file="$ROOT/deploy/apiserver/admission-config.yaml" --enable-priority-and-fairness=true > apiserver.log 2>&1 &
  wait_port $APIPORT apiserver
  cat > kubeconfig-admin <<CFG
apiVersion: v1
kind: Config
clusters: [{name: t, cluster: {server: "https://127.0.0.1:$APIPORT", certificate-authority: $K/pki/ca.crt}}]
users: [{name: admin, user: {token: admintoken}}]
contexts: [{name: t, context: {cluster: t, user: admin}}]
current-context: t
CFG
  export KUBECONFIG=$K/kubeconfig-admin
  for _ in $(seq 1 60); do kubectl get --raw /readyz >/dev/null 2>&1 && break; sleep 1; done
  nohup "$K8S_BIN/kube-controller-manager" --kubeconfig="$K/kubeconfig-admin" --service-account-private-key-file=pki/sa.key --root-ca-file=pki/ca.crt \
        --use-service-account-credentials=false --controllers='*,-nodeipam,-nodelifecycle' --leader-elect=false > kcm.log 2>&1 &
  cd "$ROOT"
  kubectl apply --server-side -f deploy/cluster/priorityclasses.yaml -f deploy/cluster/apf.yaml -f deploy/cluster/admission-policies.yaml >/dev/null
  kubectl apply --server-side -f deploy/control-plane/ >/dev/null
  kubectl apply --server-side -k deploy/tenants/tenant-acme/ >/dev/null 2>&1 || kubectl apply --server-side -k deploy/tenants/tenant-acme/ 2>&1 | grep -v "no matches for kind" || true
  for sa in submitter watcher; do
    cat > "$H/kubeconfig-$sa" <<CFG
apiVersion: v1
kind: Config
clusters: [{name: t, cluster: {server: "https://127.0.0.1:$APIPORT", certificate-authority: $K/pki/ca.crt}}]
users: [{name: $sa, user: {token: "$(kubectl -n jobsched-system create token jobsched-$sa --duration 24h)"}}]
contexts: [{name: t, context: {cluster: t, user: $sa}}]
current-context: t
CFG
  done
}
case "${1:-}" in
  start)
    mkdir -p "$H"; start_pg; start_redis; start_kafka; start_k8s
    cat > "$H/env.sh" <<ENV
export JOBSCHED_DATABASE_URL=postgresql://jobsched@127.0.0.1:$PGPORT/jobsched
export JOBSCHED_REDIS_URL=redis://127.0.0.1:$REDISPORT/0
export JOBSCHED_KAFKA_BOOTSTRAP=127.0.0.1:$KAFKAPORT
export JOBSCHED_TEST_KUBECONFIG_ADMIN=$H/k8s/kubeconfig-admin
export JOBSCHED_TEST_KUBECONFIG_SUBMITTER=$H/kubeconfig-submitter
export JOBSCHED_TEST_KUBECONFIG_WATCHER=$H/kubeconfig-watcher
ENV
    echo "harness up; source $H/env.sh" ;;
  stop)
    pkill -f "[k]ube-controller-manager" || true; pkill -f "[k]ube-apiserver" || true; pkill -f "[b]in/etcd" || true
    pkill -f "[k]afka.Kafka" || true; "$REDIS"-cli -p $REDISPORT shutdown nosave 2>/dev/null || redis-cli -p $REDISPORT shutdown nosave 2>/dev/null || true
    "${AS_PG[@]}" "$PG_BIN/pg_ctl -D $PGDIR/data stop -m fast >/dev/null" 2>/dev/null || true; echo stopped ;;
  *) echo "usage: $0 start|stop" >&2; exit 2 ;;
esac
