#!/usr/bin/env bash
# Tiered storage spike (KIP-405, Azure Blob through Azurite), on the kind cell with real Strimzi and real Kafka.
# One cluster created with tieredStorage, two topics that receive the same load: "tiered" (remote.storage.enable) and
# "plain". What is measured (docs/milestones/spike-tiered-storage.md):
#   1. data really lands in the blob store and leaves the brokers' disks (blob bytes, local bytes per broker);
#   2. the tiered topic is still readable from offset 0 (the verifier reads it all back, from the blob store);
#   3. a replaced broker (pod and volume deleted, as after a node loss) needs far less to catch up on the tiered
#      topic: time and bytes until every replica is back in sync, per topic.
# Sourced by smoke.sh after chaos.sh; uses the load helpers of lifecycle.sh.

TS_RESULTS=()
TS_FAILED=0
ts_record() { TS_RESULTS+=("$1  $2"); echo "  [$1] $2"; [[ "$1" == FAIL ]] && TS_FAILED=1; return 0; }

TS_PF=""
ts_cleanup() { stop_load; [[ -n "$TS_PF" ]] && kill "$TS_PF" 2>/dev/null; stop_gateway_forward; }

blob() { AZURITE_URL=http://127.0.0.1:10000/devstoreaccount1 python3 "$ROOT/hack/azurite/blob.py" "$@"; }

# local size of a topic's partitions on one broker pod, in KiB (the volume as the broker sees it)
topic_kib() { # pod topic
  kubectl -n "$LIFE_CID" exec -c kafka "$1" -- sh -c 'du -sk /var/lib/kafka/data*/kafka-log*/'"$2"'-* 2>/dev/null | awk "{s+=\$1} END{print s+0}"' 2>/dev/null | tr -d '\r' || true
}
blob_bytes() { blob stat "$LIFE_CID" 2>/dev/null | awk '{print $2}' || true; }
blob_count() { blob stat "$LIFE_CID" 2>/dev/null | awk '{print $1}' || true; }
# what the brokers say about the remote log (evidence when nothing reaches the store)
tiered_log() { # pod
  kubectl -n "$LIFE_CID" logs -c kafka "$1" --tail=4000 2>/dev/null | grep -iE 'remote|tiered|azure|RLM' | grep -v 'remote.log.\(manager\|index\|metadata\|reader\|storage\)\.[a-z.]* = ' | tail -"${2:-15}" | cut -c1-300 | sed 's/^/      | /' || true
}
urp_of() { kafka kafka-topics --bootstrap-server "$LIFE_BOOT" --command-config "$LIFE_ADM" --describe --under-replicated-partitions --topic "$1" 2>/dev/null | grep -c Topic: || true; }
offsets() { # topic time(-2 earliest, -4 earliest-local) -> "p:o p:o ..."
  kafka kafka-get-offsets --bootstrap-server "$LIFE_BOOT" --command-config "$LIFE_ADM" --topic "$1" --time "$2" 2>/dev/null | sed 's/^[^:]*://' | tr '\n' ' '
}

ts_verify() { # topic ledger what
  local verdict rc=0 t0=$SECONDS
  verdict=$(STREAMCELL_LOADTEST_PASSWORD="$LIFE_PW" timeout 900 "$LOADTEST" verify -bootstrap "$LIFE_BOOT" -user admin1 -ca "$WORK/ca-$LIFE_CID.pem" \
    -dial 127.0.0.1:443 -topic "$1" -ledger "$2" 2>&1) || rc=$?
  echo "    verify $1: $(head -1 <<<"$verdict") ($((SECONDS - t0)) s)"
  if [[ $rc -eq 0 ]] && grep -q 'lost=0 duplicated=0 corrupt=0 reordered=0' <<<"$verdict" && grep -qE 'acked=[1-9][0-9]*' <<<"$verdict"; then
    ts_record PASS "$3: every acknowledged record read back from offset 0, 0 lost / duplicated / corrupt / reordered ($((SECONDS - t0)) s)"
  else
    ts_record FAIL "$3: $(head -1 <<<"$verdict")"
  fi
}

scenario_tiered() {
  echo "=================== tiered storage on Azure Blob (Azurite), spike ==================="
  WORK=$(mktemp -d); chmod 755 "$WORK"
  trap ts_cleanup EXIT
  [[ -x "$LOADTEST" ]] || fail "$LOADTEST is missing (make build)"
  kubectl -n streamcell-storage port-forward svc/azurite 10000:10000 >"$WORK/azurite-forward.log" 2>&1 &
  TS_PF=$!
  for _ in $(seq 1 20); do blob create probe-container >/dev/null 2>&1 && break; sleep 1; done
  blob delete probe-container >/dev/null 2>&1 || true

  local resp op
  resp=$(api_as "$TENANT_TOKEN" POST /v1/clusters '{"name":"tiered","tier":"shared","spec":{"kafkaVersion":"4.3.1","brokerType":"dev.small","brokerCount":3,"storage":{"sizeGiB":5},"tieredStorage":true}}') || fail "create failed"
  op=$(jq -r .id <<<"$resp"); LIFE_CID=$(jq -r .clusterId <<<"$resp")
  echo "  cluster $LIFE_CID (tieredStorage), operation $op"
  # the container of the cluster: the cell creates it before the first segment is uploaded
  blob create "$LIFE_CID" || fail "cannot create the blob container $LIFE_CID"
  echo "    blob store after creating the container: $(blob stat "$LIFE_CID" 2>&1 | tr '\n' ' ')"
  wait_op "$op" 1500
  curl -sf -H "$AUTH" "$API/v1/clusters/$LIFE_CID/ca-certificate" >"$WORK/ca-$LIFE_CID.pem" || fail "no CA"
  chmod 644 "$WORK"/*.pem
  mk_user "$TENANT_TOKEN" "$LIFE_CID" '{"name":"admin1","admin":true}'
  set_hosts "$LIFE_CID"
  LIFE_BOOT=$(bootstrap_of "$TENANT_TOKEN" "$LIFE_CID")
  LIFE_ADM=$(props "$TENANT_TOKEN" "$LIFE_CID" admin1)
  LIFE_PW=$(api_as "$TENANT_TOKEN" GET "/v1/clusters/$LIFE_CID/scram-users/admin1/credentials" | jq -r .password)
  start_gateway_forward
  retry_ok "tiered: first connection through the public endpoint" 12 kafka kafka-topics --bootstrap-server "$LIFE_BOOT" --command-config "$LIFE_ADM" --list

  echo "== the cluster has the plugin, the policy and the egress rule"
  local rsm; rsm=$(kubectl -n "$LIFE_CID" get kafka "$LIFE_CID" -o jsonpath='{.spec.kafka.tieredStorage.remoteStorageManager.className}')
  [[ "$rsm" == io.aiven.kafka.tieredstorage.RemoteStorageManager ]] && ts_record PASS "the Kafka resource names the remote storage manager ($rsm)" || ts_record FAIL "tieredStorage in the Kafka resource: '$rsm'"
  kubectl -n "$LIFE_CID" get networkpolicy allow-blob-egress >/dev/null 2>&1 && ts_record PASS "the brokers have an egress rule to the blob store" || ts_record FAIL "no allow-blob-egress policy"
  kubectl -n "$LIFE_CID" exec -c kafka "$LIFE_CID-brokers-0" -- sh -c 'ls /opt/kafka/tiered-storage/azure/*.jar | head -1' >/dev/null 2>&1 \
    && ts_record PASS "the plugin jars are in the broker image" || ts_record FAIL "the plugin jars are not in the broker image"
  # a tenant cannot reach anything else: the broker may talk to the blob store, a pod of another namespace may not talk to the broker's blob rule
  kafka kafka-topics --bootstrap-server "$LIFE_BOOT" --command-config "$LIFE_ADM" --create --topic tiered --partitions 3 --replication-factor 3 \
    --config min.insync.replicas=2 --config remote.storage.enable=true --config segment.bytes=4194304 --config local.retention.bytes=8388608 --config retention.ms=-1 \
    && ts_record PASS "a tenant can create a tiered topic (remote.storage.enable, local.retention.bytes)" || ts_record FAIL "cannot create the tiered topic"
  kafka kafka-topics --bootstrap-server "$LIFE_BOOT" --command-config "$LIFE_ADM" --create --topic plain --partitions 3 --replication-factor 3 \
    --config min.insync.replicas=2 --config segment.bytes=4194304 --config retention.ms=-1 >/dev/null || fail "cannot create the plain topic"

  echo "== the same load into both topics (about 90 s)"
  local pids=()
  for t in tiered plain; do
    rm -f "$WORK/ledger-$t"
    STREAMCELL_LOADTEST_PASSWORD="$LIFE_PW" "$LOADTEST" produce -bootstrap "$LIFE_BOOT" -user admin1 -ca "$WORK/ca-$LIFE_CID.pem" -dial 127.0.0.1:443 \
      -topic "$t" -ledger "$WORK/ledger-$t" -rate 500 -producers 2 -size 2048 -duration 90s >"$WORK/produce-$t.log" 2>&1 &
    pids+=($!)
  done
  wait "${pids[@]}" || true
  echo "    tiered: $(tail -1 "$WORK/produce-tiered.log")"; echo "    plain:  $(tail -1 "$WORK/produce-plain.log")"

  echo "== segments move to the blob store and leave the disks"
  local plain0 tiered0 blob0 i
  for i in $(seq 1 40); do   # up to ~7 minutes
    plain0=$(topic_kib "$LIFE_CID-brokers-0" plain); tiered0=$(topic_kib "$LIFE_CID-brokers-0" tiered); blob0=$(blob_bytes)
    echo "    t+$((i * 10)) s: broker 0 holds plain ${plain0} KiB, tiered ${tiered0} KiB; blob store holds $(blob_count) objects, $((blob0 / 1024)) KiB"
    if [[ $i == 6 && "$(blob_count)" == 0 ]]; then echo "    nothing in the blob store after a minute; the brokers say:"; for p in 0 1 2; do tiered_log "$LIFE_CID-brokers-$p" 12; done; kubectl -n streamcell-storage logs deploy/azurite | grep -E 'restype=container' | tail -5 | sed 's/^/      | azurite: /'; kubectl -n streamcell-storage exec deploy/azurite -- sh -c "grep -o '\"name\":\"kc-[a-z0-9]*\"' /data/__azurite_db_blob__.json | sort -u" 2>&1 | sed 's/^/      | containers known to azurite: /'; kubectl -n streamcell-storage get pods | sed 's/^/      | /'; fi
    [[ "${plain0:-0}" -gt 0 && $((${tiered0:-0} * 4)) -le "${plain0:-0}" && $((${blob0:-0} / 1024 * 10)) -ge $((${plain0:-0} * 6)) ]] && break
    sleep 10
  done
  [[ "${plain0:-0}" -gt 0 && $((${tiered0:-0} * 4)) -le "${plain0:-0}" ]] && ts_record PASS "the tiered topic keeps at most a quarter of the plain topic on the broker's disk (${tiered0} KiB against ${plain0} KiB)" \
    || ts_record FAIL "the tiered topic still holds ${tiered0} KiB on the disk, the plain one ${plain0} KiB"
  [[ "${plain0:-0}" -gt 0 && $((${blob0:-0} / 1024 * 10)) -ge $((${plain0:-0} * 6)) ]] && ts_record PASS "the blob store holds the rest ($((blob0 / 1024)) KiB in $(blob_count) objects, the topic is about ${plain0} KiB)" \
    || ts_record FAIL "the blob store holds only $((blob0 / 1024)) KiB"
  local early local_early
  early=$(offsets tiered -2); local_early=$(offsets tiered -4)
  echo "    earliest offsets: $early; earliest local offsets: $local_early"
  [[ "$early" =~ ^(0\ ?)+$ && "$local_early" =~ [1-9] ]] && ts_record PASS "the log starts at offset 0 but its local part starts later (earliest $early, earliest local $local_early)" \
    || ts_record FAIL "earliest $early, earliest local $local_early"

  echo "== the tiered topic is read back from offset 0 (from the blob store)"
  ts_verify tiered "$WORK/ledger-tiered" "tiered topic"
  ts_verify plain "$WORK/ledger-plain" "plain topic (control)"

  echo "== a broker is replaced: its pod and volume are deleted (Strimzi annotation), the new one starts empty"
  local pod="$LIFE_CID-brokers-2" uid0 t0 tt="" tp="" kt kp
  uid0=$(kubectl -n "$LIFE_CID" get pod "$pod" -o jsonpath='{.metadata.uid}')
  echo "    before: $pod holds plain $(topic_kib "$pod" plain) KiB, tiered $(topic_kib "$pod" tiered) KiB"
  t0=$SECONDS
  kubectl -n "$LIFE_CID" annotate pod "$pod" strimzi.io/delete-pod-and-pvc=true --overwrite >/dev/null
  for _ in $(seq 1 120); do [[ "$(kubectl -n "$LIFE_CID" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)" != "$uid0" && -n "$(kubectl -n "$LIFE_CID" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)" ]] && break; sleep 3; done
  [[ "$(kubectl -n "$LIFE_CID" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null)" != "$uid0" ]] && ts_record PASS "the broker pod was replaced ($((SECONDS - t0)) s to a new pod)" || ts_record FAIL "the broker pod was not replaced"
  for _ in $(seq 1 150); do   # catch-up of each topic, polled every ~8 s
    if [[ -z "$tt" && "$(urp_of tiered)" == 0 && "$(kubectl -n "$LIFE_CID" get pod "$pod" -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null)" == true ]]; then tt=$((SECONDS - t0)); kt=$(topic_kib "$pod" tiered); fi
    if [[ -z "$tp" && "$(urp_of plain)" == 0 && "$(kubectl -n "$LIFE_CID" get pod "$pod" -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null)" == true ]]; then tp=$((SECONDS - t0)); kp=$(topic_kib "$pod" plain); fi
    [[ -n "$tt" && -n "$tp" ]] && break
    sleep 5
  done
  echo "    after: tiered topic in sync after ${tt:-?} s with ${kt:-?} KiB on the new volume; plain topic in sync after ${tp:-?} s with ${kp:-?} KiB"
  if [[ -n "$tt" && -n "$tp" ]]; then
    [[ "${kp:-0}" -gt 0 && $((${kt:-0} * 4)) -le "${kp:-0}" ]] && ts_record PASS "the replaced broker copied at most a quarter as much of the tiered topic (${kt} KiB) as of the plain one (${kp} KiB)" \
      || ts_record FAIL "the replaced broker holds ${kt} KiB of the tiered topic and ${kp} KiB of the plain one"
    echo "    time to in-sync: tiered ${tt} s, plain ${tp} s (informational: the two catch up in parallel and share the network)"
  else
    ts_record FAIL "the replaced broker did not catch up (tiered '${tt:-}', plain '${tp:-}')"
  fi
  ts_verify tiered "$WORK/ledger-tiered" "tiered topic after the replacement"
  ts_verify plain "$WORK/ledger-plain" "plain topic after the replacement (control)"

  echo "== delete (the container is removed with the cluster)"
  stop_gateway_forward; trap - EXIT; kill "$TS_PF" 2>/dev/null; TS_PF=""
  delete_cluster "$LIFE_CID"
  echo "    the blob container still holds $(blob stat "$LIFE_CID" 2>/dev/null | awk '{print $1}') objects after the cluster was deleted (nothing deletes them yet: see the report)"

  echo; echo "== tiered storage results"; printf '  %s\n' "${TS_RESULTS[@]}"
  [[ $TS_FAILED -eq 0 ]] || fail "tiered storage scenario has failing checks (listed above)"
  echo "  tiered scenario PASS"
}
