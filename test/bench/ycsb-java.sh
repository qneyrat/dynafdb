#!/bin/sh
# Control measurement with YCSB itself (Java, DynamoDB binding 0.17.0,
# AWS SDK for Java 1.10): downloads the binding (30 MB) into $OUT/ycsb,
# creates a hash-key-only table bench_ycsbj (the binding's HASH mode),
# loads RECORDS records then runs workload A for 30 s with THREADS
# threads against one api process. Needs java on the host.
#   RECORDS=100000 THREADS=32 test/bench/ycsb-java.sh
. "$(dirname "$0")/lib.sh"
RECORDS=${RECORDS:-100000} THREADS=${THREADS:-32} PODS=${PODS:-1}
v=0.17.0
y=$OUT/ycsb/ycsb-dynamodb-binding-$v
if [ ! -d "$y" ]; then
  mkdir -p "$OUT/ycsb"
  curl -fsSL -o "$OUT/ycsb/ycsb.tgz" "https://github.com/brianfrankcooper/YCSB/releases/download/$v/ycsb-dynamodb-binding-$v.tar.gz"
  tar xzf "$OUT/ycsb/ycsb.tgz" -C "$OUT/ycsb"
fi
cluster_start "$PODS"
ep=${ENDPOINTS%%,*}
curl -fsS -o /dev/null "$ep" -H 'Content-Type: application/x-amz-json-1.0' -H 'X-Amz-Target: DynamoDB_20120810.CreateTable' \
  -d '{"TableName":"bench_ycsbj","BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}'
printf 'accessKey=x\nsecretKey=x\n' >"$OUT/ycsb/creds.properties"
cat >"$OUT/ycsb/dynafdb.properties" <<P
dynamodb.awsCredentialsFile=$OUT/ycsb/creds.properties
dynamodb.endpoint=$ep
dynamodb.primaryKey=id
dynamodb.primaryKeyType=HASH
dynamodb.connectMax=$((THREADS + 8))
table=bench_ycsbj
recordcount=$RECORDS
operationcount=100000000
maxexecutiontime=30
requestdistribution=zipfian
P
cd "$y"
sh bin/ycsb.sh load dynamodb -P workloads/workloada -P "$OUT/ycsb/dynafdb.properties" -threads "$THREADS" -s >"$OUT/ycsb-load.txt" 2>"$OUT/ycsb-load.err" || tail "$OUT/ycsb-load.err"
grep -E "OVERALL|INSERT\], (Operations|AverageLatency|99thPercentile)|Return=" "$OUT/ycsb-load.txt"
sh bin/ycsb.sh run dynamodb -P workloads/workloada -P "$OUT/ycsb/dynafdb.properties" -threads "$THREADS" >"$OUT/ycsb-run.txt" 2>"$OUT/ycsb-run.err" || tail "$OUT/ycsb-run.err"
grep -E "OVERALL|(READ|UPDATE)\], (Operations|AverageLatency|95thPercentile|99thPercentile)|Return=" "$OUT/ycsb-run.txt"
curl -fsS -o /dev/null "$ep" -H 'Content-Type: application/x-amz-json-1.0' -H 'X-Amz-Target: DynamoDB_20120810.DeleteTable' -d '{"TableName":"bench_ycsbj"}'
cluster_stop
