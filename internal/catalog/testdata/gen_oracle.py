#!/usr/bin/env python3
"""Records DynamoDB Local's answers to control plane requests.

Run against DynamoDB Local (http://localhost:8001):
    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/catalog/testdata/gen_oracle.py
It rewrites oracle_create.json (independent CreateTable requests) and
oracle_update.json (a sequence of UpdateTable/DeleteTable/ListTables
requests on one table), replayed by catalog_oracle_test.go.
"""
import copy, json, os, requests

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))

def call(op, body):
    h = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810." + op,
         "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"}
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()

def record(name, op, body, st, j):
    rec = {"name": name, "op": op, "request": body, "status": st}
    if st != 200:
        rec["type"] = j["__type"].split("#")[-1]
        rec["message"] = j.get("Message", j.get("message", ""))
    else:
        rec["response"] = j
    return rec

AD=[{"AttributeName":"pk","AttributeType":"S"}]
KS=[{"AttributeName":"pk","KeyType":"HASH"}]
PT={"ReadCapacityUnits":1,"WriteCapacityUnits":1}
def base1(**kw):
    b={"TableName":"probe_t1","AttributeDefinitions":copy.deepcopy(AD),"KeySchema":copy.deepcopy(KS),"BillingMode":"PAY_PER_REQUEST"}
    for k,v in kw.items():
        if v is None: b.pop(k,None)
        else: b[k]=v
    return b
AD2=[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}]
KS2=[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]
AD2=[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}]
KS2=[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]
def base2(**kw):
    b={"TableName":"probe_t2","AttributeDefinitions":copy.deepcopy(AD2)+[{"AttributeName":"a","AttributeType":"S"},{"AttributeName":"b","AttributeType":"N"}],"KeySchema":copy.deepcopy(KS2),"BillingMode":"PAY_PER_REQUEST"}
    for k,v in kw.items():
        if v is None: b.pop(k,None)
        else: b[k]=v
    return b
def lsi(name="lsi1", rk="a", proj={"ProjectionType":"ALL"}, hk="pk"):
    d={"IndexName":name,"KeySchema":[{"AttributeName":hk,"KeyType":"HASH"},{"AttributeName":rk,"KeyType":"RANGE"}]}
    if proj is not None: d["Projection"]=proj
    return d
def gsi(name="gsi1", hk="a", rk="b", proj={"ProjectionType":"ALL"}, pt=None):
    ks=[{"AttributeName":hk,"KeyType":"HASH"}]
    if rk: ks.append({"AttributeName":rk,"KeyType":"RANGE"})
    d={"IndexName":name,"KeySchema":ks}
    if proj is not None: d["Projection"]=proj
    if pt: d["ProvisionedThroughput"]=pt
    return d

CREATE = {
 "noname": base1(TableName=None),
 "shortname": base1(TableName="ab"),
 "badchar": base1(TableName="ab$c"),
 "longname": base1(TableName="a"*256),
 "name255": base1(TableName="a"*255),
 "noAD": base1(AttributeDefinitions=None),
 "emptyAD": base1(AttributeDefinitions=[]),
 "noKS": base1(KeySchema=None),
 "emptyKS": base1(KeySchema=[]),
 "ks3": base1(KeySchema=KS2+[{"AttributeName":"x","KeyType":"RANGE"}], AttributeDefinitions=AD2+[{"AttributeName":"x","AttributeType":"S"}]),
 "ks_range_only": base1(KeySchema=[{"AttributeName":"pk","KeyType":"RANGE"}]),
 "ks_two_hash": base1(KeySchema=[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"HASH"}], AttributeDefinitions=AD2),
 "ks_range_first": base1(KeySchema=[{"AttributeName":"sk","KeyType":"RANGE"},{"AttributeName":"pk","KeyType":"HASH"}], AttributeDefinitions=AD2),
 "ks_same_attr": base1(KeySchema=[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"pk","KeyType":"RANGE"}]),
 "ks_missing_def": base1(KeySchema=KS2),
 "ad_unused": base1(AttributeDefinitions=AD2),
 "ad_dup": base1(AttributeDefinitions=AD+AD),
 "ad_badtype": base1(AttributeDefinitions=[{"AttributeName":"pk","AttributeType":"BOOL"}]),
 "ad_noname": base1(AttributeDefinitions=[{"AttributeType":"S"}]),
 "ad_notype": base1(AttributeDefinitions=[{"AttributeName":"pk"}]),
 "ks_noname": base1(KeySchema=[{"KeyType":"HASH"}]),
 "ks_notype": base1(KeySchema=[{"AttributeName":"pk"}]),
 "ks_badtype": base1(KeySchema=[{"AttributeName":"pk","KeyType":"FOO"}]),
 "ad_emptyname": base1(AttributeDefinitions=[{"AttributeName":"","AttributeType":"S"}], KeySchema=[{"AttributeName":"","KeyType":"HASH"}]),
 "prov_no_pt": base1(BillingMode="PROVISIONED"),
 "nobm_no_pt": base1(BillingMode=None),
 "ppr_with_pt": base1(ProvisionedThroughput=PT),
 "badbm": base1(BillingMode="FOO"),
 "pt_zero": base1(BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits":0,"WriteCapacityUnits":1}),
 "pt_zero_w": base1(BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits":1,"WriteCapacityUnits":0}),
 "pt_missing_r": base1(BillingMode="PROVISIONED", ProvisionedThroughput={"WriteCapacityUnits":1}),
 "pt_huge": base1(BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits":40001,"WriteCapacityUnits":1}),
 "pt_neg": base1(BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits":-1,"WriteCapacityUnits":1}),
 "stream_enabled_noview": base1(StreamSpecification={"StreamEnabled":True}),
 "stream_disabled_view": base1(StreamSpecification={"StreamEnabled":False,"StreamViewType":"KEYS_ONLY"}),
 "stream_noenabled": base1(StreamSpecification={"StreamViewType":"KEYS_ONLY"}),
 "stream_badview": base1(StreamSpecification={"StreamEnabled":True,"StreamViewType":"FOO"}),
 "stream_disabled": base1(StreamSpecification={"StreamEnabled":False}),
 "tags_empty_key": base1(Tags=[{"Key":"","Value":"v"}]),
 "tags_nokey": base1(Tags=[{"Value":"v"}]),
 "tags_novalue": base1(Tags=[{"Key":"k"}]),
 "sse": base1(SSESpecification={"Enabled":True}),
 "tableclass_bad": base1(TableClass="FOO"),
 "ad_type_lowercase": base1(AttributeDefinitions=[{"AttributeName":"pk","AttributeType":"s"}]),

 "ok_both": base2(LocalSecondaryIndexes=[lsi()], GlobalSecondaryIndexes=[gsi()]),
 "lsi_no_rangekey_table": base2(KeySchema=[{"AttributeName":"pk","KeyType":"HASH"}], AttributeDefinitions=[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"a","AttributeType":"S"}], LocalSecondaryIndexes=[lsi()]),
 "lsi_other_hash": base2(LocalSecondaryIndexes=[lsi(hk="b", rk="a")]),
 "lsi_no_range": base2(LocalSecondaryIndexes=[{"IndexName":"lsi1","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]),
 "lsi_noproj": base2(LocalSecondaryIndexes=[lsi(proj=None)]),
 "lsi_badname": base2(LocalSecondaryIndexes=[lsi(name="ab")]),
 "lsi_dupname": base2(LocalSecondaryIndexes=[lsi(), lsi(rk="b")]),
 "lsi_gsi_dupname": base2(LocalSecondaryIndexes=[lsi(name="xx1")], GlobalSecondaryIndexes=[gsi(name="xx1")]),
 "lsi_6": base2(LocalSecondaryIndexes=[lsi(name="lsi%d"%i, rk="a") for i in range(6)]),
 "lsi_empty": base2(LocalSecondaryIndexes=[]),
 "gsi_empty": base2(GlobalSecondaryIndexes=[]),
 "lsi_undefined_attr": base2(LocalSecondaryIndexes=[lsi(rk="zz")]),
 "gsi_undefined_attr": base2(GlobalSecondaryIndexes=[gsi(hk="zz")]),
 "gsi_noproj": base2(GlobalSecondaryIndexes=[gsi(proj=None)]),
 "gsi_proj_notype": base2(GlobalSecondaryIndexes=[gsi(proj={})]),
 "gsi_include_nonkey_missing": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE"})]),
 "gsi_all_with_nonkey": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"ALL","NonKeyAttributes":["x"]})]),
 "gsi_keysonly_with_nonkey": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"KEYS_ONLY","NonKeyAttributes":["x"]})]),
 "gsi_include_dup_nonkey": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["x","x"]})]),
 "gsi_include_key_in_nonkey": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["pk"]})]),
 "gsi_include_empty_nonkey": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":[]})]),
 "gsi_badprojtype": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"FOO"})]),
 "gsi_pt_in_ppr": base2(GlobalSecondaryIndexes=[gsi(pt={"ReadCapacityUnits":1,"WriteCapacityUnits":1})]),
 "gsi_no_pt_in_prov": base2(BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits":1,"WriteCapacityUnits":1}, GlobalSecondaryIndexes=[gsi()]),
 "gsi_21": base2(GlobalSecondaryIndexes=[gsi(name="gsi%02d"%i) for i in range(21)]),
 "gsi_hash_only_same_as_table": base2(GlobalSecondaryIndexes=[gsi(hk="pk", rk=None)]),
 "gsi_dup": base2(GlobalSecondaryIndexes=[gsi(), gsi()]),
 "gsi_noks": base2(GlobalSecondaryIndexes=[{"IndexName":"gsi1","Projection":{"ProjectionType":"ALL"}}]),
 "gsi_noname": base2(GlobalSecondaryIndexes=[{"KeySchema":[{"AttributeName":"a","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]),
 "gsi_range_only": base2(GlobalSecondaryIndexes=[{"IndexName":"gsi1","KeySchema":[{"AttributeName":"a","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]),
 "ad_extra_with_idx": base2(AttributeDefinitions=AD2+[{"AttributeName":"a","AttributeType":"S"},{"AttributeName":"b","AttributeType":"N"},{"AttributeName":"c","AttributeType":"S"}], GlobalSecondaryIndexes=[gsi()]),
 "nonkey_total_101": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["n%d"%i for i in range(101)]})]),
 "nonkey_total_100": base2(GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["n%d"%i for i in range(100)]})]),
 "lsi_include_and_gsi_include_sum_101": base2(LocalSecondaryIndexes=[lsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["n%d"%i for i in range(60)]})],GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["m%d"%i for i in range(41)]})]),
 "badname_and_noAD": base2(TableName="x", AttributeDefinitions=None),
 "noAD_noKS": base2(AttributeDefinitions=None, KeySchema=None),
 "lsi_same_range_as_table": base2(LocalSecondaryIndexes=[lsi(rk="sk")]),
 "hash_not_defined": base1(AttributeDefinitions=[{"AttributeName":"x","AttributeType":"S"}]),
 "range_not_defined": base1(KeySchema=KS2),
 "ks_name_empty_and_noAD": base1(KeySchema=[{"AttributeName":"","KeyType":"HASH"}], AttributeDefinitions=None),
 "badAD_and_badKS": base1(KeySchema=[{"AttributeName":"pk","KeyType":"RANGE"}], AttributeDefinitions=[{"AttributeName":"pk","AttributeType":"X"}]),
 "lsi_and_pt_missing": base2(BillingMode=None, LocalSecondaryIndexes=[lsi()], AttributeDefinitions=AD2+[{"AttributeName":"a","AttributeType":"S"}]),
 "stream_bad_and_pt_missing": base1(BillingMode=None, StreamSpecification={"StreamEnabled":True}),
 "ok_simple": base1(),
 "ok_provisioned": base1(BillingMode="PROVISIONED", ProvisionedThroughput={"ReadCapacityUnits":3,"WriteCapacityUnits":4}),
 "ok_stream": base1(StreamSpecification={"StreamEnabled":True,"StreamViewType":"NEW_AND_OLD_IMAGES"}),
 "ok_lsi_keysonly": base2(AttributeDefinitions=AD2+[{"AttributeName":"a","AttributeType":"S"}], LocalSecondaryIndexes=[lsi(proj={"ProjectionType":"KEYS_ONLY"})]),
 "ok_gsi_include": base2(AttributeDefinitions=AD2+[{"AttributeName":"a","AttributeType":"S"},{"AttributeName":"b","AttributeType":"N"}], GlobalSecondaryIndexes=[gsi(proj={"ProjectionType":"INCLUDE","NonKeyAttributes":["v","w"]})]),
 "ok_deletion_protection": base1(DeletionProtectionEnabled=True),
}

SKIP_REAL = {"badbm", "stream_badview", "tableclass_bad"}  # Local answers 500 or accepts garbage

def gen_create():
    recs = []
    for name, b in CREATE.items():
        if name in SKIP_REAL:
            continue
        b = copy.deepcopy(b)
        st, j = call("CreateTable", b)
        if st == 200:
            if b.get("DeletionProtectionEnabled"):
                call("UpdateTable", {"TableName": b["TableName"], "DeletionProtectionEnabled": False})
            call("DeleteTable", {"TableName": b["TableName"]})
        recs.append(record(name, "CreateTable", b, st, j))
    b = base1(TableName="probe_dup")
    call("CreateTable", b)
    st, j = call("CreateTable", b)
    recs.append(dict(record("exists", "CreateTable", b, st, j), setup=b))
    call("DeleteTable", {"TableName": "probe_dup"})
    return recs

T = "probe_ut"
def gen_update():
    call("DeleteTable", {"TableName": T})
    recs = []
    def op(name, o, body):
        st, j = call(o, body)
        recs.append(record(name, o, body, st, j))
    op("create", "CreateTable", {"TableName": T, "AttributeDefinitions": AD2, "KeySchema": KS2, "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}})
    U = lambda name, body: op(name, "UpdateTable", dict({"TableName": T}, **body))
    U("nochange", {})
    U("same_pt", {"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}})
    U("pt_zero", {"ProvisionedThroughput": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 5}})
    U("pt_huge", {"ProvisionedThroughput": {"ReadCapacityUnits": 40001, "WriteCapacityUnits": 5}})
    U("pt_missing_w", {"ProvisionedThroughput": {"ReadCapacityUnits": 4}})
    U("to_ppr", {"BillingMode": "PAY_PER_REQUEST"})
    U("to_prov_nopt", {"BillingMode": "PROVISIONED"})
    U("to_prov", {"BillingMode": "PROVISIONED", "ProvisionedThroughput": {"ReadCapacityUnits": 2, "WriteCapacityUnits": 3}})
    U("pt_change", {"ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 3}})
    U("stream_on", {"StreamSpecification": {"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"}})
    U("stream_on_again", {"StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}})
    U("stream_off_view", {"StreamSpecification": {"StreamEnabled": False, "StreamViewType": "KEYS_ONLY"}})
    U("stream_off", {"StreamSpecification": {"StreamEnabled": False}})
    U("stream_off_again", {"StreamSpecification": {"StreamEnabled": False}})
    U("stream_on_noview", {"StreamSpecification": {"StreamEnabled": True}})
    U("stream_null", {"StreamSpecification": {}})
    U("dp_on", {"DeletionProtectionEnabled": True})
    op("delete_protected", "DeleteTable", {"TableName": T})
    U("dp_off", {"DeletionProtectionEnabled": False})
    U("gsi_empty_list", {"GlobalSecondaryIndexUpdates": []})
    U("gsi_empty_update", {"GlobalSecondaryIndexUpdates": [{}]})
    U("gsi_update_missing", {"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "nope", "ProvisionedThroughput": {"ReadCapacityUnits": 2, "WriteCapacityUnits": 2}}}]})
    U("gsi_two_ops", {"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gsi1"}}, {"Delete": {"IndexName": "gsi1"}}]})
    U("gsi_create_noad", {"GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": "gsi1", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}, "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}}]})
    U("gsi_create_nopt", {"AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}], "GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": "gsi1", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}}}]})
    U("gsi_create", {"AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}], "GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": "gsi1", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}, "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}}]})
    U("gsi_create_dup", {"AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}], "GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": "gsi1", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}], "Projection": {"ProjectionType": "ALL"}, "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}}]})
    U("gsi_update_creating", {"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gsi1", "ProvisionedThroughput": {"ReadCapacityUnits": 2, "WriteCapacityUnits": 2}}}]})
    U("gsi_delete_creating", {"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gsi1"}}]})
    U("ad_only", {"AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}]})
    op("describe_missing", "DescribeTable", {"TableName": "nonexist1"})
    op("describe_badname", "DescribeTable", {"TableName": "x"})
    op("update_missing", "UpdateTable", {"TableName": "nonexist1", "BillingMode": "PAY_PER_REQUEST"})
    op("delete_missing", "DeleteTable", {"TableName": "nonexist1"})
    op("delete_badname", "DeleteTable", {"TableName": "ab"})
    op("list_limit0", "ListTables", {"Limit": 0})
    op("list_limit101", "ListTables", {"Limit": 101})
    op("list_badstart", "ListTables", {"ExclusiveStartTableName": "a"})
    op("delete", "DeleteTable", {"TableName": T})
    return recs

if __name__ == "__main__":
    with open(os.path.join(HERE, "oracle_create.json"), "w") as f:
        json.dump(gen_create(), f, indent=1, sort_keys=True)
    with open(os.path.join(HERE, "oracle_update.json"), "w") as f:
        json.dump(gen_update(), f, indent=1, sort_keys=True)
