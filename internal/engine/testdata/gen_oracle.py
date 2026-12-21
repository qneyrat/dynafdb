#!/usr/bin/env python3
"""Records DynamoDB Local's answers to a sequence of item operations.

    ~/Dev/perso/dynafdb-tools/.venv/bin/python internal/engine/testdata/gen_oracle.py

writes oracle_items.json, replayed in order by oracle_test.go on a table of
the same schema (pk S, sk N).
"""
import json, os, requests

URL = os.environ.get("DDB_LOCAL", "http://localhost:8001")
HERE = os.path.dirname(os.path.abspath(__file__))

def call(op, body):
    h = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "DynamoDB_20120810." + op,
         "Authorization": "AWS4-HMAC-SHA256 Credential=x/20261221/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=00"}
    r = requests.post(URL, data=json.dumps(body), headers=h)
    return r.status_code, r.json()

T = "probe_item"
SCHEMA = {"TableName": T, "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "N"}],
          "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}], "BillingMode": "PAY_PER_REQUEST"}
K = {"pk": {"S": "a"}, "sk": {"N": "1"}}
I = dict(K, v={"N": "5"}, s={"S": "x"})

def phase1():
    return [
 ("PutItem",{"TableName":T}),
 ("PutItem",{"TableName":T,"Item":{}}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnValues":"UPDATED_NEW"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnValues":"ALL_NEW"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnValues":"FOO"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnValues":"ALL_OLD","ReturnConsumedCapacity":"TOTAL"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnValues":"ALL_OLD","ReturnConsumedCapacity":"FOO"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnValuesOnConditionCheckFailure":"FOO"}),
 ("PutItem",{"TableName":T,"Item":I,"ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD"}),
 ("PutItem",{"TableName":T,"Item":I,"ConditionExpression":"attribute_not_exists(pk)"}),
 ("PutItem",{"TableName":T,"Item":I,"ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD","ReturnConsumedCapacity":"TOTAL"}),
 ("PutItem",{"TableName":T,"Item":I,"ConditionExpression":"v = :v","Expected":{"v":{"Value":{"N":"5"}}},"ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("PutItem",{"TableName":T,"Item":I,"Expected":{"v":{"Value":{"N":"5"}}},"ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("PutItem",{"TableName":T,"Item":I,"ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("PutItem",{"TableName":T,"Item":I,"ExpressionAttributeNames":{"#v":"v"}}),
 ("PutItem",{"TableName":T,"Item":I,"ConditionExpression":""}),
 ("PutItem",{"TableName":T,"Item":I,"Expected":{"v":{"Value":{"N":"5"}}}}),
 ("PutItem",{"TableName":T,"Item":I,"Expected":{"v":{"Value":{"N":"6"}}}}),
 ("PutItem",{"TableName":T,"Item":I,"Expected":{"zz":{"Exists":False}}}),
 ("PutItem",{"TableName":T,"Item":I,"Expected":{"v":{"ComparisonOperator":"GT","AttributeValueList":[{"N":"1"}]}}}),
 ("PutItem",{"TableName":T,"Item":I,"Expected":{"v":{"Exists":True}}}),
 ("PutItem",{"TableName":T,"Item":I,"ConditionalOperator":"OR"}),
 ("PutItem",{"TableName":T,"Item":dict(K, big={"S":"x"*409600})}),
 ("PutItem",{"TableName":T,"Item":{"pk":{"S":"a"}}}),
 ("PutItem",{"TableName":T,"Item":dict(K, pk={"N":"1"})}),
 ("GetItem",{"TableName":T}),
 ("GetItem",{"TableName":T,"Key":{"pk":{"S":"a"}}}),
 ("GetItem",{"TableName":T,"Key":dict(K, x={"S":"1"})}),
 ("GetItem",{"TableName":T,"Key":K,"ProjectionExpression":"v, s","AttributesToGet":["v"]}),
 ("GetItem",{"TableName":T,"Key":K,"AttributesToGet":["v"]}),
 ("GetItem",{"TableName":T,"Key":K,"AttributesToGet":[]}),
 ("GetItem",{"TableName":T,"Key":K,"AttributesToGet":["v","v"]}),
 ("GetItem",{"TableName":T,"Key":K,"ProjectionExpression":"#a","ExpressionAttributeNames":{"#a":"v","#b":"s"}}),
 ("GetItem",{"TableName":T,"Key":K,"ExpressionAttributeNames":{"#a":"v"}}),
 ("GetItem",{"TableName":T,"Key":K,"ReturnConsumedCapacity":"INDEXES","ConsistentRead":True}),
 ("GetItem",{"TableName":T,"Key":dict(K, sk={"N":"99"}),"ReturnConsumedCapacity":"TOTAL"}),
 ("DeleteItem",{"TableName":T,"Key":K,"ReturnValues":"ALL_NEW"}),
 ("DeleteItem",{"TableName":T,"Key":K,"ReturnValues":"UPDATED_OLD"}),
 ("UpdateItem",{"TableName":T,"Key":K,"ReturnValues":"FOO"}),
 ("UpdateItem",{"TableName":T,"Key":K,"UpdateExpression":"SET v = :v","AttributeUpdates":{"v":{"Action":"PUT","Value":{"N":"1"}}},"ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"v":{"Action":"ADD","Value":{"N":"1"}}},"ReturnValues":"UPDATED_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"pk":{"Action":"PUT","Value":{"S":"b"}}}}),
 ("UpdateItem",{"TableName":T,"Key":dict(K, sk={"N":"2"}),"ReturnValues":"ALL_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":dict(K, sk={"N":"3"}),"UpdateExpression":"SET v = :v","ConditionExpression":"attribute_exists(pk)","ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"UpdateExpression":"SET v = v + :v","ReturnValues":"UPDATED_OLD","ExpressionAttributeValues":{":v":{"N":"5"}},"ReturnConsumedCapacity":"TOTAL"}),
 ("UpdateItem",{"TableName":T,"Key":K,"UpdateExpression":"SET pk = :v","ExpressionAttributeValues":{":v":{"S":"5"}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"UpdateExpression":"REMOVE v","ReturnValues":"ALL_OLD"}),
 ("DeleteItem",{"TableName":T,"Key":dict(K, sk={"N":"77"}),"ReturnValues":"ALL_OLD","ReturnConsumedCapacity":"TOTAL"}),
 ("DeleteItem",{"TableName":T,"Key":K,"ReturnValues":"ALL_OLD","ConditionExpression":"v = :x","ExpressionAttributeValues":{":x":{"N":"0"}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD"}),
 ("DeleteItem",{"TableName":T,"Key":K,"ReturnValues":"ALL_OLD","ReturnConsumedCapacity":"TOTAL"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnItemCollectionMetrics":"SIZE"}),
 ("PutItem",{"TableName":T,"Item":I,"ReturnItemCollectionMetrics":"FOO"}),]

def phase2():
    return [
 ("PutItem",{"TableName":T,"Item":{"pk":{"S":"a"}},"ConditionExpression":"a ="}),
 ("PutItem",{"TableName":T,"Item":{"pk":{"S":"a"}},"ConditionExpression":"a = :v"}),
 ("PutItem",{"TableName":T,"ReturnValues":"FOO"}),
 ("PutItem",{"TableName":T,"ConditionExpression":"a ="}),
 ("PutItem",{"TableName":T,"Item":{"pk":{"S":"a"}},"ReturnValuesOnConditionCheckFailure":"FOO","ReturnValues":"FOO"}),
 ("PutItem",{"TableName":T,"Item":dict(K,big={"S":"x"*409600}),"ConditionExpression":"a ="}),
 ("PutItem",{"TableName":T,"Item":K,"ConditionExpression":"a = :v","Expected":{"v":{"Value":{"N":"5"}}}}),
 ("PutItem",{"TableName":T,"Item":K,"ExpressionAttributeValues":{":v":{"N":"5"}},"ExpressionAttributeNames":{"#v":"v"}}),
 ("PutItem",{"TableName":T,"Item":K,"ConditionExpression":"pk.x = :v","ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("PutItem",{"TableName":T,"Item":K,"ExpressionAttributeNames":{}}),
 ("GetItem",{"TableName":T,"Key":{"pk":{"S":"a"}},"ProjectionExpression":"a,"}),
 ("GetItem",{"TableName":T,"ProjectionExpression":"a,"}),
 ("GetItem",{"TableName":T,"Key":K,"ProjectionExpression":"pk.x"}),
 ("GetItem",{"TableName":T,"Key":K,"ConsistentRead":False,"ReturnConsumedCapacity":"TOTAL","ProjectionExpression":"zz"}),
 ("UpdateItem",{"TableName":T,"Key":K,"ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"ConditionExpression":"attribute_exists(pk)","ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"ExpressionAttributeNames":{"#a":"x"}}),
 ("UpdateItem",{"TableName":T,"Key":{"pk":{"S":"a"}},"UpdateExpression":"SET a ="}),
 ("UpdateItem",{"TableName":T,"UpdateExpression":"SET a = :v"}),
 ("UpdateItem",{"TableName":T,"Key":K,"UpdateExpression":"SET a = :v, b = :w","ExpressionAttributeValues":{":v":{"S":"x"*300000},":w":{"S":"x"*300000}}}),
 ("DeleteItem",{"TableName":T}),
 ("DeleteItem",{"TableName":T,"Key":K,"ExpressionAttributeValues":{":v":{"N":"5"}}}),
 ("DeleteItem",{"TableName":T,"Key":K,"ConditionExpression":"attribute_exists(pk)","Expected":{"v":{"Exists":False}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"UpdateExpression":"SET a = :v","ConditionExpression":"attribute_exists(pk)","Expected":{"v":{"Exists":False}},"AttributeUpdates":{"x":{"Action":"DELETE"}},"ExpressionAttributeValues":{":v":{"N":"5"}}}),]

I3 = dict(K, v={"N": "5"}, s={"S": "xyz"}, ss={"SS": ["a", "b"]}, l={"L": [{"S": "a"}]})
def E(e, **kw):
    return ("PutItem", dict({"TableName": T, "Item": I3, "Expected": e}, **kw))
def phase3():
    I = I3
    return [("PutItem", {"TableName": T, "Item": I3}), 
 E({"v":{"Exists":False,"Value":{"N":"5"}}}),
 E({"v":{"Exists":True,"Value":{"N":"5"}}}),
 E({"v":{"ComparisonOperator":"EQ"}}),
 E({"v":{"ComparisonOperator":"EQ","AttributeValueList":[{"N":"5"},{"N":"6"}]}}),
 E({"v":{"ComparisonOperator":"EQ","AttributeValueList":[{"N":"5"}],"Value":{"N":"5"}}}),
 E({"v":{"ComparisonOperator":"EQ","AttributeValueList":[{"N":"5"}],"Exists":True}}),
 E({"v":{"ComparisonOperator":"NULL","AttributeValueList":[{"N":"5"}]}}),
 E({"v":{"ComparisonOperator":"NOT_NULL"}}),
 E({"zz":{"ComparisonOperator":"NULL"}}),
 E({"v":{"ComparisonOperator":"BETWEEN","AttributeValueList":[{"N":"1"}]}}),
 E({"v":{"ComparisonOperator":"BETWEEN","AttributeValueList":[{"N":"1"},{"N":"9"}]}}),
 E({"v":{"ComparisonOperator":"BETWEEN","AttributeValueList":[{"N":"9"},{"N":"1"}]}}),
 E({"v":{"ComparisonOperator":"IN","AttributeValueList":[{"N":"1"},{"N":"5"}]}}),
 E({"v":{"ComparisonOperator":"IN","AttributeValueList":[]}}),
 E({"v":{"ComparisonOperator":"LT","AttributeValueList":[{"SS":["a"]}]}}),
 E({"v":{"ComparisonOperator":"BEGINS_WITH","AttributeValueList":[{"N":"5"}]}}),
 E({"s":{"ComparisonOperator":"BEGINS_WITH","AttributeValueList":[{"S":"xy"}]}}),
 E({"ss":{"ComparisonOperator":"CONTAINS","AttributeValueList":[{"S":"a"}]}}),
 E({"ss":{"ComparisonOperator":"NOT_CONTAINS","AttributeValueList":[{"S":"a"}]}}),
 E({"zz":{"ComparisonOperator":"NOT_CONTAINS","AttributeValueList":[{"S":"a"}]}}),
 E({"zz":{"ComparisonOperator":"NE","AttributeValueList":[{"S":"a"}]}}),
 E({"v":{"ComparisonOperator":"FOO","AttributeValueList":[{"S":"a"}]}}),
 E({"v":{"ComparisonOperator":"CONTAINS","AttributeValueList":[{"SS":["a"]}]}}),
 E({"v":{"Value":{"N":"5"}},"zz":{"Exists":False}}, ConditionalOperator="AND"),
 E({"v":{"Value":{"N":"6"}},"zz":{"Exists":False}}, ConditionalOperator="OR"),
 E({"v":{"Value":{"N":"6"}},"zz":{"Exists":False}}, ConditionalOperator="FOO"),
 E({}),
 E({"v":{}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"v":{"Action":"PUT"}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"v":{}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"v":{"Value":{"N":"7"}}},"ReturnValues":"ALL_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"v":{"Action":"DELETE"},"ss":{"Action":"DELETE","Value":{"SS":["a"]}}},"ReturnValues":"ALL_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"ss":{"Action":"DELETE","Value":{"S":"a"}}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"l":{"Action":"ADD","Value":{"L":[{"S":"b"}]}}},"ReturnValues":"UPDATED_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"s":{"Action":"ADD","Value":{"S":"b"}}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"n2":{"Action":"ADD","Value":{"N":"3"}},"s":{"Action":"ADD","Value":{"N":"1"}}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"x":{"Action":"FOO","Value":{"N":"3"}}}}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"x":{"Action":"PUT","Value":{"N":"3"}}},"Expected":{"x":{"Exists":False}},"ReturnValues":"ALL_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"x":{"Action":"PUT","Value":{"N":"3"}}},"Expected":{"x":{"Exists":False}},"ReturnValues":"ALL_NEW"}),
 ("UpdateItem",{"TableName":T,"Key":K,"AttributeUpdates":{"":{"Action":"PUT","Value":{"N":"3"}}}}),
 ("DeleteItem",{"TableName":T,"Key":K,"Expected":{"v":{"Value":{"N":"0"}}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD"}),
 ("GetItem",{"TableName":T,"Key":K,"AttributesToGet":["v","zz","pk"]}),]

def compact(v):
    """Long runs of one character become {"__repeat__": [char, count]}."""
    if isinstance(v, str) and len(v) > 1000 and v == v[0] * len(v):
        return {"__repeat__": [v[0], len(v)]}
    if isinstance(v, dict):
        return {k: compact(x) for k, x in v.items()}
    if isinstance(v, list):
        return [compact(x) for x in v]
    return v

if __name__ == "__main__":
    call("DeleteTable", {"TableName": T})
    call("CreateTable", SCHEMA)
    recs = []
    for i, (op, body) in enumerate(phase1() + phase2() + phase3()):
        st, j = call(op, body)
        rec = {"n": i, "op": op, "request": compact(body), "status": st}
        if st != 200:
            rec["type"] = j["__type"].split("#")[-1]
            rec["message"] = j.get("Message", j.get("message", ""))
            if "Item" in j:
                rec["item"] = j["Item"]
        else:
            rec["response"] = j
        recs.append(rec)
    call("DeleteTable", {"TableName": T})
    with open(os.path.join(HERE, "oracle_items.json"), "w") as f:
        json.dump(recs, f, indent=1, sort_keys=True)
