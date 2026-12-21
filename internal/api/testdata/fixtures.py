"""Builds the round-trip fixtures of package api from the botocore model.

For every operation of package api, writes testdata/roundtrip/<Target>.json:

    {"input": {...}, "output": {...}, "input_has_av": bool, "output_has_av": bool}

Every member of every reachable shape is filled (lists of one or two elements,
maps of one entry, enums cycling through their values), so a field missing from
the Go structs, or with the wrong JSON name or type, fails the Go test that
decodes these fixtures with DisallowUnknownFields and re-encodes them.

The botocore model is a second, independent source next to aws-sdk-go-v2
(testdata/sdk_fields.json). Request bodies are produced by botocore's own JSON
serializer after its parameter validation; response bodies are built from the
output shapes with the wire member names.

Run with the dynafdb-tools venv, from internal/api:

    ~/Dev/perso/dynafdb-tools/.venv/bin/python -I testdata/fixtures.py
"""

import base64
import datetime
import itertools
import json
import os
import sys

import botocore
import botocore.session
from botocore.serialize import create_serializer
from botocore.validate import validate_parameters

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "roundtrip")

OPS = {
    "DynamoDB_20120810": ("dynamodb", [
        "BatchExecuteStatement", "BatchGetItem", "BatchWriteItem", "CreateBackup", "CreateGlobalTable",
        "CreateTable", "DeleteBackup", "DeleteItem", "DeleteResourcePolicy", "DeleteTable", "DescribeBackup",
        "DescribeContinuousBackups", "DescribeContributorInsights", "DescribeEndpoints", "DescribeExport",
        "DescribeGlobalTable", "DescribeGlobalTableSettings", "DescribeImport",
        "DescribeKinesisStreamingDestination", "DescribeLimits", "DescribeTable",
        "DescribeTableReplicaAutoScaling", "DescribeTimeToLive", "DisableKinesisStreamingDestination",
        "EnableKinesisStreamingDestination", "ExecuteStatement", "ExecuteTransaction",
        "ExportTableToPointInTime", "GetItem", "GetResourcePolicy", "ImportTable", "ListBackups",
        "ListContributorInsights", "ListExports", "ListGlobalTables", "ListImports", "ListTables",
        "ListTagsOfResource", "PutItem", "PutResourcePolicy", "Query", "RestoreTableFromBackup",
        "RestoreTableToPointInTime", "Scan", "TagResource", "TransactGetItems", "TransactWriteItems",
        "UntagResource", "UpdateContinuousBackups", "UpdateContributorInsights", "UpdateGlobalTable",
        "UpdateGlobalTableSettings", "UpdateItem", "UpdateKinesisStreamingDestination", "UpdateTable",
        "UpdateTableReplicaAutoScaling", "UpdateTimeToLive",
    ]),
    "DynamoDBStreams_20120810": ("dynamodbstreams", [
        "DescribeStream", "GetRecords", "GetShardIterator", "ListStreams",
    ]),
}

EPOCH = 1797849348.257


class Gen:
    """Fills shapes. wire=True builds a response body (wire names, base64
    blobs, epoch numbers); wire=False builds botocore parameters."""

    def __init__(self, wire):
        self.wire = wire
        self.n = itertools.count(1)
        self.has_av = False

    def name(self, mname, mshape):
        if self.wire:
            return mshape.serialization.get("name", mname)
        return mname

    def blob(self, raw):
        return base64.b64encode(raw).decode() if self.wire else raw

    def av(self, depth, kind=None):
        self.has_av = True
        i = next(self.n)
        kinds = ["S", "N", "B", "SS", "NS", "BS", "BOOL", "NULL", "L", "M"]
        if kind is None:
            kind = kinds[i % len(kinds)]
            if depth > 2 and kind in ("L", "M"):
                kind = "S"
        if kind == "S":
            return {"S": "text-%d" % i}
        if kind == "N":
            return {"N": "%d.5" % i}
        if kind == "B":
            return {"B": self.blob(bytes([i % 256, 1, 2]))}
        if kind == "SS":
            return {"SS": ["a%d" % i, "b%d" % i]}
        if kind == "NS":
            return {"NS": [str(i), "-1E+3"]}
        if kind == "BS":
            return {"BS": [self.blob(b"\x00\x01"), self.blob(bytes([i % 256]))]}
        if kind == "BOOL":
            return {"BOOL": i % 2 == 0}
        if kind == "NULL":
            return {"NULL": True}
        if kind == "L":
            return {"L": [self.av(depth + 1, "S"), self.av(depth + 1, "N"), self.av(depth + 1, "BOOL")]}
        return {"M": {"inner": self.av(depth + 1, "S"), "deep": self.av(depth + 1, "L")}}

    def item(self):
        """An attribute map that uses every attribute value type."""
        return {
            "pk": self.av(0, "S"), "sk": self.av(0, "N"), "bin": self.av(0, "B"),
            "ss": self.av(0, "SS"), "ns": self.av(0, "NS"), "bs": self.av(0, "BS"),
            "flag": self.av(0, "BOOL"), "nothing": self.av(0, "NULL"),
            "list": self.av(0, "L"), "map": self.av(0, "M"),
        }

    def fill(self, shape, depth=0):
        t = shape.type_name
        if shape.name in ("AttributeValue",):
            return self.av(depth)
        if t == "map" and shape.value.name == "AttributeValue":
            return self.item()
        if t == "structure":
            return {self.name(m, s): self.fill(s, depth + 1) for m, s in shape.members.items()}
        if t == "list":
            count = max(2, shape.metadata.get("min", 0)) if shape.member.type_name in ("string", "map") else 1
            return [self.fill(shape.member, depth + 1) for _ in range(count)]
        if t == "map":
            return {"key%d" % next(self.n): self.fill(shape.value, depth + 1)}
        i = next(self.n)
        if t == "string":
            if shape.enum:
                return shape.enum[i % len(shape.enum)]
            s = "%s-%d" % (shape.name.lower(), i)
            lo = shape.metadata.get("min", 0)
            if len(s) < lo:
                s = s + "x" * (lo - len(s))
            return s
        if t in ("integer", "long"):
            lo = shape.metadata.get("min", 0)
            hi = shape.metadata.get("max")
            v = max(lo, i + (100000 if t == "long" else 0))
            if hi is not None:
                v = min(v, hi)
            return v
        if t == "double":
            return 1.5 + i
        if t == "float":
            return 0.25 + i
        if t == "boolean":
            return i % 2 == 0
        if t == "timestamp":
            v = EPOCH + i
            if self.wire:
                return round(v, 3)
            return datetime.datetime.fromtimestamp(round(v, 3), tz=datetime.timezone.utc)
        if t == "blob":
            return self.blob(b"blob-%d" % i)
        raise ValueError("unsupported shape type %s (%s)" % (t, shape.name))


def main():
    session = botocore.session.get_session()
    os.makedirs(OUT, exist_ok=True)
    for target, (svc, ops) in OPS.items():
        model = session.get_service_model(svc)
        missing = set(ops) - set(model.operation_names)
        if missing:
            sys.exit("botocore lacks %s" % sorted(missing))
        ser = create_serializer(model.metadata["protocol"])
        for op in ops:
            om = model.operation_model(op)
            gi = Gen(wire=False)
            params = gi.fill(om.input_shape) if om.input_shape is not None else {}
            report = validate_parameters
            report(params, om.input_shape)  # raises ParamValidationError
            req = ser.serialize_to_request(params, om)
            body = req["body"]
            inp = json.loads(body) if body else {}
            go = Gen(wire=True)
            out = go.fill(om.output_shape) if om.output_shape is not None else {}
            doc = {
                "botocore": botocore.__version__,
                "input": inp,
                "input_has_av": gi.has_av,
                "output": out,
                "output_has_av": go.has_av,
            }
            with open(os.path.join(OUT, "%s.%s.json" % (target, op)), "w") as f:
                json.dump(doc, f, indent=1, sort_keys=True)
                f.write("\n")
    print("ok")


if __name__ == "__main__":
    main()
