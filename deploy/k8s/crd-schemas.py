#!/usr/bin/env python3
"""Write the JSON schemas kubeconform needs from CustomResourceDefinitions:
<kind>_<version>.json, unknown fields refused.

    python3 deploy/k8s/crd-schemas.py <out-dir> <crd.yaml>...     (needs PyYAML)
"""
import json
import sys

import yaml


def strict(x):
    if isinstance(x, dict):
        if x.get("type") == "object" and "properties" in x and not x.get("x-kubernetes-preserve-unknown-fields"):
            x.setdefault("additionalProperties", False)
        if x.get("x-kubernetes-int-or-string"):
            x.pop("type", None)
            x.pop("anyOf", None)
            x["oneOf"] = [{"type": "string"}, {"type": "integer"}]
        for v in list(x.values()):
            strict(v)
    elif isinstance(x, list):
        for v in x:
            strict(v)


out = sys.argv[1]
for path in sys.argv[2:]:
    with open(path) as f:
        for crd in yaml.safe_load_all(f):
            for v in crd["spec"]["versions"]:
                schema = v["schema"]["openAPIV3Schema"]
                strict(schema)
                schema["properties"]["metadata"] = {"type": "object"}
                with open(f"{out}/{crd['spec']['names']['kind'].lower()}_{v['name']}.json", "w") as g:
                    json.dump(schema, g)
