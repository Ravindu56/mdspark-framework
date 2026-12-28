#!/usr/bin/env python3
"""Checks the contract schemas and that their examples are accepted or refused as intended.

Needs the packages in bin/check-contracts-requirements.txt.
"""
import json
import sys
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from openapi_spec_validator import validate as validate_openapi

ROOT = Path(__file__).resolve().parent.parent / "mdspark-api" / "contracts"
FORMATS = FormatChecker()


def load(path):
    text = path.read_text(encoding="utf-8")
    return json.loads(text) if path.suffix == ".json" else yaml.safe_load(text)


def openapi_schema(document, name):
    """The named component as a stand-alone schema."""
    if name not in document["components"]["schemas"]:
        sys.exit(f"the OpenAPI file has no schema '{name}'")
    return {"$ref": f"#/components/schemas/{name}", "components": document["components"]}


def main():
    if "date-time" not in FORMATS.checkers:
        sys.exit("rfc3339-validator is missing, so times would not be checked")
    openapi = load(ROOT / "predictor/v1/openapi.yaml")
    validate_openapi(openapi)
    schemas = {}
    for name in ("job/v1/job", "metrics/v1/run-record"):
        schemas[name.split("/")[0]] = schema = load(ROOT / f"{name}.schema.json")
        Draft202012Validator.check_schema(schema)

    problems, count = [], 0
    for path in sorted(ROOT.glob("*/v*/examples/*/*")):
        contract = path.relative_to(ROOT).parts[0]
        # Predictor examples are named after their schema: Prediction-ok.json.
        schema = schemas.get(contract) or openapi_schema(openapi, path.stem.split("-")[0])
        errors = list(Draft202012Validator(schema, format_checker=FORMATS).iter_errors(load(path)))
        expected_valid = path.parent.name == "valid"
        count += 1
        if expected_valid != (not errors):
            details = "; ".join(f"{e.json_path}: {e.message}" for e in errors) or "was accepted"
            problems.append(f"{path.relative_to(ROOT)}: {details}")
        elif errors:
            print(f"refused as intended: {path.relative_to(ROOT)}: {errors[0].message[:90]}")
    if count == 0:
        problems.append("no examples found")
    if problems:
        sys.exit("\n".join(problems))
    print(f"{count} examples behave as intended")


if __name__ == "__main__":
    main()
