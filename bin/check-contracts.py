#!/usr/bin/env python3
"""Checks the contract schemas and that their examples are accepted or refused as intended.

With arguments, checks run records instead: check-contracts.py runs.jsonl...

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


def check_records(schema, files):
    validator = Draft202012Validator(schema, format_checker=FORMATS)
    count = 0
    for file in files:
        for number, line in enumerate(Path(file).read_text(encoding="utf-8").splitlines(), 1):
            errors = list(validator.iter_errors(json.loads(line)))
            if errors:
                sys.exit(f"{file}:{number}: {errors[0].json_path}: {errors[0].message}")
            count += 1
    if count == 0:
        sys.exit("no run records found")
    print(f"{count} run records are valid")


def main():
    if "date-time" not in FORMATS.checkers:
        sys.exit("rfc3339-validator is missing, so times would not be checked")
    openapi = load(ROOT / "predictor/v1/openapi.yaml")
    validate_openapi(openapi)
    schemas = {}
    for name in ("job/v1/job", "metrics/v1/run-record"):
        schemas[name.split("/")[0]] = schema = load(ROOT / f"{name}.schema.json")
        Draft202012Validator.check_schema(schema)

    if len(sys.argv) > 1:
        return check_records(schemas["metrics"], sys.argv[1:])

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
