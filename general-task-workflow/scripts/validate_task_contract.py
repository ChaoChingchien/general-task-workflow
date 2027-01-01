#!/usr/bin/env python3
"""Validate a general-task-workflow task contract using only the stdlib."""

import argparse
import json
import sys
from pathlib import Path


SIDE_EFFECT_KEYS = ("git_write", "network", "publish", "payment", "delete", "overwrite_user_data")
HIGH_IMPACT_SIDE_EFFECTS = ("publish", "payment", "delete", "overwrite_user_data")


def nonempty_string(value):
    return isinstance(value, str) and bool(value.strip())


def string_list(value):
    return isinstance(value, list) and all(nonempty_string(item) for item in value)


def validate(data):
    errors = []
    warnings = []
    if not isinstance(data, dict):
        return ["Root must be a JSON object."], warnings

    version = data.get("version", "1.0")
    if version != "1.0":
        errors.append("version: supported value is '1.0'.")

    if not nonempty_string(data.get("goal")):
        errors.append("goal: a non-empty string is required.")

    materials = data.get("materials")
    if not isinstance(materials, list):
        errors.append("materials: an array is required.")
    else:
        if not materials:
            warnings.append("materials: no materials are declared.")
        for index, item in enumerate(materials):
            label = "materials[{0}]".format(index)
            if nonempty_string(item):
                continue
            if not isinstance(item, dict):
                errors.append(label + ": use a path string or an object.")
                continue
            if not nonempty_string(item.get("path_or_uri")):
                errors.append(label + ".path_or_uri: a non-empty string is required.")
            if "required" in item and not isinstance(item["required"], bool):
                errors.append(label + ".required: must be a boolean.")

    if not isinstance(data.get("scope"), dict):
        errors.append("scope: an object is required.")

    deliverable = data.get("deliverable")
    if not isinstance(deliverable, dict):
        errors.append("deliverable: an object is required.")
    else:
        if not nonempty_string(deliverable.get("artifact")):
            errors.append("deliverable.artifact: a non-empty string is required.")
        if "format" in deliverable and not nonempty_string(deliverable["format"]):
            errors.append("deliverable.format: must be a non-empty string when present.")
        if "required" in deliverable and not isinstance(deliverable["required"], bool):
            errors.append("deliverable.required: must be a boolean.")

    acceptance = data.get("acceptance")
    if not isinstance(acceptance, list) or not acceptance:
        errors.append("acceptance: a non-empty array is required.")
    elif not string_list(acceptance):
        errors.append("acceptance: every item must be a non-empty string.")

    for field in ("exclusions", "constraints", "assumptions", "pending_questions"):
        value = data.get(field)
        if not isinstance(value, list):
            errors.append(field + ": an array is required.")
        elif not string_list(value):
            errors.append(field + ": every item must be a non-empty string.")

    if not isinstance(data.get("available_capabilities"), list):
        errors.append("available_capabilities: an array is required.")
    elif not data["available_capabilities"]:
        warnings.append("available_capabilities: no capabilities are declared.")

    if data.get("risk_level") not in ("low", "medium", "high"):
        errors.append("risk_level: must be one of low, medium, high.")

    if "side_effects" in data:
        side_effects = data["side_effects"]
        if not isinstance(side_effects, dict):
            errors.append("side_effects: an object is required when present.")
            side_effects = {}
        else:
            for key, flag in side_effects.items():
                if key in SIDE_EFFECT_KEYS:
                    if not isinstance(flag, bool):
                        errors.append("side_effects." + key + ": must be a boolean.")
                else:
                    warnings.append("side_effects: unknown key " + str(key) + ".")
    else:
        side_effects = {}

    if "approval_required" in data:
        if not isinstance(data["approval_required"], bool):
            errors.append("approval_required: must be a boolean when present.")
        elif data["approval_required"] is False and any(side_effects.get(key) is True for key in HIGH_IMPACT_SIDE_EFFECTS):
            warnings.append("approval_required: high-impact side effects are enabled while approval_required is false.")

    if "idempotency_key" in data and data["idempotency_key"] is not None and not nonempty_string(data["idempotency_key"]):
        errors.append("idempotency_key: must be a non-empty string or null when present.")

    return errors, warnings


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog="Exit codes: 0 = valid, 1 = validation errors, 2 = unable to read input.")
    parser.add_argument("contract", type=Path, help="Path to task-contract JSON")
    parser.add_argument("--json", action="store_true", help="Emit a JSON report")
    args = parser.parse_args()
    try:
        with args.contract.open("r", encoding="utf-8-sig") as handle:
            data = json.load(handle)
        errors, warnings = validate(data)
        failure = None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        errors, warnings = [], []
        failure = "Unable to read contract: {0}".format(exc)

    report = {
        "file": str(args.contract),
        "valid": failure is None and not errors,
        "errors": errors,
        "warnings": warnings,
    }
    if failure:
        report["errors"] = [failure]
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print("valid: " + str(report["valid"]).lower())
        for item in report["errors"]:
            print("ERROR: " + item)
        for item in warnings:
            print("WARNING: " + item)
    return 2 if failure else (1 if errors else 0)


if __name__ == "__main__":
    sys.exit(main())
