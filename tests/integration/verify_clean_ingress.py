"""Synthetic clean_ingress wire parity checker (T03/T10/T14 support).

Compare separately captured Kafka VALUE-only JSONL files to the existing fixture.
This does not verify actual Spark output, offsets, keys, headers or ingress counters.
Never use genuine data here. No broker connections or writes are performed.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def reject_constant(_value):
    raise ValueError("non-finite JSON number")


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


def parse_values(lines):
    values = []
    for number, line in enumerate(lines, 1):
        try:
            value = json.loads(line, object_pairs_hook=unique_object, parse_constant=reject_constant)
            values.append(canonical(value))
        except (ValueError, TypeError):
            raise ValueError(f"invalid JSON at line {number}") from None
    return Counter(values)


def matches(lines, expected):
    return parse_values(lines) == expected


def self_test(wire, expected):
    valid = [canonical(value) for value in wire]
    assert matches(valid, expected)
    assert matches(list(reversed(valid)), expected)
    assert not matches(valid[:-1], expected)
    assert not matches(valid + valid[:1], expected)
    assert not matches([valid[0].replace('"schema_version":1', '"schema_version":1.0')] + valid[1:], expected)
    assert not matches([valid[0].replace('"schema_version":1', '"schema_version":true')] + valid[1:], expected)
    try:
        matches([valid[0][:-1] + ',"schema_version":1}'] + valid[1:], expected)
    except ValueError:
        pass
    else:
        raise AssertionError("duplicate key was not rejected")
    print("PASS: 7 checker self-tests; no runtime data tested.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, default=Path(__file__).with_name("m02_integration_vectors.json"))
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("mode_a", nargs="?", type=Path)
    parser.add_argument("mode_b", nargs="?", type=Path)
    args = parser.parse_args()
    if args.self_test and (args.mode_a or args.mode_b):
        parser.error("use --self-test separately")
    if not args.self_test and not (args.mode_a and args.mode_b):
        parser.error("supply both synthetic Kafka value files, or --self-test")
    try:
        fixture = json.loads(args.fixture.read_text(encoding="utf-8"))["clean_ingress"]
        wire = fixture["expected_wire_values"]
        expected = Counter(map(canonical, wire))
        if args.self_test:
            self_test(wire, expected)
            return 0
        ok = True
        for name, path in (("Mode A", args.mode_a), ("Mode B", args.mode_b)):
            try:
                actual = parse_values(path.read_text(encoding="utf-8").splitlines())
                passed = actual == expected
                print(f"{name}: {'PASS' if passed else 'FAIL'}; expected={sum(expected.values())}, actual={sum(actual.values())}")
                if not passed:
                    print(f"  missing={sum((expected-actual).values())}, unexpected={sum((actual-expected).values())}")
                ok &= passed
            except (OSError, ValueError):
                print(f"{name}: FAIL; unreadable file or invalid JSON (content withheld)")
                ok = False
        print("Expected Spark rows (fixture only; compare actual output separately):")
        for row in fixture["expected_rows"]:
            print(f"  {row['language']}: count={row['count']}, posts={row['posts']}, share={row['share_percent']}%")
        print("Scope: synthetic Kafka values only; not full T03/T10/T14 acceptance.")
        return 0 if ok else 1
    except (OSError, ValueError, KeyError, TypeError):
        print("ERROR: unable to load reference fixture", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
