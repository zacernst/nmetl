#!/usr/bin/env python3
"""Verify that a set of test files parse and report their test counts."""

import ast
import sys
from pathlib import Path

# Matches the idiom in scripts/check_import_cycles.py:28. This used to be a
# hardcoded "/home/zac/git/pycypher-nmetl", which was both one developer's
# machine and the repository's pre-split name, so the script could not run
# from any checkout -- every file it looked for was reported NOT FOUND.
REPO_ROOT = Path(__file__).resolve().parent.parent

#: Test files this script checks, relative to the repository root.
TEST_FILES = [
    "tests/test_star_core_executor.py",
    "tests/test_query_analyzer_core.py",
    "tests/test_clause_executor_core.py",
    "tests/test_mutation_engine_core.py",
    "tests/test_pattern_matcher_core.py",
    "tests/test_relation_sql_core.py",
    "tests/test_remaining_core_modules.py",
    "tests/test_advanced_feature_modules.py",
]

NAME_WIDTH = 50


def verify_test_file(
    filepath: Path,
) -> tuple[bool, tuple[list[str], list[str]] | list[str]]:
    """Parse *filepath* and collect its test classes and methods.

    Returns ``(True, (classes, methods))`` on success, or ``(False, [error])``
    if the file cannot be read or parsed.
    """
    try:
        source = filepath.read_text()
        tree = ast.parse(source)
    except SyntaxError as exc:
        return False, [str(exc)]
    except (OSError, ValueError) as exc:
        return False, [f"Error: {exc!s}"]

    test_classes: list[str] = []
    test_methods: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name.startswith("Test"):
            test_classes.append(node.name)
            test_methods.extend(
                f"{node.name}::{item.name}"
                for item in node.body
                if isinstance(item, ast.FunctionDef)
                and item.name.startswith("test_")
            )

    return True, (test_classes, test_methods)


def main() -> int:
    """Verify every file in :data:`TEST_FILES`."""
    print("=" * 80)
    print("VERIFYING TEST FILES")
    print("=" * 80)

    total_classes = 0
    total_methods = 0
    all_valid = True

    for test_file in TEST_FILES:
        filepath = REPO_ROOT / test_file

        if not filepath.exists():
            print(f"❌ {test_file:<{NAME_WIDTH}} NOT FOUND")
            all_valid = False
            continue

        valid, result = verify_test_file(filepath)

        if not valid:
            print(f"❌ {test_file:<{NAME_WIDTH}} SYNTAX ERROR")
            for error in result:
                print(f"   {error}")
            all_valid = False
            continue

        test_classes, test_methods = result
        total_classes += len(test_classes)
        total_methods += len(test_methods)
        print(
            f"✅ {test_file:<{NAME_WIDTH}} "
            f"{len(test_classes)} classes, {len(test_methods)} methods"
        )

    status = "✅ ALL FILES VALID" if all_valid else "❌ SOME FILES INVALID"
    print("=" * 80)
    print(
        f"SUMMARY: {total_classes} test classes, {total_methods} test methods"
    )
    print(f"Status: {status}")
    print("=" * 80)

    return 0 if all_valid else 1


if __name__ == "__main__":
    sys.exit(main())
