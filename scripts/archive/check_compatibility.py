"""Simple static check for platform-specific paths in Spark job files.

Usage:
  python scripts/check_compatibility.py

This scans the `src/spark_jobs` directory for hardcoded Unix/WSL paths and prints warnings.
"""
import os
import re


ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
SPARK_DIR = os.path.join(ROOT, 'src', 'spark_jobs')

PATTERNS = [r"/home/", r"/usr/", r"/mnt/", r"/root/", r"/etc/"]


def scan_file(path):
    with open(path, 'r', encoding='utf-8') as f:
        text = f.read()
    issues = []
    for p in PATTERNS:
        if re.search(p, text):
            issues.append(p)
    return issues


def main():
    if not os.path.isdir(SPARK_DIR):
        print('No spark_jobs directory found at', SPARK_DIR)
        return

    any_issues = False
    for root, _, files in os.walk(SPARK_DIR):
        for fn in files:
            if not fn.endswith('.py'):
                continue
            path = os.path.join(root, fn)
            issues = scan_file(path)
            if issues:
                any_issues = True
                print(f'Warning: {path} contains platform-specific patterns: {issues}')

    if not any_issues:
        print('No obvious platform-specific path issues found in src/spark_jobs')


if __name__ == '__main__':
    main()
