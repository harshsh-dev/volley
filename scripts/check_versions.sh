#!/usr/bin/env bash
# The Rust, Python and Java packages carry one version. With a tag (v1.2.3) as the first
# argument, it must match too. Used by CI and by the release workflow.
set -euo pipefail
cd "$(dirname "$0")/.."

rust=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
python=$(sed -n 's/^version = "\(.*\)"/\1/p' sdks/python/pyproject.toml)
java=$(sed -n 's/^version=//p' sdks/java/gradle.properties)

echo "Rust $rust, Python $python, Java $java${1:+, tag $1}"
if [ "$rust" != "$python" ] || [ "$rust" != "$java" ]; then
  echo "The package versions differ." >&2
  exit 1
fi
if [ -n "${1:-}" ] && [ "$1" != "v$rust" ]; then
  echo "Tag $1 does not match version $rust." >&2
  exit 1
fi
