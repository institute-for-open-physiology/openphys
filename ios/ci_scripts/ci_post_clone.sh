#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
brew install xcodegen
xcodegen generate

if [ "${CI_XCODEBUILD_ACTION:-}" = archive ]; then
    swift test --package-path H10Kit
fi
