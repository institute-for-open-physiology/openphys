#!/bin/sh
set -eu

cd "$(dirname "$0")/.."
brew install xcodegen
xcodegen generate
