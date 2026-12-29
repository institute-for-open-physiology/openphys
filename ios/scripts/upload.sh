#!/bin/bash
set -euo pipefail

xcodegen generate
version=$(yq -er '.settings.base.MARKETING_VERSION' project.yml)

# Xcode needs the same Apple key for archive and export.
ASC_PRIVATE_KEY_PATH=$(mktemp)
export ASC_PRIVATE_KEY_PATH
trap 'rm "$ASC_PRIVATE_KEY_PATH"' EXIT
printf '%s' "${ASC_PRIVATE_KEY:?}" > "$ASC_PRIVATE_KEY_PATH"
unset ASC_PRIVATE_KEY

signing=()
for arg in -authenticationKeyPath "$ASC_PRIVATE_KEY_PATH" \
           -authenticationKeyID "${ASC_KEY_ID:?}" \
           -authenticationKeyIssuerID "${ASC_ISSUER_ID:?}"; do
  signing+=("--archive-xcodebuild-flag=$arg" "--export-xcodebuild-flag=$arg")
done

mkdir -p dist
asc publish testflight \
  --app 6822434750 \
  --project TrainingSensors.xcodeproj \
  --scheme TrainingSensors \
  --version "$version" \
  --archive-xcodebuild-flag="DEVELOPMENT_TEAM=${APPLE_TEAM_ID:?}" \
  "${signing[@]}" \
  --upload-only --wait --timeout 25m |
  jq -er '.buildId | select(length > 0)' > dist/build-id
