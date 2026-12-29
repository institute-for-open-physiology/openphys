# Training Sensors for iPhone

Record Polar H10 ECG, motion, and heart rate on your iPhone.

<p>
  <a href="images/now.png"><img src="images/now.png" alt="Live readings" width="48%"></a>
  <a href="images/history.png"><img src="images/history.png" alt="Recording history" width="48%"></a>
</p>

*Demo readings.*

## Install

Needs iOS 17+, a Polar H10, and [SideStore](https://docs.sidestore.io/docs/installation/install).

1. Download the `iphone-package` artifact from [iOS / Test and build](https://github.com/institute-for-open-physiology/openphys/actions/workflows/ios-test-and-build.yml) and extract the IPA in Files.
2. In SideStore, tap **My Apps > +** and choose it.
3. Open **Training Sensors**, allow Bluetooth, wet the strap pads, and wear the H10. Recording starts automatically.

Keep SideStore refresh enabled. Update over the existing app to keep your data.

No server account needed. **Sync** offers server uploads and Apple Health heart-rate export, both optional.

<details>
<summary>Apple Watch / build from source</summary>

SideStore installs only the iPhone app. The Watch companion mirrors iPhone readings; it cannot record alone.

Needs a Mac, Xcode 16+ with iOS and watchOS platforms, iOS 17+, and watchOS 10+.

From the repository root:

```text
brew install xcodegen
cd ios
xcodegen
open TrainingSensors.xcodeproj
```

1. Choose your team in **Signing & Capabilities** for both targets.
2. In the project's **Build Settings**, set `APP_BUNDLE_IDENTIFIER` to a unique ID, such as `com.yourname.trainingsensors`. The Watch adds `.watchkitapp`.
3. Enable Developer Mode on both devices.
4. Run `TrainingSensors` on the iPhone, then `TrainingSensorsWatch` on its paired Watch.

</details>

<details>
<summary>Publish to TestFlight</summary>

Push a commit to `internal` to share it with internal testers.
The [iOS / Deploy to internal testers](../.github/workflows/ios-deploy-to-internal-testers.yml) workflow tests the apps and uploads a numbered build.
You can also run it manually on a branch.

After testing, fast-forward `external` to the same commit.
The [iOS / Deploy to external testers](../.github/workflows/ios-deploy-to-external-testers.yml) workflow submits that build for beta review.
A merge commit needs its own internal build.

The internal group must receive all builds automatically.
The external group name must match `--group` in the workflow.

These Actions secrets are required.

| Secret | Value |
|---|---|
| `APPLE_TEAM_ID` | Ten-character Developer Team ID |
| `APPLE_SIGNING_P12_BASE64` | Base64 Apple Development `.p12` from the paid team, including its private key |
| `APPLE_SIGNING_PASSWORD` | Certificate export password |
| `ASC_KEY_ID` | App Store Connect Admin team API key ID |
| `ASC_ISSUER_ID` | API key issuer ID |
| `ASC_PRIVATE_KEY` | Downloaded `.p8` contents |

To upload from a Mac signed into Xcode instead, run from the repository root:

```sh
uv run --no-project python ios/scripts/testflight.py --team YOURTEAMID --upload
```

Use your ten-character Team ID. This archives and uploads both iPhone and Watch apps with Apple distribution signing. Omit `--upload` to export locally into `ios/dist/TestFlight/`.

A manual Mac upload needs manual external distribution in App Store Connect.

</details>

<details>
<summary>Package and test</summary>

The [iOS / Test and build](../.github/workflows/ios-test-and-build.yml) workflow saves the iPhone package as a workflow artifact.

Package from the repository root. Needs a Mac with Xcode, XcodeGen, and uv:

```text
uv run --no-project ios/scripts/package.py
```

The IPA and checksum go in `ios/dist/`.

Test H10Kit from the repository root:

```text
cd ios/H10Kit
swift test
```

</details>
