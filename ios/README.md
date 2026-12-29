# OpenPhys for iPhone

Record your electrocardiogram (ECG), motion and heart rate with a Polar H10. No server account is required.
The optional Apple Watch app mirrors your iPhone readings and requires watchOS 10 or later.

<p>
  <a href="images/now.png"><img src="images/now.png" alt="Live readings" width="48%"></a>
  <a href="images/history.png"><img src="images/history.png" alt="Recording history" width="48%"></a>
</p>

*Demo readings.*

## Install with TestFlight

1. Install [TestFlight](https://testflight.apple.com/) on an iPhone with iOS 17 or later.
2. Open your OpenPhys invitation and tap **Install**.
3. Wet the strap pads and wear the H10. In OpenPhys, allow Bluetooth access. Recording starts automatically.

## Deploy

1. Push to [`internal-testers`](../.github/workflows/ios-deploy-to-internal-testers.yml). GitHub runs the tests and uploads a numbered build to TestFlight.
2. Test the build on your phone.
3. Fast-forward [`external-testers`](../.github/workflows/ios-deploy-to-external-testers.yml) to the **same commit** to submit that build for beta review.

## Develop on a Mac

Install Xcode with the iOS and watchOS platforms. Run these commands from the repository root.

```sh
brew install xcodegen
swift test --package-path ios/H10Kit
xcodegen generate --spec ios/project.yml
open ios/TrainingSensors.xcodeproj
```

For device builds, select your signing team for both targets and enable Developer Mode on each device.
For a separate app, set a unique `APP_BUNDLE_IDENTIFIER` in Xcode.

To build the iPhone package locally, run `uv run --no-project ios/scripts/package.py`. Find the result in `ios/dist/`.

## Install with SideStore (iPhone only)

Download `iphone-package` from a successful [iOS build](https://github.com/institute-for-open-physiology/openphys/actions/workflows/ios-ci.yml). Extract the `.ipa` file.
In [SideStore](https://docs.sidestore.io/docs/installation/install), tap **My Apps > +** and select the file. Keep automatic refresh enabled.
