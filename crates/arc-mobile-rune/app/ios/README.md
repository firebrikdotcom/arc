# iOS

Not verified: building for iOS needs macOS and Xcode, and no iOS build has been run for this
sample yet.

Rune's iOS scripts live in the Rune repository, not in the crate Cargo downloads. From a Rune
checkout at the revision pinned in `../Cargo.toml`:

```sh
rustup target add aarch64-apple-ios aarch64-apple-ios-sim
CARGO_TARGET_DIR=/path/to/arc/crates/arc-mobile-rune/target \
  scripts/ios-app --manifest-path /path/to/arc/crates/arc-mobile-rune/Cargo.toml \
  -p arc-mobile-workbench --bundle-id com.firebrik.arc.mobile --target sim --install
```

Without `CARGO_TARGET_DIR`, the script looks for the binary under the Rune checkout's `target/`
and does not find it. `scripts/ios-app` builds the `arc-mobile-workbench` binary, whose `main` calls
`arc_mobile_workbench::start()`, and bundles it with a generated `Info.plist` and
`PrivacyInfo.xcprivacy`. The deployment target defaults to iOS 15; `--target device` with
`--sign` and `--provisioning-profile` builds for a phone.

To embed the app in a SwiftUI or UIKit app instead, add `"staticlib"` to `crate-type` in
`../Cargo.toml`, build an XCFramework with Rune's `scripts/ios-lib`, and create the view with
`arc_mobile_workbench_create_view()` through Rune's `ios/RuneView` Swift package (`RuneHostView`).
See Rune's `IOS.md`, "Embedding". Call it on the main thread: Rune asserts that, and a panic
across the C boundary aborts the app. It returns an owned `UIView *` (+1 retain): take it with
`Unmanaged<UIView>.fromOpaque(ptr).takeRetainedValue()`, or release it with
`rune_ios_view_destroy`.
