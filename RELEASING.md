# Releasing bili-rs for Pi

[Release](.github/workflows/release.yml) builds the Pi extension and its matching Rust executable. It does not publish to crates.io or npm. The library crates keep their own versions.

## Test without publishing

Choose **Actions → Release → Run workflow** on `main`. Download the desired artifact from the run and unzip it to get the `.tar.gz`. Manual runs do not create a tag or a GitHub Release.

Each runner builds natively, checks the binary version, unpacks its archive and runs `pi install` plus a fold/restore test against a local mock provider. The Linux x86_64 job also runs the Rust workspace tests.

| Archive suffix | Platform | Runner |
| --- | --- | --- |
| `macos-arm64.tar.gz` | Apple Silicon | `macos-15` |
| `linux-x86_64.tar.gz` | Linux x86_64 | `ubuntu-24.04` |
| `linux-arm64.tar.gz` | Linux ARM64 | `ubuntu-24.04-arm` |

## Publish

1. Set the same release version in `plugins/pi/package.json` and `billion-context-proxy/Cargo.toml`. Update `Cargo.lock` and `CHANGELOG.md` in the same commit.
2. Push the tested commit and a matching tag. For example:

   ```sh
   git push origin main
   git tag v0.2.0
   git push origin v0.2.0
   ```

A `v*` tag must match the extension version. After all three builds pass, the publish job uses GitHub's built-in `GITHUB_TOKEN` with `contents: write` to create a GitHub Release with the three archives and `SHA256SUMS`. No registry credentials are required.

See [installation instructions](plugins/pi/README.md). Keep the extracted directory in place: Pi references it rather than copying the package.
