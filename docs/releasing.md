# Releasing

A release is a version number such as `v0.1.0`, tagged on main, which makes the image, the GitHub Release and the Go modules that others build with (release questions Q1 to Q5, Peter, 2026-12-17, in `docs/decisions/scaffold.md`, decision 17). Tagging and publishing reach outside the repository: only after Peter says go.

## Steps

1. On a branch, make every module require the others at the new version, and open a pull request:

   ```
   .github/scripts/release-modules.sh versions v0.2.0
   ```

   Inside this checkout the `replace` lines still point every module at its folder, so builds and tests here never fetch a tag. The README's builder example names the version too.
2. Once it is merged, tag the merge commit on main for every module and push the tags:

   ```
   git fetch origin main
   git checkout origin/main
   .github/scripts/release-modules.sh tag v0.2.0
   ```

   The script finds the modules itself: every folder with a `go.mod`, except the test tools under `load` and `e2e`. Go finds a module in a folder by a tag that starts with the folder's path. It pushes the other modules' tags together, then `v0.2.0` on its own: GitHub starts no workflow for tags pushed more than three at a time, and `v0.2.0` is the tag that starts the release. If the `image` workflow still does not start, run it by hand on the tag: `gh workflow run image.yml --ref v0.2.0`.
3. The tag `v0.2.0` runs the `image` workflow: it builds the program with that version, pushes the image as `0.2.0`, `0.2` and `latest`, signs it, and makes the GitHub Release `v0.2.0` with GitHub's generated notes, the image's digest and the two SBOM files. A tag with a pre-release part, such as `v0.3.0-rc.1`, gets only its own image tag, and its GitHub Release is marked as a pre-release.

## Main

Every push to main publishes the image `edge` and `sha-<commit>`, with the program reporting `0.0.0-edge.<commit>`, and replaces the GitHub pre-release `edge` with the newest SBOMs.
