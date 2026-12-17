# Releasing

A release is a version number such as `v0.1.0`, tagged on main, which makes the image, the GitHub Release and the Go modules that others build with (release questions Q1 to Q5, Peter, 2026-12-17, in `docs/decisions/scaffold.md`, decision 16). Tagging and publishing reach outside the repository: only after Peter says go.

## Steps

1. On a branch, make every module require the others at the new version, and open a pull request:

   ```
   .github/scripts/set-module-versions.sh v0.2.0
   ```

   Inside this checkout the `replace` lines still point every module at its folder, so builds and tests here never fetch a tag. The README's builder example names the version too.
2. Once it is merged, tag the merge commit on main for every module, the core first, and push the tags together:

   ```
   git fetch origin main
   git checkout origin/main
   v=v0.2.0
   for m in "" exporter/statefulloadbalancingexporter/ extension/ringguardextension/ store/folder/ store/kube/ store/s3/ store/storetest/; do
     git tag -a "${m}${v}" -m "${m}${v}"
   done
   git push origin "$v" $(for m in exporter/statefulloadbalancingexporter extension/ringguardextension store/folder store/kube store/s3 store/storetest; do echo "$m/$v"; done)
   ```

   Go finds a module in a folder by a tag that starts with the folder's path. The `load` and `e2e` modules are test tools and get no tag.
3. The tag `v0.2.0` runs the `image` workflow: it builds the program with that version, pushes the image as `0.2.0`, `0.2`, `latest` and `sha-<commit>`, signs it, and makes the GitHub Release `v0.2.0` with GitHub's generated notes, the image's digest and the two SBOM files. A tag with a pre-release part, such as `v0.3.0-rc.1`, gets only its own image tag.

## Main

Every push to main publishes the image `edge` and `sha-<commit>`, with the program reporting `0.0.0-edge.<commit>`, and replaces the GitHub pre-release `edge` with the newest SBOMs.
