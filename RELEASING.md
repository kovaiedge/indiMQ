# Releasing IndiMQ

`.github/workflows/release.yml` runs on a tag `vX.Y.Z` and does the publishing. A tag with a suffix, such as
`v0.1.0-rc.1`, makes a pre-release: tarballs, packages and an image, but no APT/YUM repository
and no `latest` image.

## Once per repository

- Secret `PKG_GPG_PRIVATE_KEY` and variable `PKG_GPG_KEY_ID` (the fingerprint): the key that signs the APT and
  YUM repositories. The "Publish APT + YUM repos" job fails without them. Add the secret `PKG_GPG_PASSPHRASE` if
  the key has a passphrase.
- Optional, Docker Hub: variables `DOCKERHUB_NAMESPACE` and `DOCKERHUB_USERNAME`, secret `DOCKERHUB_TOKEN`.
- crates.io: secret `CARGO_REGISTRY_TOKEN`, a token allowed to publish new crates and updates.
- After the first image is pushed, check that the `indimq` package on GHCR is public.

## Each release

1. In a `chore/release-vX.Y.Z` pull request, set `version` in `Cargo.toml` (the workspace version and the
   `indimq-*` dependency versions) and move the changelog entries under `## [vX.Y.Z]`. The tag must match the
   version, without any `-rc.N` suffix. The website's download commands name the version too.
2. After the merge, tag `main`: `git tag -s vX.Y.Z -m vX.Y.Z && git push origin vX.Y.Z`.
3. When the workflow is green, run the README's install commands on a clean machine.
4. Publish the crates: Actions > Publish crates > Run workflow. It skips versions that are already on crates.io, so
   it can be run again. A published version is permanent and can only be yanked.
