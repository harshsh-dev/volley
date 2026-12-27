# Releasing

A version tag publishes the SDKs and the server image: [`release.yml`](../.github/workflows/release.yml) uploads
the SDKs to their registries, and [`docker.yml`](../.github/workflows/docker.yml) pushes the image to Docker Hub.
The GitHub release, with its notes, is written by hand.

| SDK | Registry | Package |
| --- | --- | --- |
| Rust | crates.io | `lightkeel-sdk`, and `lightkeel-core`, which it needs |
| Python | PyPI | `lightkeel-sdk` (imported as `lightkeel`) |
| Java | Maven Central | `io.github.lightkeel:lightkeel-sdk` |
| Go | none: Go fetches the tag | `github.com/lightkeel/lightkeel/sdks/go` |
| Server | Docker Hub | `<LIGHTKEEL>/lightkeel`, tagged `0.6.0`, `0.6` and `latest`, for amd64 and arm64 |

## A release

1. Set the new version in `Cargo.toml` (`[workspace.package]` and the `lightkeel-*` dependencies of each crate),
   `sdks/python/pyproject.toml` and `sdks/java/gradle.properties`, then run `cargo update -w`.
   `scripts/check_versions.sh` says whether they agree; CI runs it too.
2. Merge, wait for CI on `main`, then tag the merge commit twice and push both tags:

   ```sh
   git tag -a v0.6.0 -m v0.6.0 && git tag -a sdks/go/v0.6.0 -m "sdks/go v0.6.0"
   git push origin v0.6.0 sdks/go/v0.6.0
   ```

3. Watch the Release and Docker image workflows; Release checks that the tag matches the versions before it
   uploads anything.
4. Publish the GitHub release with its notes.

A registry never takes the same version twice. If one upload fails, fix the cause, then re-run only the
failed job. A version that went out broken gets a new version, not a new upload.

## Setup, once

Everything below lives in the GitHub environment `release` (Settings, Environments, New environment).
Limit it to tags matching `v*`, and add yourself as a required reviewer if every upload should wait for a
click.

### crates.io

Trusted publishing (no stored token) can only be set up for a crate that already exists, so the first
release uses a token:

1. Sign in at crates.io with GitHub. Account settings, API Tokens: a new token with the scopes
   `publish-new` and `publish-update`, for crates `lightkeel-core` and `lightkeel-sdk`.
2. Save it as the secret `CARGO_REGISTRY_TOKEN` of the `release` environment.
3. After the first release, on each crate's page: Settings, Trusted Publishing, add repository
   `lightkeel/lightkeel`, workflow `release.yml`, environment `release`. Then delete the secret and the
   token; the workflow uses trusted publishing when the secret is gone.

### PyPI

Trusted publishing works for the first upload too:

1. Sign in at pypi.org. Your account, Publishing, add a pending publisher: project `lightkeel-sdk`, owner
   `lightkeel`, repository `lightkeel`, workflow `release.yml`, environment `release`.

### Maven Central

1. Sign in at central.sonatype.com with GitHub and verify the namespace `io.github.lightkeel`. It is
   named after the GitHub organization, so Central asks for proof: create a temporary public repository
   in the `lightkeel` organization, named with the verification key Central shows, then delete it.
2. Account, Generate User Token. Save its two parts as the secrets `MAVEN_CENTRAL_USERNAME` and
   `MAVEN_CENTRAL_PASSWORD`.
3. Central accepts only signed files. Make a key for it and send the public half to a key server:

   ```sh
   gpg --quick-gen-key "Lightkeel releases" ed25519 sign 0
   gpg --keyserver keys.openpgp.org --send-keys <key id>
   gpg --armor --export-secret-keys <key id>
   ```

   Save the exported key as the secret `SIGNING_KEY` and its passphrase as `SIGNING_KEY_PASSWORD`.

Releases are published as soon as Central has validated them; that takes a few minutes, and the
search on central.sonatype.com can lag behind by a while longer.

### Docker Hub

The image job runs in its own environment, `docker`, because it can also be started by hand (Actions,
Docker image, Run workflow, with a tag such as `v0.6.0`) to publish a release that came out before it.

The image is `<LIGHTKEEL>/lightkeel`, where the variable `LIGHTKEEL` names the Docker Hub account. It can
be a free personal account: an organization needs a paid plan.

1. In the Docker Hub account, create the public repository `lightkeel`.
2. Under the account's settings, Personal access tokens, create one with Read & Write access.
3. Create the environment `docker`, limited to the branch `main` and tags matching `v*`. Add the secrets
   `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` (the token), and the variable `LIGHTKEEL`, set to the
   Docker Hub account's name. Without it the workflow pushes to `lightkeel/lightkeel`.
`make image` builds the same image locally; `make image LIGHTKEEL=<account>` names it as published.

## Trying the packages without publishing

```sh
cargo publish --dry-run --locked -p lightkeel-core -p lightkeel-sdk
(cd sdks/python && python3 -m build)
(cd sdks/java && ./gradlew publishToMavenLocal)   # unsigned without SIGNING_KEY
```

The Packages job in CI does the same on every pull request.
