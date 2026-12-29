# Release checklist

These steps release `v0.3.0`. The Registry docs link to the matching tag in
[temporalns-examples](https://github.com/chanric/temporalns-examples), so publish
the examples tag before the provider tag. Merge the examples into `main` last,
because they need the published provider. Never move a published tag.

Remote names vary between clones. Before each push, use `git remote -v` to find
the remote for the intended repo.

## 1. Prepare both repos

- [ ] In the provider, rename `Unreleased` in `CHANGELOG.md` to `0.3.0`.
- [ ] Update the public install instructions in both repos to 0.3.0, remove
      the AgentCore preview setup and include both AgentCore projects in the
      default Pulumi build.
- [ ] In `templates/index.md.tmpl`, point the example table at the examples tag
      and the local Schedule example at the provider tag. Run `make generate` and
      commit the result.
- [ ] Confirm that the provider repo has the `GPG_PRIVATE_KEY` and `PASSPHRASE`
      secrets, and that the matching public key is registered in the Terraform Registry.
- [ ] On an examples release branch, set `~> 0.3.0` in each Terraform example
      that uses `chanric/temporal-ns`, and set `PROVIDER_VERSION` to `0.3.0` in the
      `Makefile`. Check both AgentCore `Pulumi.yaml` files for the same Registry version.
- [ ] On the same branch, remove any older `chanric/temporal-ns` block from the
      `.terraform.lock.hcl` files. Keep the other providers' blocks.
- [ ] Get both changes reviewed. Merge the provider to `main`, but leave the
      examples branch unmerged.
- [ ] Check both repos with `git worktree list`, `git branch --no-merged HEAD`
      and `git stash list`. Review `git status --short` in each worktree.
      Verify intended changes are committed on the release branches.
- [ ] Run `go test ./...`, `go test -tags integration ./integration` and
      `CGO_ENABLED=0 GOOS=linux GOARCH=386 go build ./...` from a clean checkout.

## 2. Publish the tags

- [ ] Tag the reviewed examples branch commit `v0.3.0`, then push the branch and
      tag to `chanric/temporalns-examples`.
- [ ] Open the four example table links in `docs/index.md` and check that they load.
- [ ] Wait for CI to pass on the reviewed `main` commit in
      `chanric/terraform-provider-temporal-ns`.
- [ ] Tag that commit `v0.3.0` and push the tag to
      `chanric/terraform-provider-temporal-ns`. This starts the Release workflow,
      which signs and publishes the binaries.

## 3. Verify the release

- [ ] Wait for the Release workflow to pass. Check that the GitHub release has the
      platform zips, manifest, `SHA256SUMS`, and `SHA256SUMS.sig`.
- [ ] Paste the `0.3.0` section of `CHANGELOG.md` into the GitHub release body.
      GoReleaser's changelog is disabled.
- [ ] Wait for `0.3.0` to appear in the
      [Registry](https://registry.terraform.io/providers/chanric/temporal-ns), then
      check that the local Schedule example link in its docs loads.

Use this Terraform configuration for the rest of the checklist. It bypasses
development overrides and local mirrors.

```bash
export TF_CLI_CONFIG_FILE="$(mktemp)"
printf 'provider_installation {\n  direct {}\n}\n' > "$TF_CLI_CONFIG_FILE"
```

- [ ] In a fresh clone of the examples at `v0.3.0`, initialize and validate all five:

```bash
(
  set -e
  for example in schedules aws-lambda cloud-run aws-agentcore aws-agentcore-full; do
    terraform -chdir="terraform/$example" init -input=false
    terraform -chdir="terraform/$example" validate
  done
)
```

- [ ] In the same clone, build the Pulumi SDKs from the published provider:

```bash
unset PROVIDER_DIR PROVIDER_VERSION
make pulumi-sdk
for example in aws-agentcore aws-agentcore-full; do
  (cd "pulumi/$example" && npm run typecheck) || exit 1
done
```

## 4. Refresh the lockfiles and merge the examples

The checksums exist only after the provider is published, so they go in a new
commit after the `v0.3.0` tag.

- [ ] In another fresh clone, check out the examples release branch at the tagged
      commit. Lock the signed release and check it:

```bash
(
  set -e
  for example in schedules aws-lambda cloud-run aws-agentcore aws-agentcore-full; do
    terraform -chdir="terraform/$example" get
    terraform -chdir="terraform/$example" providers lock \
      -platform=darwin_amd64 -platform=darwin_arm64 \
      -platform=linux_amd64 -platform=linux_arm64 -platform=windows_amd64 \
      registry.terraform.io/chanric/temporal-ns
    terraform -chdir="terraform/$example" init -input=false -lockfile=readonly
    terraform -chdir="terraform/$example" validate
  done
)
```

- [ ] Check that the key ID in the `providers lock` output matches the release signing key.
- [ ] Check that `git diff v0.3.0` only adds a `chanric/temporal-ns` `0.3.0` block to
      each of the five lockfiles.
- [ ] Commit and push the lockfiles to the same branch, then merge it into the
      examples `main`.
