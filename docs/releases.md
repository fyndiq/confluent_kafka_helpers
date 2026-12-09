# Releases

Merging release-producing changes to `master` automatically publishes a stable release, with its version calculated from Conventional Commits. Verify those changes in a consuming service first so other services do not install a broken stable release.

## Verify changes before merging

Service verification is required when `uv run cz bump --get-next` on the source branch with current release tags reports a next version. Changes for which the preview reports no release only require the repository's checks. A failed preview must be investigated, not treated as an exemption. Keep release-producing changes on a feature branch until these steps pass:

1. Install the local checkout into the service's environment with `pip install -e /path/to/confluent_kafka_helpers`. Run the repository's checks and exercise the affected behavior in the service locally.
2. [Create and install a pre-release](#create-and-install-a-pre-release) in a real consuming service.
3. Deploy to integration and verify the affected behavior. Use production when needed; AI agents require an explicit human request in the current conversation to deploy there.
4. Choose an observation period long enough to exercise the relevant workload or failure conditions and fully verify the fix. A successful deployment alone is not sufficient.
5. Record the pre-release version, consuming service, environment, checks and results, and observation period in the library PR. Merge only after verification passes.

If verification fails, fix the issue and repeat with a new pre-release. If library code or dependencies change after verification, publish a new pre-release, repeat the affected checks, and update the PR evidence before merging.

After the stable release is published, update the consuming services used for verification from the pre-release pin to the stable version, including their lockfiles.

## Create and install a pre-release

1. Push the locally verified commit to the feature branch.
2. In GitHub Actions, select **Release**, then **Run workflow** from `master`. Supply all three inputs below. Leave `resume_tag` and `announce_tag` empty and `release_retry` at `0`.
3. Wait for successful completion and read the exact version from the release. The workflow allocates the next unused sequence across Git tags and both registries and preserves it across reruns. Do not guess the sequence or create version tags manually.
4. Replace the service's editable installation with `pip install 'confluent-kafka-helpers==<published-version>'`. Pin the same version in its dependency configuration and update its lockfile with the service's normal tooling, then continue service verification above.

| Input | Value |
| --- | --- |
| `source_ref` | Full SHA of the verified feature-branch commit. Branches and tags are also accepted, but a SHA avoids selecting later changes. |
| `target_version` | Run `uv run cz bump --get-next` on the source branch with current release tags and use the reported stable `major.minor.patch`, without a `v` prefix or pre-release suffix. This is the preview used by the release checks. |
| `phase` | `alpha`, `beta`, or `rc`. Use `rc` for a candidate intended for stable release after verification. |

Leaving all three inputs empty requests a stable release. For a manual stable release, finish service verification first, then run the workflow on `master` with all inputs empty.

See the README's [installation instructions](../README.md#installation) for registry access.

## Recovery

Releases retain the original build artifacts and verify identical files in qlty and PyPI before completing publication.

Run recovery workflows on `master`. Leave `release_retry` at `0`; automation handles bounded source-race retries.

| Failure | Action |
| --- | --- |
| Preparation or artifact upload | Rerun all jobs to reuse the retained candidate. Restore originals first if preparation evidence failed or is missing. |
| Interrupted publication | Dispatch with `resume_tag` alone to verify existing registry files and finish missing uploads using the retained originals. |
| Slack announcement after a completed stable release | Dispatch with `announce_tag` alone. The workflow checks the tag, notes, registry publications, and Slack history, including posts whose response was lost. |

Partial uploads, hash disagreements, missing originals, or lost publication evidence block newer releases. Restore originals or correct access, then resume the same tag. Never rebuild distributions, replace retained assets, delete published files, move tags, or choose another version to bypass a failure. Actions artifacts expire after 90 days; the draft GitHub Release retains the canonical originals.
