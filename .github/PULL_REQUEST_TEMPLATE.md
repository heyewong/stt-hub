<!-- Thanks for contributing! Please keep the pull request focused. -->

## What does this change?

<!-- One paragraph: what, why, and how. Link the issue if one exists
     (e.g. "fixes #123"). -->

## Checklist

- [ ] Every commit is signed off (DCO 1.1): `git commit -s`
      (see [CONTRIBUTING.md](CONTRIBUTING.md))
- [ ] Tests and checks pass locally: `python -m pytest tests -q`,
      `python -m compileall -q conformance`, `git diff --check`
      (plus `cargo fmt --check` / `cargo test` if Rust changed)
- [ ] No credentials, tokens, private audio, transcripts, production data,
      model weights, caches, private IPs, host paths, or internal hostnames
- [ ] Public API semantics unchanged (or the change was discussed in a linked
      issue first)
- [ ] If the result shape changed: canonical v1/v2 contract impact is
      documented
- [ ] Docs updated where behavior changed (README / README.zh-CN / docs/)

## Notes for reviewers

<!-- Anything unusual: test environment, GPU/NATS requirements, v1→v2 notes. -->
