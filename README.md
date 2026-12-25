<img src="https://raw.githubusercontent.com/oaktree-scm/.github/main/headers/storage.svg">

# storage

Keeps what Oak is given. [Oak](https://github.com/oaktree-scm) is a source control server: source code, reviews, issues, pipelines and releases in one program.

| Crate | What is in it |
|---|---|
| `oaktree-storage` | The object store, the records with their transactions, clean-up and repair |
| `oaktree-cluster` | The same records on several servers: the log, copies, placement and the links between nodes |

What is confirmed is on disk. Damaged objects are found in the background and replaced from a good copy. In a cluster, each record has three copies, and a write counts once two of them have it.

Tests kill writers, tear writes in half, damage bytes and take nodes away. [proof](https://github.com/oaktree-scm/proof) goes further, with disks that forget and hour-long runs.

## Work on it

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo nextest run --workspace
```

The tests use [cargo-nextest](https://nexte.st). Some of them measure time and can miss their limits on a busy machine. The source has no `unsafe` code and no comments; [guard](https://github.com/oaktree-scm/guard) makes the build refuse both.

Oak is version 0.1 and has not been used in production. No license has been chosen yet, so the usual copyright rules apply. Found a security problem? [Report it privately](https://github.com/oaktree-scm/.github/blob/main/SECURITY.md).
