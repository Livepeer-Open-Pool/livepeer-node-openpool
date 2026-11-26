# Contributing to Open Pool

Thank you for looking. This says how to set up, how work is picked up, and what a change needs before it is merged.

The repository is in the middle of a move from a go-livepeer fork to livepeer/node. Read [docs/architecture.md](docs/architecture.md) first: it says which parts are staying as they are and which one, `openpool-edge`, is still to be built.

## Set up

The tools and their versions are in the [README](README.md#build-and-test). Then:

```sh
make web-deps
pnpm -C web/packages/ui exec playwright install --only-shell chromium   # add --with-deps on a Linux that has never run a browser
make check
```

`make check` is exactly what CI runs. If it passes on your machine and fails in CI, that is a bug worth reporting in itself.

## Picking up work

Work is tracked with [beads](https://github.com/gastownhall/beads) (`bd`), in this repository, and not in GitHub issues, TODO files or checklists.

```sh
bd ready                     # what can be started now
bd show <id>                 # the whole of one piece of work: what, why, done when
bd update <id> --claim       # take it
bd close <id> --reason "…"   # when it is done
```

- **Something new?** Make a bead before writing the code, with a description that says what is wrong or missing and what done looks like. `bd create "…" -t bug|feature|task -d "…"`.
- **Found something else on the way?** Make a bead for it, linked to the one you were on (`--deps discovered-from:<id>`), and leave it out of your change.
- **No `bd`?** Open a GitHub issue and a maintainer will make the bead.

## What a change needs

1. **`make check` passes.**
2. **A test that would have failed without the change,** for anything that changes behaviour. The pool handles members' money and tells their machines what to run: the ledger, payouts, admission and the agent's allowlist are tested closely, and stay that way.
3. **The documents stay true.** If the change makes a sentence in `DESIGN.md`, `docs/` or a README false, change the sentence in the same commit.
4. **One thing per commit,** each of which builds and passes on its own.

### Commit messages

The subject names an area and says, as a plain sentence, what now exists:

```text
pool: A runner suspended by tests comes back after three passes
agent: Refuse a compose file older than the one already applied
docs: The swap, step by step
```

The body says why, and what a reader would otherwise have to find out. No attribution trailers (`Co-Authored-By` and the like).

### Things to keep as they are

- **The pool service and the orchestrator share no code.** They talk over the four channels in [docs/live-runner-pool.md](docs/live-runner-pool.md), and nothing else.
- **The agent trusts nothing it is sent.** A compose file is checked against the agent's own allowlist whoever signed it. A change that widens the allowlist needs its reason in the commit.
- **A payment is signed once and stored before it is sent.** Nothing may make the pool pay twice.
- **livepeer/node is used as released.** Nothing here patches it. `NODE_VERSION` names the release the edge is tested beside; moving it is a change like any other, and `make node-check` says whether the edge still agrees with the node.

## Pull requests

Say what the change does and how you checked it. A maintainer reviews it; expect questions about the cases the tests do not cover. Small pull requests are reviewed faster than large ones.

## Security

Do not open a public issue for something that could take money from the pool or its members, or run something on a member's machine that the pool did not sign. Report it privately through this repository's security advisories.

## Licence

By contributing you agree that your contribution is under the [MIT licence](LICENSE) this repository is under.
