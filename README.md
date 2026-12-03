# Tidewatch's clients

Tidewatch is Attune's own monitoring: its apps declare monitors and report on them, and send
their logs, metrics, and traces. These are the clients those apps use, one for TypeScript and
one for Rust.

| | Does | Read |
| - | - | - |
| TypeScript, on Node and Bun | Declares and reports on monitors, and sends logs, metrics, and traces. | [typescript/README.md](typescript/README.md) |
| Rust | Sends what the app already says through `tracing` and `metrics`. | [rust/README.md](rust/README.md) |

## Taking one

Apps depend on them from the public repository
[attunehq/tidewatch-client](https://github.com/attunehq/tidewatch-client), by version. A
version is a tag there, and a tag never moves, so a version an app names is always the same
code. It needs no credential, in an app's builds or anywhere else.

```sh
pnpm add github:attunehq/tidewatch-client#v0.1.0
bun add github:attunehq/tidewatch-client#v0.1.0
npm install github:attunehq/tidewatch-client#v0.1.0
```

```ts
import { connect } from "@attunehq/tidewatch";
```

```toml
tidewatch-client = { git = "https://github.com/attunehq/tidewatch-client", tag = "v0.1.0" }
```

To take a newer version, change the tag. An old one keeps working: the API the clients speak
is versioned (`/v1`).

## Where they are written

Not in attunehq/tidewatch-client. That repository is public only so that it can be fetched
without a credential, and everything in it is built from `clients/` in attunehq/tidewatch,
which is private, by that repository's CI. A change made to it by hand is replaced by the next
version, so change the clients where they are written. It carries no license: it is Attune's,
for Attune's apps.

In attunehq/tidewatch:

- The two clients share one version, in `clients/rust/Cargo.toml` and `clients/package.json`.
  **Raise it with any change to what is published**: either client, a README here, either
  manifest. `scripts/package-client` builds what is published and fails, in CI, when it is not
  what that version's tag already holds.
- A merge to `main` publishes a version that is new: `main` there becomes exactly the package,
  in one commit, tagged `v<version>`. Nothing else publishes.
- What is published is this directory without what only attunehq/tidewatch uses (the
  TypeScript client's tests, the workspace's lints), and with `typescript/tidewatch.ts` built
  to `tidewatch.js` and `tidewatch.d.ts`, because Node will not run TypeScript from
  `node_modules`.
