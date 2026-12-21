# Contributing to @bec-project/bec-lib

## Development

Run `npm ci`, then `npm test` here with Node 24 (as in CI) and a Python environment
containing this checkout's `bec_lib`. Set `PYTHON` to select the interpreter.
Vitest checks both directions against the Python serializer. Run `npm pack` to build a local installable archive.

## Updating endpoints

After changing Python endpoints, run `python generate_endpoints.py` from
`bec_lib_ts/` against the same checkout. Include the updated `src/endpoints.ts`
and run `npm test` to compare the helpers with Python.

## Publishing

Full CI runs Vitest and checks that a consumer can load the packed library.
Semantic-release updates `package.json` and `package-lock.json` in the same
version commit as the Python packages. CI checks both manifests against
`bec_lib/pyproject.toml`.

After a successful BEC release on main, `semantic_release.yml` dispatches
itself on the new version tag. The new run checks that the version, tag and
checkout agree, repeats the tests and publishes the verified tarball as
`@bec-project/bec-lib`.

The publish job authenticates exclusively through GitHub Actions OIDC.

In the package settings, configure [npm trusted publishing](https://docs.npmjs.com/trusted-publishers/)
for GitHub Actions using repository `bec-project/bec` and workflow
`semantic_release.yml`. Leave the environment blank and allow `npm publish`.
Configure the publisher within two days before its first automated release.
Once that release succeeds, require 2FA and disallow token publishing on npm.
