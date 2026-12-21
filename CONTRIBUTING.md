# Contributing

Start with [local development](docs/local-development.md). Run `make check` before
opening a PR. Include a regression test for each changed invariant and describe
how you verified the behaviour. Use semantic commit prefixes such as `feat:`,
`fix:`, `docs:` and `refactor:`.

Keep generated snapshots and outputs local. For performance claims include the
input identity, environment, competing load, correctness result and repeat count.
