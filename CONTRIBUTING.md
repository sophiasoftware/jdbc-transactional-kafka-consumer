# Contributing

Thank you for taking the time to improve this project. This document explains how to report problems and how to get a change merged.

## Reporting bugs and requesting features

Use [GitHub issues](https://github.com/sophiasoftware/jdbc-transactional-kafka-consumer/issues) for bug reports and feature requests. For a bug, include the version of the starter, your Spring Boot and Kafka versions, what you expected and what happened instead. A minimal reproduction makes a fix a lot faster.

Do not report security vulnerabilities in public issues. Follow the process in [SECURITY.md](SECURITY.md) instead.

## Proposing a change

1. For anything larger than a small fix, open an issue first so we can agree on the approach before you invest time in it.
2. Fork the repository and create a branch from `main`.
3. Make your change, including tests (see below).
4. Run `./gradlew check` locally. It runs ktlint, the unit tests and the integration tests. The integration tests use Testcontainers, so Docker needs to be available.
5. Open a pull request against `main` and describe what the change does and why.

Every pull request is built by CI and needs a passing `test` check and an approving review from a code owner before it can be merged. The branch must be up to date with `main`.

## Coding standards

The code style is enforced by [ktlint](https://pinterest.github.io/ktlint/) together with the settings in `.editorconfig`. Run `./gradlew ktlintFormat` to fix most style issues automatically; `./gradlew check` fails on any remaining violation. Compiler warnings should be resolved rather than suppressed.

## Tests

Every new feature and every bug fix must come with automated tests that cover it. The `starter` module contains unit tests and integration tests against PostgreSQL, and the `sample` module contains end to end tests with Kafka and PostgreSQL. Pull requests that change behaviour without tests will not be merged.

## Commits

Write commit messages that explain what changed and why, so the history can be understood later without the pull request at hand. Keep each commit focused on a single change and keep tests in the same commit as the code they test.

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE.md) of this project.
