# Contributing to LastDB

Open a pull request against `main`. CI builds and checks the change. Do not add tests or build
artifacts to the repository.

## Release notes and breaking changes

Each stable release lists the merged pull requests since the previous stable release, grouped as
Breaking changes, New and Fixes. The list comes from pull request titles and bodies, so write a
title that tells a user what changed.

A pull request is a breaking change when its description has a line that starts with `Breaking:`
followed by what breaks, for example `Breaking: the owner socket moves to owner.sock`. The pull
request template has the line `Breaking: none`. Replace `none` when the change breaks people who
use LastDB, installed apps or the SDKs: a changed command, file format, socket path or API
behavior that needs action from them. The release notes copy your sentence under "Breaking changes".

Titles that start with `fix` or the `bug` label go under Fixes. Titles that start with `chore`,
`ci`, `deps`, `docs` or `refactor` go under Maintenance. Everything else goes under New.
