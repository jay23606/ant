---
id: 191
title: "CI runs vet before the linters and the databases"
area: tooling
status: active
tags: [ci, github-actions, lint, vet, golangci-lint, staticcheck]
issues: []
related: [15, 77]
changed_by: []
code: [.github/workflows/pr-ci.yml, Makefile]
tests: []
---

# 191. CI runs vet before the linters and the databases

**In short:** PR CI runs `make build` and `make vet` (go vet, antvet, antfmt -l) first. golangci-lint, staticcheck and every database job start only once vet passes, so a pull request that does not build or is laid out wrong fails in a few minutes and starts no database.

## Decision

Every job used to start together. A pull request that did not compile, or that `make fmt` would change, still ran fifteen jobs, five database containers among them, before it failed, and a contributor's pull request was often in that state.

`make vet` now holds the quick checks alone, and `make golangci` runs golangci-lint on every module. `make lint` runs both and staticcheck, as before. In CI, `vet` waits on `changes`, and `golangci`, `staticcheck`, `postgres`, `probes`, the dialects and `sqlite` wait on `vet` and run only when it passed. `deps` stays beside `vet`: it is quick, and it is not required.

A passing pull request takes longer, by about as long as vet runs, since the tests now start after it. A failing one stops sooner and costs far less.

The required checks keep their names. `lint` reads `vet`, `golangci` and `staticcheck`. `test` reads `vet` as well as `postgres` and `probes`: when vet fails, the test jobs skip, and a skip alone would otherwise pass `test`. A change to docs alone still skips every job and passes both.
