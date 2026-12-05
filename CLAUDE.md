# fib

The development rules below are loaded into every session and bind every change here.

@docs/rules.md

In short: clean up after every development, test and benchmark run (rule 1): binaries, test
binaries, copies, worktrees, containers and temporary files, here and on the benchmark host, whose
disk every session shares.

**Feature tasks run only the basic CI tests** (rule 2): no load tests, benchmarks, A/B
comparisons, profiles or stress runs, here or on the benchmark host, unless the user asks for one in
that task. Benchmarks are the maintainer's separate tasks (HTTPArena and the like); a feature task
says in its report what should be measured.

<!-- wd2law:begin -->
## wd2law project management
- Project state is in `.wd2law/`; change it only via the `wd2law` CLI and never read it wholesale. Start or resume work with `wd2law context`.
- Work on tasks inside a session: `wd2law session start <task>`; before pausing or when context is long: `wd2law session checkpoint -m "progress" --next "next step"`.
- Finished task: `wd2law done`, then clean up what it lists; hand off: `wd2law save`. Details: the `wd2law` skill.

### Project rules
- Public API is a contract: no breaking change without a decision record and a version bump.
- Every exported symbol has a doc comment and a test; run `go test -race ./...` before done.
- Keep dependencies minimal; adding one needs a `wd2law decide` record.
- Update CHANGELOG/README examples when behavior changes.
- Conventions: branch `main`; build `go build ./...`; test `go test -race ./...`
<!-- wd2law:end -->
