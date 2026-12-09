---
name: sut-tests
description: Shape every Go test in this repo around a SUT struct (Peter's pattern, as in Hotline). Use when writing, changing or reviewing any Ginkgo test.
---

# Tests shaped around a SUT struct

SUT means system under test: the part a test drives and checks. Here it is also a small struct that owns all setup, so each test reads in a few lines. Example: `exporter/statefulloadbalancingexporter/factory_test.go`.

**Where it applies:** every Ginkgo test. Not to fuzz tests, benchmarks, or a `DescribeTable` whose rows each call one function with a value and check what comes back (`ring/version_test.go`).

1. One `sut` per `Describe`, or per `Context` when contexts need different setups. The type is always named `<area>SUT`. When it holds a server, a goroutine or a file, close it with `DeferCleanup(sut.Close)` right after it is built.
2. The struct and its methods go at the bottom of the same file. Fields are the real parts and the fakes at the edge (an in-memory store, a manual clock, a fake receiver).
3. Builders start with `for` and give a working system with defaults: `forFactory()`, `forRingOf(3)`, `forPendingChange()`.
4. Actions and questions use the spec's words: `Propose()`, `Fence()`, `SendWithVersion(8)`, `Refused()`. Never `doStep2` or the name of an internal function.
5. Defaults live in the sut. Pass a value only when it is the point of the test. Add variants by name, the short form calling the longer one.
6. Setup errors are checked inside the sut with `Expect(err).WithOffset(1).NotTo(HaveOccurred())`, so a failure points at the test's line. Return an error only when the error is what the test checks.
7. Waiting, locking and polling live in the sut. A test never touches a mutex, a channel or a field of the sut.
8. The test body is build, act, check: usually three to eight lines, and the `Expect` lines stay in the test.
9. The sut lives in the `<pkg>_test` package and uses only the package's public API, the one production uses too. No bridge files that export inner parts for tests, and no methods added to the code only to look inside.
10. The sut checks what can be seen from outside: what its fake received, what the store holds, what a request got back.

## Review checklist

- Does every `It` read in a few lines, with no setup, error plumbing or waiting in it?
- Is there one sut per `Describe` or `Context`, with `for...` builders?
- Do sut method names say what happens in the spec's words?
