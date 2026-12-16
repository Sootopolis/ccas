---
paths:
  - "src/test/**"
  - "build.sbt"
---

**Tests.** `Test/parallelExecution := false` is deliberate — several suites touch process-global state or a shared schema. Within a suite ZIO Test still runs tests in parallel, so a suite sharing mutable schema or filesystem state needs `@@ TestAspect.sequential`. Fix flakes at the root; `@@ TestAspect.flaky` is not an acceptable remedy. A test of a fiber's cleanup under interruption asserts `exit.isInterruptedOnly`: `isInterrupted` also passes when the cleanup crashed. ZIO Test's `TestClock` stands still, so code under test that waits on the clock — a retry's backoff, a `sleep`, a timeout, a schedule — hangs silently: move the clock with `TestClock.adjust`, or run the test `@@ TestAspect.withLiveClock` (#622). Assert on a `ZTestLogger` entry's fields (`message()`, `annotations`), never on the `LogEntry` itself: printing one on failure recurses through its fiber refs and kills the test runner instead of failing the test (#648).
