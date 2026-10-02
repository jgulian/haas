# Testing

## Spans

Spans are how tests see inside HaaS. A span is a fault point, a trace entry and a timing at
once, so adding one is the only change HaaS needs for a test to crash, trace or time it.

- The default is `#[instrument(skip_all)]` and nothing else. The span is named after the
  function, and tests refer to it by module and function, like `thread_lease::commit`.
- Add `ret` only where a test or profile needs the return value. Today that's
  `ThreadLease::commit`, whose `Commit::Committed` lists the event IDs it wrote. On a function
  that returns a `Result`, `ret` records only the `Ok` value.
- Add `fields(thread = ...)` only on the few functions where a thread's work starts, from an
  argument the function already takes. Every span under one of them belongs to that thread.
- Adding `ret` or a field to any span needs the user's explicit approval for that span, asked
  for by name before the change is made. Approving code that happens to contain one is not
  approval.
- Use `level = "debug"` on anything that runs a timing-dependent number of times, like lease
  renewals. Determinism checks skip debug spans.
- A span goes only on a whole function that already exists, and only where a test or trace
  needs it. Never add a function, or code inside a function body, to get a span.

```rust
#[instrument(skip_all, fields(thread = lease.thread().id.0))]
async fn drive<H: Harness>(harness: &H, lease: ThreadLease, database: &Database) -> Result<()> {
```

A span created inside a spawned task has no parent, so it belongs to no thread. That's fine
when the spawned work starts at a function that sets `thread` itself.
