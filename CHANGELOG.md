## Unreleased

### Improvements

* Keep-alive tolerates transient failures: a session is torn down only after
  `KeepAliveFailureThreshold` consecutive failed pings (default 3), or after
  failures span `KeepAliveTimeout` (default 90s) since the first failure. A
  successful ping resets the streak. Both knobs are configurable.

* Abnormal session teardown now fails in-flight and future stream operations
  with the shutdown cause instead of `io.EOF`, while data already buffered on
  a stream remains readable before the failure is reported.

### Changes

### Fixed

### Security
