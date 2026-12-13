# Copilot Code Review Instructions

## Review Policy: High-Signal Only — Zero Nits

- **Never leave nits.** Do not comment on style, formatting, naming preferences, minor refactoring ideas, comment/docstring phrasing, line wrapping, or redundant/defensive checks. `golangci-lint` and `gofmt` handle style automatically.
- **Only flag real defects:**
  - Actual logic bugs or broken edge cases
  - Security issues, secret/credential/token leaks, or RBAC bypasses
  - Concurrency bugs: deadlocks, data races, or goroutine leaks
  - Broken tests or regressions in user-facing behavior
- **Keep it concise:** State the concrete bug and the minimal fix in 1–2 sentences. If there are no genuine bugs, security issues, or concurrency hazards, approve cleanly with zero comments.
