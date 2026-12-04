---
name: solid-clean-code
description: Apply SOLID principles and Clean Code practices when designing, implementing, refactoring, or reviewing code. Use for Rust changes in this repository, especially the CNPJ acquisition CLI, WebDAV downloads, SQLite catalog, ZIP validation, and ELT pipeline; also use when assessing module boundaries, error handling, testability, or whether an abstraction is justified.
---

# SOLID and Clean Code

Keep code understandable, testable, and evolvable. Apply principles to the problem; do not add abstractions, traits, files, or indirection just to demonstrate a principle.

## Workflow

1. Inspect repository instructions, neighboring modules, `Cargo.toml`, and existing conventions before editing.
2. Identify the behavior, inputs, outputs, and failure cases being changed.
3. Separate policy from I/O where practical. Keep decisions about required resources, retry eligibility, naming, and state transitions testable independently of HTTP, filesystem, ZIP, and SQLite operations.
4. Make the smallest coherent change and preserve public behavior unless asked to change it.
5. Propagate typed errors; add context at the layer that can explain the failure. Never silently discard errors.
6. Run focused validation appropriate to the change and report checks that were not run.

## SOLID in Rust

### Single Responsibility
- Keep CLI parsing, WebDAV discovery, downloads/retries, ZIP inspection, catalog persistence, and reporting in cohesive modules.
- Give functions one observable job and name it clearly. Split functions when they mix unrelated policy and I/O or their control flow becomes hard to follow.
- Avoid fragmenting short, cohesive code into tiny helpers that obscure the flow.

### Open/Closed
- Centralize expected variation as explicit data or small policy functions (resource families, transient statuses, output formats).
- Add a trait/strategy when there are multiple real implementations or a concrete test seam. Avoid speculative plugin systems.
- Keep source-specific assumptions inside the source adapter.

### Liskov Substitution
- Make each trait implementation honor the same documented behavior, error semantics, and resource lifecycle.
- Never let an implementation silently ignore Range, treat partial data as complete, swallow cancellation, or violate retry rules.
- Prefer concrete types and composition when substitutability is unnecessary.

### Interface Segregation
- Keep traits and function parameters focused on the operations a caller needs.
- Avoid broad service traits combining HTTP, storage, database, and reporting.
- Do not force test doubles to implement irrelevant methods; pass narrow capabilities or validated configuration rather than a global application context where practical.

### Dependency Inversion
- Keep high-level workflow policy independent of concrete network/filesystem details when a meaningful boundary helps testing or change.
- Use generics/traits at stable seams; wire concrete implementations at the application entry point.
- Do not abstract every dependency. Direct concrete types are clearer for a single simple implementation.

## Clean Code

- Use domain names such as `publication`, `remote_resource`, `attempt`, `partial_path`, `sha256`, and `bronze_object`. Avoid unexplained abbreviations and ambiguous booleans.
- Prefer early returns for invalid input and explicit state transitions over deeply nested conditionals.
- Centralize invariants: required names, publication format, expected columns, retry limits, and legal state transitions.
- Use enums/newtypes for meaningful states and identifiers. Avoid `String` for structured categories and ambiguous `Option` conventions.
- Return `Result` with contextual typed errors. Use `?` for propagation. Avoid `unwrap`, `expect`, `panic!`, and ignored `Result` in production paths unless a local invariant is proven and documented.
- Comment on rationale and non-obvious external behavior, not on code that already explains itself.
- Avoid mutable global state, duplicated constants, hidden I/O, and functions that both mutate persistent state and format user-facing output.
- Keep logs structured and operational. Do not log whole CNPJ records, company names, addresses, contacts, or other unnecessary source data.
- Preserve identifiers as text where leading zeros matter; never use floating point for monetary calculations.

## Project boundaries

Keep the M0 flow legible:

1. **Discovery:** request the fixed publication's WebDAV listing, parse DAV XML, validate the required allowlist, and freeze a versioned manifest.
2. **Acquisition:** stream bytes to a `.part` file on the lake volume; handle retry and Range resume explicitly; validate HTTP response and final size.
3. **Verification:** calculate SHA-256 over the full object, inspect ZIP entries, and verify CRC in a stream without extracting multi-gigabyte CSVs to disk.
4. **Promotion:** atomically promote only a verified object to immutable Bronze, then record the state in a short SQLite transaction.
5. **Reporting:** summarize execution without exposing row contents.

Rust owns processing/orchestration. ZIP and Parquet files live in lake directories mounted into Docker. SQLite is only the lake catalog, manifest, and execution control store; never put large ZIPs in SQLite BLOBs. PostgreSQL serves curated Gold in a later stage and must not enter M0 acquisition code. Docker packages/runs the application; it is not a reason to move application logic into shell scripts.

## Errors, states, and recovery

- Distinguish transient transport errors from permanent HTTP failures, invalid manifests, invalid Range responses, size mismatches, corrupt ZIPs, unknown formats, and SQLite failures.
- Retry only eligible transient failures, up to five attempts, using bounded exponential backoff with jitter.
- Model download state explicitly (for example `Pending`, `Downloading`, `Downloaded`, `Verified`, `Promoted`, `Failed`, `Quarantined`) and enforce transitions in one place.
- Resume `.part` only if remote identity and byte offset are validated. Restart safely when Range is ignored or source metadata changes.
- Never hold a SQLite transaction open during a network transfer or full ZIP scan.
- Make promotion/catalog reconciliation recoverable after interruption; rerunning a completed resource must be idempotent.
- Missing required files, unknown formats, invalid ZIPs, and failed integrity checks block a publication from being reported complete.

## Tests and review

- Test policy separately from adapters: manifest validation, retry classification, Range handling, transitions, and path derivation should use small fixtures.
- Use a local mock HTTP/WebDAV server; unit tests must not depend on the live Receita endpoint.
- Generate small ZIP/CSV fixtures for CRC, entry names, encoding, quoted delimiters, and column-width handling.
- Use temporary SQLite databases to check uniqueness, transactions, and restart reconciliation.
- Keep real multi-gigabyte downloads as explicit integration/smoke tests, never implicit `cargo test` work.
- Review for duplicated policy, mixed responsibilities, broad traits, speculative indirection, hidden side effects, vague errors, unchecked assumptions, and sensitive logging.
- Run formatting, compilation, focused tests, and required Docker checks when appropriate. Report accurately what ran.

## Completion checklist

- Does every changed module have a clear responsibility?
- Are business decisions testable without network/disk/database where practical?
- Are abstractions justified by real variation or a test seam?
- Are errors contextual and states explicit?
- Are retries bounded and limited to transient failures?
- Are partial files/crashes recoverable without corrupting Bronze or catalog state?
- Are identifiers and monetary values represented safely?
- Are logs free of unnecessary row data?
- Are validation results reported accurately?
