# Contributing to AeroFlow

Start with the [setup guide](docs/getting-started.md) and the [data contracts](docs/medallion.md). Keep examples reproducible from the generator. Use synthetic inputs for bug reports. Remove paths, environment values, identifiers and object-store credentials from logs and screen captures.

## Before proposing a change

1. Describe the affected grain, key and time basis. For a correctness fix, add a small case that reproduces the failure before changing the implementation.
2. Run `make ci-check`. This verifies workflow policy, formatting, documentation links, benchmark evidence and portable packaging.
3. Run the targeted [CI stage](docs/ci.md) and then `make ci` for integration changes. Include which execution modes and fixtures you exercised. A dashboard change should also be checked at desktop and mobile widths.
4. For a performance change, compare the same synthetic input, check equivalence with multiplicity and record the environment, warm-up and repeated measurements. Keep timing assertions out of correctness tests.
5. Update the affected runbook and describe any compatibility or replay consequences. Include only reviewed assets. Avoid runtime output, screenshots of local terminals and copied dependency trees.

## Review questions

- Can a late event change an operation count or overwrite a newer correction?
- Does a held batch retain its evidence and keep invalid results out of Gold?
- Do the local and two-worker results agree, including edge cases and ties?
- Can the reader reproduce the claim with the documented command?

Review the [MIT License](LICENSE) and [third-party notices](docs/provenance.md). Only submit code and assets you have permission to share. Describe the source and terms of any new asset.
