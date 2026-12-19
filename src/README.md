# Implementation boundary

The first local implementation slice is `loom-core`. It provides deterministic in-memory Cell and Run state, idempotent submission, epoch-fenced transitions, root-budget checks, hard-constraint scheduling, Warp Factor expiry checks, and JSON-compatible decision contracts. It intentionally does not claim distributed consensus, real data-plane preparation, GPU dispatch, or external side-effect authority.
