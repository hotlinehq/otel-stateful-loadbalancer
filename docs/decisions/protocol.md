# Protocol decisions

1. **OTLP over HTTP first, gRPC later (Peter, 2026-12-09, Q7).** Senders, receivers and fence calls use OTLP over HTTP, as spec rule 4 says. gRPC is possible later: `ring-version` as gRPC metadata, the guard as a gRPC middleware in the Collector extension (the core has no gRPC), "unavailable" in place of 503. It would double the guard's tests, so it waits. Revisit if a user's receivers accept only gRPC.
