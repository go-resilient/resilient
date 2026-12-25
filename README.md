<!--
SPDX-FileCopyrightText: 2026 The go-resilient Authors

SPDX-License-Identifier: Apache-2.0
-->

# Resilient

<p>
  <a href="https://pkg.go.dev/github.com/go-resilient/resilient"><picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/badge/go-reference-blue.svg?logo=go&logoColor=%2300add8&mode=dark&size=sm&variant=outline"><img alt="Go Reference" src="https://shieldcn.dev/badge/go-reference-blue.svg?logo=go&logoColor=%2300add8&mode=light&size=sm&variant=outline"></picture></a>
  <a href="https://github.com/go-resilient/resilient/blob/master/go.mod"><picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/badge/dynamic/json.svg?url=https%3A%2F%2Fimg.shields.io%2Fgithub%2Fgo-mod%2Fgo-version%2Fgo-resilient%2Fresilient.json&query=%24.message&label=go&logo=go&logoColor=%2300add8&mode=dark&size=sm&variant=outline"><img alt="Go Version" src="https://shieldcn.dev/badge/dynamic/json.svg?url=https%3A%2F%2Fimg.shields.io%2Fgithub%2Fgo-mod%2Fgo-version%2Fgo-resilient%2Fresilient.json&query=%24.message&label=go&logo=go&logoColor=%2300add8&mode=light&size=sm&variant=outline"></picture></a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0"><picture><source media="(prefers-color-scheme: dark)" srcset="https://shieldcn.dev/github/go-resilient/resilient/license.svg?logo=apache&logoColor=%23d22128&mode=dark&size=sm&variant=outline"><img alt="License" src="https://shieldcn.dev/github/go-resilient/resilient/license.svg?logo=apache&logoColor=%23d22128&mode=light&size=sm&variant=outline"></picture></a>
</p>

<p align="center">
  <img src=".github/assets/gopher.svg" alt="A Go gopher in a hard hat in front of a shield, holding up a retry arrow looped around a 200 status and hugging a cache" width="280">
</p>

This library is an HTTP client for Go that retries failed requests. It has the method set of `*http.Client`, so code can
accept either through the `HTTPClient` interface, and adds opt-in resilience (circuit breaker, retry budget, rate
limiting from response headers, idempotency keys), a private HTTP cache with memory, disk and Redis backends, and
security defaults (credentials withheld from cross-origin redirects, an optional SSRF guard that can be added to a
client which already has one with `WithSSRFKeepGuard`, and inspected with `Client.SSRFProtection`). Tracing and metrics are
provided by the separate `github.com/go-resilient/resilient/otel` module, so the core module has no runtime dependencies.
Caching is opt-in: until you enable the cache with `WithETagCache` or `NewCacheTransport`, the client ignores every
cache mechanism, including `X-Cache` headers set by servers or proxies, which `FromCache` and `IsStale` never trust.

## Go Version Support Policy

This library officially supports only the latest minor version of go, which is currently **go 1.27**. Older versions of
go are not supported and are not tested. This rule applies at the time of a published release.

## Feature Support

Legend: ✅ supported, 🟡 partially supported, ❌ not supported.

The Draft column names the revision implemented for a specification which is still a draft. It is empty for a published
specification. A draft may change or be replaced before it is finalized, so support for one may change in any release.

### HTTP

| Specification                                                                                        | Status | Draft      | Notes                                                                                                                                                                                                                                                      |
| ---------------------------------------------------------------------------------------------------- | :----: | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [RFC 9110: HTTP Semantics](https://datatracker.ietf.org/doc/html/rfc9110)                            |   ✅   |            | Methods that are not idempotent are retried only with an idempotency key, with `WithRetryNonIdempotent`, after a 429 with `WithRetryRateLimited`, or when the client itself never sent the request; credentials are withheld from redirects that leave the first request's domain                                                    |
| [RFC 9111: HTTP Caching](https://datatracker.ietf.org/doc/html/rfc9111)                              |   ✅   |            | A private cache of GET responses of every storable status (404 and 301 included): freshness and heuristic freshness (opt-in), revalidation with `ETag` and `Last-Modified`, `Vary`, `max-stale`, HEAD answered from and freshening stored GETs, invalidation after unsafe requests (of every entry for the target URI, whatever headers it was stored under, through a generation record per path, so one unsafe request invalidates every query of its path; entries stored by earlier releases are fetched again once) and `only-if-cached`. Not done: storing partial (206) responses; shared-cache directives (`s-maxage`, `proxy-revalidate`, `public`/`private` for sharing) do not apply to a private cache; `must-understand` only limits storing to known status codes and does not override `no-store` |
| [RFC 5861: HTTP Cache-Control Extensions for Stale Content](https://datatracker.ietf.org/doc/html/rfc5861) |   ✅   |            | `stale-while-revalidate` and `stale-if-error`, each enabled by an option                                                                                                                                                                                  |
| [RFC 6585: Additional HTTP Status Codes](https://datatracker.ietf.org/doc/html/rfc6585)              |   ✅   |            | A 429 to a retryable request is retried after its `Retry-After`; a wait longer than the configurable limit ends the retries                                                                                                                                                                                        |
| [RateLimit header fields for HTTP](https://datatracker.ietf.org/doc/draft-ietf-httpapi-ratelimit-headers/) |   ✅   | `draft-12` | `RateLimit` (`a`, `w`, `c`), with window and quota unit from `RateLimit-Policy` (remembered per host) and only the `method` dimension of `RateLimit-Partition`; `pk` does not separate quotas. The tightest of several policies is tracked and `Retry-After` takes precedence. Legacy forms: `r`/`t` (drafts 08-11), the draft-07 dictionary, and the `RateLimit-*`, `X-RateLimit-*` and `X-Rate-Limit-*` fields |
| [The Idempotency-Key HTTP Header Field](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/) |   ✅   | `draft-09` | Keys are UUIDv4 ([RFC 9562](https://datatracker.ietf.org/doc/html/rfc9562)) and are sent unchanged on every attempt                                                                                                                                         |

### Observability

| Specification                                                                                                      | Status | Draft | Notes                                                                                                   |
| ------------------------------------------------------------------------------------------------------------------ | :----: | ----- | ------------------------------------------------------------------------------------------------------- |
| [W3C Trace Context](https://www.w3.org/TR/trace-context/)                                                          |   ✅   |       | Injected into every attempt by the `otel` module, but not into cross-origin redirect hops               |
| [OpenTelemetry Semantic Conventions for HTTP](https://opentelemetry.io/docs/specs/semconv/http/)                    |   ✅   |       | A client span per attempt and the `http.client.request.duration` histogram, from the `otel` module      |

## License

This library is licensed under the [Apache License, Version 2.0](LICENSE).

## Thanks

The mascot is based on the Go gopher, designed by [Renée French](https://reneefrench.blogspot.com/) and licensed under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
