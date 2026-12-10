# svcbase

[![ci](https://github.com/emmansun/svcbase/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/emmansun/svcbase/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/emmansun/svcbase.svg)](https://pkg.go.dev/github.com/emmansun/svcbase)
[![Go version](https://img.shields.io/github/go-mod/go-version/emmansun/svcbase)](https://github.com/emmansun/svcbase/blob/main/go.mod)
[![License](https://img.shields.io/github/license/emmansun/svcbase)](LICENSE)

Shared Go building blocks for Go services. The first tenants are the Azure
Monitor exporter, the panic boundary that three services each carried their own
copy of, the process lifecycle they had each solved differently, the
dependency-health port two of them had drifted on, the span/metric plumbing
all three ran, the config-agent client, where one service's port was the
complete one, and three runtime primitives - a fixed worker pool, a bounded
cache with its registry, and an ordered bounded fan-out - that start here
because they are infrastructure rather than any service's vocabulary.

Module path: `github.com/emmansun/svcbase`.

## Layout

```
platform/cache                    bounded fetch-through cache, name registry, bounded metrics
platform/cmsconfig                config-agent client: descriptors, token, fetch, flatten, expand, reload
platform/fanout                   ordered bounded fan-out with per-item outcomes, and fail-fast abort
platform/health                   dependency-health port: bounded cached checks, critical gating
platform/httpdep                  one outbound HTTP attempt as one client span, at the call site or in a RoundTripper
platform/inflight                 bounded tracker pairing a client's start and terminal events into one span
platform/lifecycle                probe state (Manager) and reverse-order close list (Steps)
platform/logging                  structured JSON logs with deep redaction, span and request correlation
platform/safecall                 panic boundaries: Do (this goroutine), Await (bounded wait)
platform/telemetry                the operation a span belongs to, and the Go runtime gauges
platform/telemetry/azuremonitor   Azure Monitor envelope exporter (traces + metrics)
platform/workpool                 fixed workers draining one bounded queue, each pass yielding its rest
```

Which side a new package lands on: an instrumentation that speaks one
protocol's vocabulary sits at the top level, next to the concern it serves -
`httpdep` for net/http, `inflight` for a client's start and terminal events.
`telemetry` holds what is protocol-agnostic, the operation a span belongs to and
the runtime gauges, plus the exporter under it. Moving one of a pair without the
other would split it.

`logging` writes the record and `telemetry` decides where records go: the
handler redacts by construction and bridges each record to whichever logger
provider the process installed, so the two package paths stay independent and a
service that never enables export still gets its stdout log. The bridge follows
the span it was written inside: a record in a sampled span is exported, one in a
span the sampler dropped is not, and a record outside any span is exported
because the log is then the only signal. stdout keeps every record either way.

Each package keeps the API its callers already use. Extraction is a move, not a
rewrite: the tests that shipped with the code came along and still pin the same
behaviour.

## Access rule

No package may live under `internal/`. Go forbids a module outside the tree of an
`internal` directory from importing it, so a package here is reachable only if its
path is reachable: `github.com/emmansun/svcbase/platform/telemetry/azuremonitor`,
never `github.com/emmansun/svcbase/internal/...`.

## Local development

The consuming services require a published version, and a local `go.work`
overrides it with this directory so a change can be tried before it is tagged:

```sh
go work init ./app ../service-a/app ../service-b/app ../service-c/app
```

`go.work` and `go.work.sum` are development-only and are ignored by both this
repository and the services.

## Releasing

Tag `vX.Y.Z` on `main`; consumers bump their `require` line. Because the packages
are consumed by three services, a breaking signature change needs all three
updated in the same round - prefer adding rather than changing.

## Scope policy

Belongs here:

- Cross-cutting runtime concerns with no service knowledge: telemetry export,
  panic boundaries, draining, logging and redaction, generic caches and pools,
  HTTP observability, error classification.
- Code that is already identical, or a strict superset, across services.

Does not belong here:

- Anything shaped by one service: BSON documents and collection names, the typed
  `Config` struct or its environment-variable prefix, HTTP response envelopes and
  legacy quirks, deployment assumptions such as whether indexes may be created.
- Two designs for the same concern. Resolve the design first; do not import both
  world views into the library.
- Any tenant name. No product, company, network or customer name appears here, in
  code, comments or documentation - not even as an example or a test fixture. The
  module names the concern; the services name themselves. A provenance note says
  "the two request-serving services", not which ones.

## Provenance

`platform/telemetry/azuremonitor` was moved out of the three services in
December 2026. Two deliberate edits were made while it moved: the
`TestOTelSDKVersionMatchesGoMod` guard now reads this module's `go.mod`, and the
linker-stamp path in the `sdkversion.go` comment names this module. Each service
passes the same path in its `-ldflags`, so the `:ext<version>` marker keeps
working.

`platform/telemetry` was the identical half of three copies. The operation
tracer is the version the two request-serving services had already converged on
- an operation is resolved when a span starts, and a served request that learns
its route while it runs stamps the final name as it ends - and the third
service's shorter version behaves the same, because it registers no resolver.
The runtime gauges were byte-identical in all three. The attribute key moved
from a duplicated constant to `azuremonitor.OperationNameAttribute`, so the half
that writes the attribute and the half that reads it can no longer drift.
Building the providers out of a service's own settings stays in each service:
the export switches, the connection-string source and the log bridge still
differ, and that half is not here.

`platform/logging` was one service's copy, and two deliberate edits were made
while it moved: a bridged record whose logger has no service name falls back to
this module's own scope instead of that service's name, and the comments name
the process-wide logger provider rather than a package path inside the service. The copies had also drifted: two services carried a request correlation identifier as well - a sanitised header value kept in the context and stamped on every record - so that half came along, and a copy that never had it logs exactly as before.
What travelled is the shape - JSON on stdout, redaction by key fragment and by value marker, and inside anything logged as one value (a struct, a map, a slice, a type with its own JSON form), trace and span ids and the request correlation identifier read from the context, and the bridge to
whichever logger provider the process installed. The key fragments and secret
markers are part of that record contract, not a service's configuration, which
is why they moved with the code instead of staying behind as settings. A second service's copy carried the deeper half - walking into a struct, a map, a slice or a type with its own JSON form, under a per-attribute budget so one huge value cannot starve the record - and that layer is now part of the handler chain, ahead of the JSON marshal, so the flat union and the nested union are one implementation.

`platform/cmsconfig` is the config-agent client, and it came from the service
whose port was the complete one: it reads one directory per bound instance, takes
a client credential, fetches the configuration document, flattens the instance
credentials to `<instance>.<key>`, expands `${...}` references and swaps a
versioned snapshot behind a reload loop, and it also carries the local-file mode
and the key/length/hash diagnostic a capture is compared against. One fold came
along with the expansion because the Java runtime had it below this code rather
than inside it: a reference that no layer spells exactly is folded against the
credential layer with case and the `-`/`_` separators ignored, so a platform that
publishes `accessKeyId` still satisfies a property file that chains
`access-key-id`. Dots are not folded, exact spellings win in every layer, and
two payload keys that fold together are named as ambiguous rather than guessed
at; each lookup that needed the fold is reported, so a renamed platform field is
visible in the log instead of merely tolerated. What stayed
behind is the service's evidence, not the protocol: the consumed-key table, the
recorded descriptors and the parity test that holds the two together are that
service's acceptance check, and it now imports this package to run them.

The second consumer read the same protocol from a one-shot resolver with no
reload loop and no local mode, and it now imports this package too. What it kept
is its own policy: an off-cluster run aborts instead of resolving an empty view,
and the rule that decides which resolved leaves are secrets - and so which values
reach the scrubber - is its reading of its own credential shape, not the agent's.
That is the split the library is for: the protocol is shared, the decisions a
service makes about its own surface stay in the service.

`platform/workpool`, `platform/fanout` and `platform/cache` each arrived with one
consumer, which the scope policy allows because none of them carries a service's
vocabulary: a pool is a worker count and a queue, a fan-out is an index-ordered
join, and a cache is capacity, a TTL and a generation counter.

The pool keeps the shape its caller decides - the limit, the backlog, the log
line - and owns only the goroutines and the two queues they drain, so accepted
work can hand its remainder back without waiting on a backlog that is full by
definition. The fan-out keeps three answers to a failure or a cancellation,
because a batch that reports per item and one that abandons on its first error
cannot share a single answer; what a never-attempted slot means stays at the
call site, and every item call still goes through `safecall`. The cache keeps
the eviction and truthiness rules its callers' tests pin - an overwrite keeps
its insertion position, and a nil, false, empty string or zero number is never
cached - and adds lease ownership so a value that has to be closed is closed
exactly once, after the last holder releases it. The registry that names caches
for an operator surface, the metrics whose labels are registered names and fixed
events, and the local invalidation seam came with it.

`platform/inflight` arrived with two consumers that had each written the same
state machine: a client reports an operation as started and, later, as finished,
the two events are paired by the connection and the message identifier together
because the identifier alone repeats, the table of open spans is bounded so an
attempt whose terminal event never arrives cannot hold a span for the life of the
process, and a key the client reuses ends the earlier span rather than losing it.
What differed was policy, not structure - what a span is called, which operations
are reported under their own name, which collections are safe to name, and how
many attempts may stay open - so the package takes a `Policy` and names no
command, no collection and no peer of its own. It also takes no driver type: an
`Attempt` is a plain struct, and the two consumers keep the translation from
their driver's events into it, together with the closed sets that decide what is
safe to report. That is why importing this package adds no dependency here.

`platform/httpdep` is the one case where two services had the same dependency
and two different recordings of it: one wrapped the call site, the other wrapped
a `RoundTripper` for clients a third-party SDK owned. Both shapes are kept
because each is the only seam its caller has, and both run one attempt - the
same `<METHOD> <host>` name, the same bounded attributes, the same ending when
the body is closed - so a dependency recorded either way reads the same in the
portal. What came in with the merge: the W3C header is injected only for a
target that asks for it, an existing valid parent is never replaced, an outcome
is one of three bounded values, and no error text is recorded because net/http
puts the full URL in it.

`platform/safecall` was the union of the three copies: one goroutine boundary,
so the nil-logger fallback, the 64-character worker label and the
`outcome=unknown` field are now the same in every service.

`platform/lifecycle` is the one case where the services had two designs, not two
copies. The drain-owned `Manager`, which two of the three already shared, won,
and gained the probe state machine the third service reported readiness with, so
one type now answers `Started`, `Ready`, `Status` (with a reason) and runs the
bounded drain and idempotent duplicate-signal path. The ordered resource list
kept that service's reverse-close semantics under the name `Steps`. Exit codes,
admission gate and resource budgets stayed in the hosts that own them.

`platform/health` is the port two services had drifted on, not the surfaces they
rendered. The composer, its bounds and its cache are here (including the zero-TTL
rule: a zero TTL means no caching, never "cache for one clock tick"), and so is
the critical-dependency gating both readiness probes asked for. Each service kept
its own probe handlers (`/api/ping` bodies, path prefixes, `deephealth`) and names
these types in a local package, because the rendering reads in the surface's own
vocabulary.
