# WebDAV

[中文](webdav.zh-CN.md)

Package [`webdav`](../webdav) serves WebDAV ([RFC 4918](https://www.rfc-editor.org/rfc/rfc4918))
on fib's HTTP server, classes 1 and 2, over HTTP/1.1, HTTP/2 and HTTP/3 alike. It has no
dependency outside the standard library; its design follows `golang.org/x/net/webdav` (a
`FileSystem`, a `LockSystem`, a `Handler`), but the code is its own.

## Use

```go
dir, err := webdav.NewDir("/srv/dav") // or webdav.NewMemFS()
if err != nil { ... }
defer dir.Close()

r := fibhttp.NewRouter()
r.Mount("/dav", &webdav.Handler{Prefix: "/dav", FileSystem: dir})
```

`Handler` is a `fibhttp.Handler`, so it is served directly, mounted on a `Router` or wrapped in
middleware (an auth middleware in front of it is the usual setup: the package does no
authentication). `Prefix` is taken off each request's path and put back on every `href` it answers
with; a request outside it gets 404.

| Field | Default | What it does |
| --- | --- | --- |
| `Prefix` | none | URL path the tree is served under |
| `FileSystem` | required | the tree: `Dir`, `MemFS`, or an implementation of your own |
| `LockSystem` | a `MemLS` | where locks are kept |
| `MaxLockTimeout` | 1 hour | the longest lock granted; negative allows `Infinite` |
| `MaxXMLBytes` | 1 MiB | bound on PROPFIND, PROPPATCH and LOCK bodies (413 past it) |
| `AllowPropfindInfinity` | false | lets PROPFIND list a whole tree (Depth infinity, or no Depth header); refused with 403 otherwise |
| `MaxPropfindResponses` | 100000 | responses one PROPFIND answers with before it stops with a 507 inside the 207; negative for no limit |
| `Logger` | none | told of each request answered with a 5xx, and why |

PUT bodies come through fib's request body handling: a body up to `Config.MaxBodyBytes` (16 MiB by
default) arrives whole and is written at once; with `Config.StreamRequestBody` a larger one is
written to the file piece by piece through `Context.OnBody` as it arrives, never held in memory.
GET and HEAD go through `http.ServeContent`, so ranges, `If-None-Match` and `If-Modified-Since`
work, and a `Dir` file is sent by sendfile(2) on HTTP/1.

## Methods

| Method | Notes |
| --- | --- |
| OPTIONS | `DAV: 1, 2`, `Allow` for what the resource is |
| GET, HEAD | files by `ServeContent`; a collection answers a small HTML listing |
| PUT | 201 or 204 with the new `ETag`; 409 without a parent; `Content-Range` refused (400) |
| DELETE | Depth infinity only |
| MKCOL | 415 with a body, 405 over an existing resource, 409 without a parent |
| COPY, MOVE | `Destination` (same host and prefix, else 502), `Overwrite`, `Depth` 0 or infinity for COPY; dead properties are copied |
| PROPFIND | Depth 0 and 1; infinity (also what no Depth header means) only with `AllowPropfindInfinity`, else 403 `propfind-finite-depth`; `allprop`, `propname`, `prop`; 207 Multi-Status, streamed |
| PROPPATCH | dead properties, all or nothing: a protected property gets 403 and the rest 424 |
| LOCK | exclusive and shared write locks, Depth 0 or infinity, `Timeout`, refresh by an empty body with the token in `If`; a LOCK of an unmapped URL creates an empty file (201) |
| UNLOCK | `Lock-Token` must name a lock on the resource, else 409 |

Live properties: `resourcetype`, `displayname`, `getcontentlength`, `getcontenttype`, `getetag`,
`getlastmodified`, `supportedlock`, `lockdiscovery`.

## PROPFIND on large trees

A PROPFIND's 207 Multi-Status is written as the walk produces it, never built whole in memory:

- Collections are read 256 members at a time (`Readdir(256)`) and listed in the order the
  `FileSystem` gives them: by name on a `MemFS`, as the OS lists them on a `Dir`. The walk is depth
  first and keeps one collection open per level it is down.
- The body is gathered in a 32 KiB buffer. A body that never outgrows it is answered whole, with a
  `Content-Length`, as before. A larger one streams (chunked on HTTP/1.1, DATA frames on HTTP/2 and
  HTTP/3), paced by the client: a write waits while 64 KiB are queued for it, so a slow reader holds
  the walk rather than memory.
- A member's dead properties are read, which on a `FileSystem` other than `Dir` opens it, only when
  the request asks for one (`allprop`, `propname`, or a `prop` naming anything other than the `DAV:` live properties).
- `MaxPropfindResponses` caps the responses: past it the walk stops and the body ends with a
  response for the request's URL whose status is `507 Insufficient Storage`, with
  `<D:error><D:number-of-matches-within-limits/></D:error>`, the way RFC 5323 (2.4) and RFC 6578
  (3.6) mark a truncated result. That is the same whether the body had begun to stream or not.
- An error before anything is sent answers the request with its status (404, 403, 500...), as
  before. Once the 207 header has gone out the status cannot change: an error then (a collection
  that cannot be opened or listed, a member whose properties cannot be read) ends the body, well
  formed, with a last response for the resource where the walk failed, carrying the error's status
  and a `responsedescription` of `PROPFIND stopped here: ...`; a 5xx is also given to `Logger`.
  That resource's href may then appear twice, once with its properties and once with the error. A
  client that cannot be written to, or a cancelled request, just stops the walk.

## Locks and the If header

Every method evaluates the `If` header (tagged and untagged lists, `Not`, state tokens and entity
tags): a header in which no list holds answers 412. A method that changes a resource then needs the
token of every lock on it submitted in the header, else it answers 423 with a
`lock-token-submitted` error naming the lock's root:

- a lock covers its root, and everything below it when its depth is infinity, resources created
  later included;
- removing or adding a member of a collection (DELETE, MOVE away, PUT, MKCOL, COPY or MOVE into
  it) also needs the token of a lock on the collection itself, depth 0 included, since such a lock
  guards its membership;
- DELETE and MOVE take with them the locks rooted at the resource and below it.

## Backends

- **`Dir`** reaches its directory through `os.Root`, so no name, `..` or symbolic link, gets
  outside it; a link that leads out answers 403. PROPFIND and COPY do not descend into a linked
  collection, so a link cycle cannot make them endless. `Dir` keeps no dead properties.
- **`MemFS`** is a tree in memory with dead properties, for tests and throwaway trees.
- Your own: implement `FileSystem` and `File` (`*os.File` is one); a `File` that also implements
  `DeadPropsHolder` keeps dead properties. Names given to a `FileSystem` are always absolute and
  clean.
- **`MemLS`** keeps locks in memory; implement `LockSystem` to share them between servers.

## Conformance

[litmus](https://github.com/notroot/litmus), as Debian and Ubuntu package it, passes every suite (basic, copymove, props,
locks, http: 104 tests) on a `MemFS`, and basic, copymove and http on a `Dir`. Its props and locks
suites fail on a `Dir` only where they set dead properties. The CI job `webdav-litmus` runs it
(`FIB_WEBDAV_LITMUS=1 go test -run TestLitmus ./webdav/` with litmus on the PATH).

## Decisions pending review

- **`Dir` keeps no dead properties**: PROPPATCH on it answers 403 for each property, as
  `x/net/webdav`'s `Dir` does. Storing them in sidecar files or extended attributes was left out;
  a `FileSystem` of your own can add it through `DeadPropsHolder`.
- **Lock timeouts are capped at one hour** by default, `Infinite` and a missing `Timeout` included,
  so that a client that vanishes cannot hold a lock forever; `MaxLockTimeout < 0` lifts the cap.
- **A lock token is accepted from anyone who submits it**: the package does no authentication, so
  it cannot check that the submitter is the lock's owner (RFC 4918, 6.4). Every state token in the
  `If` header that is not negated counts as submitted, not only those in the list that held.
- **GET on a collection answers an HTML listing** rather than 405.
- **`getcontenttype` is by file extension**, `application/octet-stream` otherwise, and GET sends the
  same, rather than sniffing content, which would read every file a PROPFIND lists.
- **No `creationdate`**: the `FileSystem` interface has no creation time to report.
- **COPY stops at the first failure** with that error, rather than a 207 listing each member that
  failed; a streamed PUT whose connection fails leaves what was written.
- **PROPFIND Depth infinity is refused by default** (`AllowPropfindInfinity` false) with 403 and
  `propfind-finite-depth` (RFC 4918, 9.1), as Apache's mod_dav does by default; so is a PROPFIND with
  no Depth header, which RFC 4918 treats as infinity. A missing resource is still 404 first. Clients
  (litmus, Finder, Windows, davfs2, rclone) list collection by collection with Depth 1.
- **`MaxPropfindResponses` defaults to 100000**, and a PROPFIND past it is truncated with a 507
  response for the request's URL inside the 207, rather than refused: once the listing streams its
  status cannot change, and the cap bounds the time and work one request takes, not its memory,
  which streaming bounds already.
- **A PROPFIND that fails after its 207 has begun to stream** ends the body well formed with an
  error response for where it failed (see "PROPFIND on large trees"), rather than cutting the
  connection or stream so that the client sees an incomplete body: fib's handler API has no way to
  abort a response, and a well-formed body lets the client keep what it got.
- **PROPFIND lists members in the `FileSystem`'s order**, no longer sorted by name, since sorting
  needs the whole collection in memory; `MemFS` sorts its own listings.
