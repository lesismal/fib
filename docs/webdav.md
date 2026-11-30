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
| `Logger` | none | told of each request answered with a 5xx, and why |

PUT bodies come through fib's request body handling: a body up to `Config.MaxBodyBytes` (16 MiB by
default) arrives whole and is written at once; with `Config.StreamRequestBody` a larger one is
written to the file piece by piece through `Context.OnBody` as it arrives, never held in memory.

Writes are all or nothing. PUT writes its body into a temporary file beside the target and renames it
over the target only once the whole body has been written, so a failed or aborted upload leaves the
old content and a GET meanwhile reads the old content whole; the temporary file is removed on any
failure, a dropped connection included. COPY builds its copy under a temporary name and MOVE renames;
with `Overwrite: T` the existing destination is moved aside and removed only once the new one is in
place, and moved back if that fails, so a failed COPY or MOVE leaves the destination as it was and no
half-made copy. A file over a file is one atomic rename. Temporary names start with `.fib-webdav-`:
such names are reserved, answer 403 to every request, and are left out of listings, PROPFIND and
COPY.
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
| PROPFIND | Depth 0, 1 and infinity (the default); `allprop`, `propname`, `prop`; 207 Multi-Status |
| PROPPATCH | dead properties, all or nothing: a protected property gets 403 and the rest 424 |
| LOCK | exclusive and shared write locks, Depth 0 or infinity, `Timeout`, refresh by an empty body with the token in `If`; a LOCK of an unmapped URL creates an empty file (201) |
| UNLOCK | `Lock-Token` must name a lock on the resource, else 409 |

Live properties: `resourcetype`, `displayname`, `getcontentlength`, `getcontenttype`, `getetag`,
`getlastmodified`, `supportedlock`, `lockdiscovery`.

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
  failed; nothing of the copy is left, and the destination is as it was.
- **Atomic writes go by temporary name and rename** through the `FileSystem` interface, so they work
  on any backend: a file over a file is one `Rename` (atomic on `Dir` and `MemFS`); otherwise, or if
  that `Rename` is refused, the destination is renamed aside first and removed after, which is safe
  but leaves a moment in which the destination is missing.
- **Names starting with `.fib-webdav-` are reserved**: answered 403 for any method (also as a
  `Destination`, and an `If` list naming one never holds) and hidden from listings, PROPFIND and
  COPY, including such files that were put in a `Dir` by other means.
- **A PUT over a file keeps its permission bits** (by `Chmod`, where the `File` has it, as
  `*os.File` does) **and dead properties**, but not its owner, and it replaces a symbolic link or a
  hard link with a new file rather than writing through it. A PUT to a name whose `Stat` fails other
  than with not-exist (a link that leads out of a `Dir`) answers that error (403).
- **No fsync** before the rename: a crash may lose a PUT the server answered, as without the
  temporary file. A crash also leaves the temporary file, hidden but taking space; nothing sweeps
  them.
- **PROPFIND Depth infinity is allowed** rather than refused with `propfind-finite-depth`.
