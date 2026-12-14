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
| `MaxLocks` | 10000 | locks the `MemLS` the `Handler` makes holds; a LOCK past it gets 503; negative for no limit |
| `MaxLockTimeout` | 1 hour | the longest lock granted; negative allows `Infinite` |
| `MaxXMLBytes` | 1 MiB | bound on PROPFIND, PROPPATCH and LOCK bodies (413 past it) |
| `AllowPropfindInfinity` | false | lets PROPFIND list a whole tree (Depth infinity, or no Depth header); refused with 403 otherwise |
| `MaxPropfindResponses` | 100000 | responses one PROPFIND answers with before it stops with a 507 inside the 207; negative for no limit |
| `Logger` | none | told of each request answered with a 5xx, and why |
| `Principal` | none | names who sends a request; a lock token then counts only from the principal that took the lock |
| `Offload` | none | runs the `FileSystem` work off the goroutine serving the request (see below); unset, it runs there |
| `ReadOnly` | false | serves OPTIONS, GET, HEAD and PROPFIND only; every other method, LOCK included, gets 405, and OPTIONS reports `DAV: 1` |
| `Hide` | none | says which member names are hidden: a path through one gets 404, a COPY or MOVE to one 403, and PROPFIND and listings leave them out |
| `MaxPutBytes` | `DefaultMaxPutBytes`, 10 GiB | bounds a PUT body: a larger Content-Length gets 413 at once, and a streamed body past it is given up and answered 413 at once; negative means no bound |
| `NoListing` | false | answers GET and HEAD of a collection 403 rather than with an HTML listing |
| `OnPut` | nil | called once when each PUT that reached its temporary file ends: the name, the body bytes taken, and nil or the error it ended with (the disk's, or the upload given up: its body failed, it passed `MaxPutBytes`, or `Offload` refused it); for metrics |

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

## Offloading the FileSystem work

On fib's server a handler runs on a worker that must not block, and a `FileSystem` on a disk does
block. `Handler.Offload` hands the work elsewhere, such as a bounded pool of goroutines:

```go
h := &webdav.Handler{Prefix: "/dav", FileSystem: dir, Offload: func(work func(error)) {
	if !pool.TrySubmit(func() { work(nil) }) {
		work(errPoolFull) // answered 503, with Retry-After
	}
}}
```

`Offload` calls `work` once: with nil on a goroutine that may block (never the caller's), or with an
error, from anywhere, when it cannot run it, a pool that is full or a job that waited too long, and
the request is then answered 503 Service Unavailable with `Retry-After`, the error given to
`Logger`. `Offload` itself must not block. The request is retained until `work` has run. With it set:

- every `FileSystem` and `File` call runs in `work`: the `If` header's entity-tag lookups, OPTIONS,
  GET, HEAD, PROPFIND, LOCK and every change, and every `LockSystem` call when `LockSystem` is set;
  only requests refused before anything is looked up (a bad prefix, a reserved name, an unknown
  method), and UNLOCK with the `Handler`'s own `MemLS`, are answered where they arrive;
- a change that waits for another's namespace hold goes on through `Offload` once its holds are
  free, and gives them back if it is refused;
- a streamed PUT body is copied as it arrives and written by one piece of `work` at a time; while
  more than 1 MiB waits for the disk the body is held (`Context.HoldBody`), so a disk slower than
  the client paces the client and an upload holds at most about 2 MiB; a refusal in the middle
  answers 503 and removes the temporary file;
- PROPFIND walks the tree one resource at a time and writes its Multi-Status with `WriteNoWait`;
  while the client is behind it gives `work` back and goes on, in new `work`, when `OnWritable`
  reports room, so a slow reader holds no goroutine of the pool. A refusal then ends the body with
  a 503 response for the request's URL. (This pacing applies without `Offload` too, the walk then
  going on on the goroutine `OnWritable` runs on.)
- GET and HEAD of a file settle preconditions and the range as `http.ServeContent` does, without
  reading the file, then send it with `Context.SendFile` when it is an `*os.File` or wraps one, as
  `Dir`'s do (sendfile(2) on HTTP/1), and otherwise read it 32 KiB at a time in `work`, paced by
  `WriteNoWait` and `OnWritable`. A request for several ranges is answered with the whole file
  (RFC 9110, 14.2 allows it) rather than a multipart body.

## Performance

Medians of five runs on the benchmark host (AMD Ryzen 7 7800X3D, 16 threads,
`-benchtime 300ms`): a 1 MiB PUT through the Handler, inline on the serving
goroutine and offloaded to a four-goroutine pool (what the pool hop per
gathered piece costs), and `MemLS` at growing lock counts.

| Path | Per op | Allocs/op |
| --- | --- | --- |
| PUT 1 MiB, inline | 628 µs (1.67 GB/s) | 169 (3.4 MB) |
| PUT 1 MiB, offloaded | 669 µs (1.57 GB/s) | 228 (4.6 MB) |
| MemLS Lookup, 10 / 1,000 / 100,000 locks | 96 / 102 / 95 ns | 3 (152 B) |
| MemLS Create+Unlock, 10 / 1,000 / 100,000 locks | 823 / 838 / 888 ns | 17 (792 B) |

A lookup stays flat as the lock count grows by four orders of magnitude, the
path index doing its job; a lock's create and release grows only with the
expiry heap's depth. Offloading a 1 MiB PUT costs 6% more time and a little
more memory than inline, the price of the pool hop the tests of the offload
path pay for; the PUT itself allocates about three times its payload.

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
`getlastmodified`, `creationdate`, `supportedlock`, `lockdiscovery`, and the quota properties of
[RFC 4331](https://www.rfc-editor.org/rfc/rfc4331), `quota-available-bytes` and `quota-used-bytes`,
which only a PROPFIND that names them gets (not `allprop` or `propname`, as RFC 4331 asks).

- `creationdate` (RFC 3339) is there when the file system knows it: a `FileInfo` that implements
  `CreationTimer`, else the birth time in `Sys()` on macOS and the BSDs and the creation time on
  Windows. `Dir` gets it on Linux through statx (Linux 4.11 on, on file systems that record it);
  `MemFS` records it.
- The quota properties come from a `FileSystem` that implements `QuotaFileSystem`. `Dir` reports
  the file system's free space (to an unprivileged user) and used space, the same for every
  resource, as Apache's mod_dav_fs does: statfs on Unix, `GetDiskFreeSpaceEx` on Windows, none on
  NetBSD.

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

The check and the change are one step. A method that changes the tree (PUT, DELETE, MKCOL, COPY,
MOVE, PROPPATCH) first takes a namespace hold, inside the `Handler`, on the names it touches, and
only then evaluates `If`, confirms the locks and makes the change; it gives the hold back once it
has answered, which for a PUT whose body streams is when its last piece has been written. A LOCK
takes a hold on its root too before it grants the lock, so no lock can be granted on a resource,
or above it with depth infinity, while a change there is under way, and no two changes of one
name overlap:

- a hold is exclusive on what the method changes (deep for DELETE, MOVE and the destination of
  COPY or MOVE), and shared on the collection a member is added to or removed from and on the
  source of a COPY; LOCK holds its root shared (deep for depth infinity) and the parent it may
  create an empty resource in. Shared holds do not wait for one another, so concurrent LOCKs and
  concurrent PUTs of different members of one collection go on side by side;
- GET, HEAD, PROPFIND and OPTIONS take no hold and never wait for a write;
- a request takes all its holds at once or none, so COPY and MOVE, which touch two names, cannot
  deadlock; one that must wait queues in order, holding no goroutine (the request is retained and
  goes on, on a goroutine of its own, once its holds are free), and a request that would overlap
  one already queued queues behind it, so writes are not starved;
- the holds are indexed by name, costing the depth of the name whatever else is held, and the
  mutex guarding them is never held across `FileSystem` calls.

The holds belong to one `Handler`: two `Handler`s serving the same tree, or servers sharing a
`LockSystem`, do not see each other's. A `LOCK` granted on one server is checked by a change on
another only when that change looks the locks up, so one already past its check finishes, as it would
had it ended just before the lock.

A `LockSystem` kept on other servers can fail. It implements `LookupErrer`, whose `LookupErr` the
`Handler` calls in `Lookup`'s place, and wraps `ErrLockSystemUnavailable` in the errors its other
methods return when it cannot be reached. The `Handler` then answers 503 with `Retry-After` rather
than serve a change as if nothing were locked: every change, LOCK, a refresh and UNLOCK. GET and
PROPFIND are still served, `lockdiscovery` showing no locks; the locks of a resource deleted or
moved while it fails are left to expire, which is told to `Logger`.

With `Principal` set, each lock records the principal that took it, and its token counts as
submitted only in that principal's requests (RFC 4918, 6.4): from anyone else a change to the
locked resource answers 423 as if the token were missing, and an UNLOCK or refresh of the lock
answers 403. The `If` header itself is evaluated as before, whoever sends it. Unset, a token counts
from anyone who submits it.

## Backends

- **`Dir`** reaches its directory through `os.Root`, so no name, `..` or symbolic link, gets
  outside it; a link that leads out answers 403. PROPFIND and COPY do not descend into a linked
  collection, so a link cycle cannot make them endless.

  `Dir` keeps dead properties in sidecar files: those of `/a/b.txt` in `/a/.davprops/b.txt`, those
  of the root in `/.davprops/.davprops`, as JSON, each written to a temporary file and renamed into
  place. Every name that starts with `.davprops`, in any case, is reserved: listings leave it out
  and a request for it gets 403. The properties move with MOVE, are copied with COPY and go with
  DELETE; a PUT over a file keeps them, and a new resource never inherits those of one deleted
  before it. Setting `Win32LastModifiedTime` (namespace `urn:schemas-microsoft-com:`, which the
  Windows Mini-Redirector sets after an upload, with `Win32CreationTime` and
  `Win32FileAttributes`) also sets the file's modification time.
  `Dir.Sub(name)` serves a directory of a `Dir` as the root of a `FileSystem` of its own, for a
  server that gives every user a home: it shares the `Dir`'s `os.Root` and sidecar properties,
  opens nothing and does no I/O, so the directory must be made first; its root can be neither
  deleted nor moved, and `Close` of a `Sub` does nothing.
- **`MemFS`** is a tree in memory with dead properties, for tests and throwaway trees.
- Your own: implement `FileSystem` and `File` (`*os.File` is one); a `File` that also implements
  `DeadPropsHolder` keeps dead properties. Names given to a `FileSystem` are always absolute and
  clean.
- **`MemLS`** keeps locks in memory; implement `LockSystem` to share them between servers. It
  indexes locks by the path of their roots, so a lookup costs the depth of the name (and, deep, the
  locked part of the subtree below it) rather than the number of locks, and it expires them through
  a heap ordered by expiry, so expiring costs only the locks that expire. A `LockSystem` keeps
  `LockDetails.Principal` as given and finds a lock by its token with `Get`. `MemLS.SetMaxLocks` changes
  its bound while it is in use (a server that keeps its locks across config reloads), and `Len` counts
  its live locks.

## Conformance

[litmus](https://github.com/notroot/litmus), as Debian and Ubuntu package it, passes every suite (basic, copymove, props,
locks, http: 104 tests) on a `MemFS` and on a `Dir`. The CI job `webdav-litmus` runs it
(`FIB_WEBDAV_LITMUS=1 go test -run TestLitmus ./webdav/` with litmus on the PATH).

The same job drives real clients against a `Dir` and a `MemFS`
(`FIB_WEBDAV_CLIENTS=1 go test -run TestClients ./webdav/` with both on the PATH):

- **rclone** (webdav backend, v1.60 as Debian packages it): `copy` of a tree with spaces, `%`,
  non-ASCII names, an empty file and a 3 MiB one, `check --download`, `lsf -R`, `cat`, server-side
  `copyto`, `moveto` and `move` of a tree, `deletefile`, `mkdir`, `rmdir`, `purge`;
- **cadaver**, scripted: `mkcol`, `put`, `get`, `propset`, `propget`, `propnames`, `lock`,
  `discover`, `unlock`, `copy` and `move` (the property follows both), `ls`, `rm`, `rmcol`.

davfs2 is not run: it mounts, which a CI container cannot without privileges. Checked by hand
(2026-12-01, macOS 27): `mount_webdav` against a `Dir` mounts, and mkdir, writing, a 2 MB copy
compared byte for byte, rename, a recursive copy, extended attributes (kept by the client as `._`
AppleDouble files) and deletion all work; it sends no PROPPATCH. Windows Explorer was not tried;
`TestDirWin32Props` sends the PROPPATCH it sends after an upload.

## Decisions pending review

- **`Offload` is one func, `func(work func(error))`**, not a pool type or an `Executor`
  interface: a pool of the caller's, with its bound, its timeout and its 503, adapts to it in a
  line, and nil keeps the old behaviour. The `Handler` retains the request around `work`, so the
  pool needs to know nothing of fib's `Context`.
- **With `Offload`, a request for several ranges gets the whole file** (200), so that every file
  goes out by `SendFile` or a paced pump, never through `ServeContent`'s multipart pipe and its
  goroutine. Without `Offload`, GET still goes through `ServeContent` as before.
- **A streamed PUT holds its body past 1 MiB waiting for the disk** (a constant, not a field): at
  most about 2 MiB per upload, one buffer being written and one gathering.
- **PROPFIND is paced by `OnWritable` whether or not `Offload` is set**, rather than by a `Write`
  that waits; the walk became an iterator (`walker`) for it, with the same order and the same
  handling of links and errors.
- **`MaxLocks` defaults to 10000** for the `MemLS` a `Handler` makes, a change for those who
  relied on no limit (negative restores it); a `MemLS` made with `NewMemLS` has none unless its
  `MaxLocks` is set. A LOCK past it answers 503 with `Retry-After: 60`.

- **A read-only `Handler` reports `DAV: 1`**, not `1, 2`, since it refuses LOCK: macOS Finder and
  Windows then mount it read-only rather than failing their first LOCK.
- **`Hide` hides from view, not from the tree.** Hidden members still belong to their
  collection, so a DELETE, COPY or MOVE of the collection takes them along, as a DELETE of a
  directory with dotfiles in it does on a local disk.
- **`NoListing` answers 403**, as nginx's `autoindex off` does, rather than 405: the method is
  allowed on the collection's files, and a 405 would have to carry an Allow header that lists
  GET for them.
- **A streamed PUT past `MaxPutBytes` is answered 413 at once**, before the client has sent the
  rest, and the rest is discarded as fib discards an unread body.

- **`Dir` keeps dead properties in `.davprops` sidecar files, not extended attributes.** Sidecar
  files work the same on every OS (Windows included) and every file system, stay inside `os.Root`,
  and need no system calls the standard library lacks (macOS's xattr calls would need libc
  trampolines). The costs: names starting with `.davprops` are reserved (403); a MOVE renames the
  resource and then its sidecar file, so a crash in between loses the properties (a new resource
  never picks up a stale one); a PROPFIND reads one small file per resource that has properties.
- **A PUT over a file keeps its dead properties**, as Apache does; a file renamed over another
  through `Dir.Rename` takes the other's properties when it has none of its own (an upload written
  to a temporary file keeps them too), and replaces them when it has.
- **`Win32LastModifiedTime` also sets the file's modification time** (best effort: a failure
  still answers 200 and keeps the property); `Win32CreationTime` is only kept.
- **`creationdate` is an optional interface on `os.FileInfo`** (`CreationTimer`) with a fallback to
  `Sys()`, so a custom `FileSystem` can supply it without a new method on `FileSystem`. On Linux
  `Dir` asks statx for it, opening the resource with `O_PATH` through the root, once per resource
  a PROPFIND reports it for, which `allprop` does. What should be measured, by a benchmark task:
  PROPFIND Depth 1 `allprop` on a `Dir` collection of thousands of files, Linux, before and after
  (statx plus a sidecar lookup per member).
- **The quota properties report the whole file system**, the same for every resource, as
  mod_dav_fs does, rather than the space a collection's tree uses; NetBSD has none.
- **Lock timeouts are capped at one hour** by default, `Infinite` and a missing `Timeout` included,
  so that a client that vanishes cannot hold a lock forever; `MaxLockTimeout < 0` lifts the cap.
- **A lock token is accepted from anyone who submits it unless `Handler.Principal` is set**: the
  package does no authentication, so only a `Principal` hook, fed by the authentication in front of
  it, lets it check that the submitter is the lock's owner (RFC 4918, 6.4). With one, another
  principal's token does not count as submitted (423 on a change), and its UNLOCK or refresh answers
  403 rather than 409 or 412, telling that the lock exists; principals are compared as strings, ""
  (anonymous) included. Every state token in the `If` header that is not negated counts as
  submitted, not only those in the list that held.
- **Check-then-act is made atomic by a namespace lock in the `Handler`**, not by a `Confirm` in
  the `LockSystem` as `x/net/webdav` does, so that the hold also covers a streamed PUT that
  finishes after the handler returns, and COPY and MOVE take both names at once. `LockSystem` gained
  `Get` (a lock by its token, for `Principal`) and `LockDetails` gained `Principal`; a
  `LockSystem` of your own must add `Get`. The holds are per `Handler`, so they do not order changes
  made through another `Handler` or server on a shared `FileSystem` or `LockSystem`.
- **A change waits for a conflicting one rather than failing**, however long it takes: a LOCK, a
  MOVE or a DELETE of a collection waits for a streamed PUT below it to finish (or fail). Reads never
  wait. A waiting request whose client goes is dropped as its turn comes. There is no timeout of
  its own: the server's request timeouts bound the PUT being waited for.
- **The namespace holds and `MemLS` each take one mutex** for every change and every lock lookup;
  the work under it is now bounded by the depth of names, not by the number of locks or requests.
- **GET on a collection answers an HTML listing** rather than 405.
- **`getcontenttype` is by file extension**, `application/octet-stream` otherwise, and GET sends the
  same, rather than sniffing content, which would read every file a PROPFIND lists.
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
- **ETags tell every write apart where the backend can**: an `os.FileInfo` that implements `ETager`
  gives its own (`MemFS`'s carries a version that every change takes); otherwise the ETag is the
  modification time and size, with the inode on Unix. A `Dir` gives every file it writes a
  modification time of its own when it closes it: now, to the microsecond, or a microsecond after
  the last one it gave, whichever is later. The file system's own time is too coarse for that (a
  jiffy on Linux), and a PUT's new file can take the inode the file it replaced freed, so without
  it two writes of one size in quick succession could share an ETag, and an `If` or `If-Match`
  naming the first would still hold. On a file system that keeps times coarser than a microsecond
  (FAT, HFS+) they still can. New content therefore never keeps the `Win32LastModifiedTime` of
  what it replaced as its modification time, though the property is kept; a COPY keeps both.
- **`Dir.Sub` is a view, not a `Dir` of its own on `os.Root.OpenRoot`**: it holds no descriptor,
  so a server with a home per user does not hold one per user, and it shares the `Dir`'s property
  lock and write stamps, so the `Dir` and its `Sub`s may serve the same files at once. It does not
  make its directory, which is I/O its caller runs where it may block.

- **`OnPut` takes the name, not the `Context`**: it may be called after the request is over, when
  the upload is given up because its client went, and the `Context` is then another request's.
