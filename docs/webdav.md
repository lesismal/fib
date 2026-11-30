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
  collection, so a link cycle cannot make them endless.

  `Dir` keeps dead properties in sidecar files: those of `/a/b.txt` in `/a/.davprops/b.txt`, those
  of the root in `/.davprops/.davprops`, as JSON, each written to a temporary file and renamed into
  place. Every name that starts with `.davprops`, in any case, is reserved: listings leave it out
  and a request for it gets 403. The properties move with MOVE, are copied with COPY and go with
  DELETE; a PUT over a file keeps them, and a new resource never inherits those of one deleted
  before it. Setting `Win32LastModifiedTime` (namespace `urn:schemas-microsoft-com:`, which the
  Windows Mini-Redirector sets after an upload, with `Win32CreationTime` and
  `Win32FileAttributes`) also sets the file's modification time.
- **`MemFS`** is a tree in memory with dead properties, for tests and throwaway trees.
- Your own: implement `FileSystem` and `File` (`*os.File` is one); a `File` that also implements
  `DeadPropsHolder` keeps dead properties. Names given to a `FileSystem` are always absolute and
  clean.
- **`MemLS`** keeps locks in memory; implement `LockSystem` to share them between servers.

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
- **A lock token is accepted from anyone who submits it**: the package does no authentication, so
  it cannot check that the submitter is the lock's owner (RFC 4918, 6.4). Every state token in the
  `If` header that is not negated counts as submitted, not only those in the list that held.
- **GET on a collection answers an HTML listing** rather than 405.
- **`getcontenttype` is by file extension**, `application/octet-stream` otherwise, and GET sends the
  same, rather than sniffing content, which would read every file a PROPFIND lists.
- **COPY stops at the first failure** with that error, rather than a 207 listing each member that
  failed; a streamed PUT whose connection fails leaves what was written.
- **PROPFIND Depth infinity is allowed** rather than refused with `propfind-finite-depth`.
