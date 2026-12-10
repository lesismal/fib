# BitTorrent

[中文](bittorrent.zh-CN.md)

The [`bittorrent`](../bittorrent) packages are the BitTorrent protocols on fib: bencoding, .torrent
files and magnet links (v1, v2 and hybrid), trackers over HTTP and UDP in both roles, the peer wire
protocol with its extensions and Message Stream Encryption, uTP and the mainline DHT, and a client
that downloads and seeds with all of them. Each is wire compatible with the clients in use
(libtorrent, Transmission, anacrolix/torrent), which [`bittorrent/interop`](../bittorrent/interop)
checks against libtorrent-rasterbar, anacrolix/torrent, anacrolix/dht, libutp and opentracker. Like the rest of fib they depend on nothing but the standard library: SHA-1,
SHA-256, RC4 and ed25519 come from it, and the 768-bit Diffie-Hellman of MSE is `math/big`.

## Packages

| Package | What it is | On |
| --- | --- | --- |
| [`bencode`](../bittorrent/bencode) | Bencoding with `encoding/json`-style struct tags, `RawMessage`, an in-place and a streaming `Decoder` | — |
| [`metainfo`](../bittorrent/metainfo) | .torrent files v1, v2 and hybrid, info hashes, piece and file layout, piece verification (SHA-1 and SHA-256 merkle), a `Builder`, magnet links | — |
| [`tracker`](../bittorrent/tracker) | HTTP(S) and UDP tracker clients, BEP 12 tiers, and one `Server` for both protocols over a replaceable `Store` | fib/http, fib UDP |
| [`peer`](../bittorrent/peer) | The peer wire protocol: a codec without I/O, and a `Server` of torrents whose `Conn`s run on fib TCP or any `net.Conn` | fib TCP, `net.Conn` |
| [`peer/mse`](../bittorrent/peer/mse) | Message Stream Encryption (MSE/PE) without I/O, and over a `net.Conn` | — |
| [`utp`](../bittorrent/utp) | uTP (BEP 29) with LEDBAT: `Mux` without a socket, `Socket` on a fib UDP binding | fib UDP |
| [`dht`](../bittorrent/dht) | A mainline DHT `Node` without a socket, or on a binding of its own | fib UDP |
| [`bittorrent`](../bittorrent) | The client: `Client`, `Torrent`, `File`, a streaming `Reader`, file or memory `Storage` ([details](#client-package-bittorrent)) | all of the above, on an engine of its own |
| [`interop`](../bittorrent/interop) | A module of its own with the interop tests, never a dependency of fib | — |

## One port for TCP and UDP

A BitTorrent client listens on one port number: TCP for peers, and on UDP, uTP peers, the DHT and
its UDP tracker client's replies. The UDP parts own no socket, so they can share one, told apart by
a datagram's first byte:

| First byte | Protocol | Test |
| --- | --- | --- |
| `0x01`–`0x41` (type and version 1) | uTP | `utp.IsUTP` |
| `'d'` (a bencoded dictionary) | DHT | `dht.Node.HandleDatagram` claims it |
| `0x00` (the high byte of an action 0–3) | UDP tracker reply | `tracker.IsUDPReply`, `tracker.UDPClient.HandleDatagram` |

`utp.Socket` reads the port: it hands uTP to its `Mux` and everything else to the function
`OnOther` sets; the DHT and the tracker client send through `Socket.WriteTo`. The `Socket` is also
a `net.Listener`, so `peer.Server.Serve` takes the peers that arrive over uTP, while the same
`peer.Server` is the `fib.Handler` of the TCP binding on the same port number:

```go
peers := peer.NewServer(peer.Config{Encryption: mse.Prefer})
engine, err := fib.New(fib.DefaultConfig(), fib.Binding{Addr: ":6881", Handler: peers}) // TCP peers
go engine.Run()

sock, err := utp.Listen(engine, "udp", ":6881", utp.Config{})
go peers.Serve(sock) // uTP peers
node, err := dht.New(dht.Config{Send: func(to netip.AddrPort, b []byte) { _ = sock.WriteTo(b, to) }})
trk := tracker.NewUDPClient(tracker.UDPClientConfig{
	Send: func(to netip.AddrPort, b []byte) error { return sock.WriteTo(b, to) },
})
sock.OnOther(func(from netip.AddrPort, b []byte) { // on the fib worker, b valid until it returns
	if !node.HandleDatagram(from, b) {
		trk.HandleDatagram(from, b)
	}
})
```

## bencode

`Marshal` and `Unmarshal` map bencoding onto Go values as `encoding/json` does: struct tags
`bencode:"key,omitempty"` and `bencode:"-"`, keys written sorted, integers range-checked into every
int and uint kind, `bool` as 0 or 1, byte strings into `string`, `[]byte` or arrays such as an info
hash `[20]byte`. Decoding into `any` gives `int64`, `string`, `[]any` and `map[string]any`. A value
of the wrong type is skipped and reported after the rest is decoded.

`RawMessage` keeps a value's bytes exactly as they arrived, which an info hash needs: it is the
hash of the info dictionary as encoded in the file. `Lookup(torrent, "info")` finds those bytes
without decoding anything, `Split` and `Valid` walk values.

Syntax is always strict (no leading zeros, no `-0`, nothing after the value), and `Limits`
(`MaxDepth` 256, `MaxSize` 64 MiB) bound hostile input. Unsorted and repeated keys are accepted by
default, the last one winning, because real torrents have them; `Decoder.Strict` requires the
canonical form. `NewBytesDecoder` decodes in place: with `NoCopy`, `[]byte` and `RawMessage` alias
the input, and `InputOffset` says where the next value starts, which a ut_metadata message (a
dictionary followed by raw data) needs. `NewDecoder` streams from an `io.Reader`.

## metainfo

`Parse` and `Load` read v1 (BEP 3), v2 and hybrid (BEP 52) torrents, keeping the info dictionary's
bytes for `InfoHashV1` (SHA-1) and `InfoHashV2` (SHA-256). They reject what a client must not
trust: file paths that could escape the download directory, clashing paths, piece hashes that do
not match the length, hybrid torrents whose v1 and v2 file lists disagree, and wrong piece layers.

`Info.FileList` gives the files in order with their offsets, BEP 47 padding files included; in a
v2-only torrent each file starts on a piece boundary. `PieceSize`, `PieceSegments` and `Segments`
map pieces and byte ranges onto files. `VerifyPiece` checks a piece against the v1 SHA-1, the v2
merkle tree (through the file's piece layer, or its pieces root for a file of one piece), or both;
`MerkleRoot`, `PadHash`, `LayerRoot` and `VerifyProof` are the helpers BEP 52's hash requests need.

`Builder` hashes an `fs.FS` (`Build`) or a path (`BuildPath`) into a v1, v2 or hybrid torrent, with
trackers (BEP 12), web seeds (BEP 19), DHT nodes (BEP 5) and the private flag (BEP 27).
`BuildContext` and `BuildPathContext` stop with `ctx.Err()` once their context is done, looking at
it between files and every megabyte hashed. A build's memory does not grow with the files: it
folds a v2 file's 16 KiB leaf hashes into their piece's root as the next piece starts, keeping one
piece's leaves and 32 bytes per piece (the piece layer it outputs), where keeping every leaf until
the file ended took 2 GiB for a 1 TiB file.
`ParseMagnet` and `Magnet.String` handle magnet links (BEP 9): `xt=urn:btih:` in hex or base32,
`urn:btmh:` for v2, `dn`, `tr`, `ws`, `x.pe`, `so` (BEP 53) and `xl`.

## tracker

The clients:

- `HTTPClient` announces and scrapes through a fib/http `Client`, which brings HTTPS, keep-alive
  and HTTP/2. It reads compact and dictionary peer lists (BEP 23), `peers6` (BEP 7), failure and
  warning messages, interval and min interval, the tracker id and `external ip` (BEP 24).
- `UDPClient` speaks BEP 15 without a socket: it sends through `UDPClientConfig.Send` and is handed
  replies through `HandleDatagram`, so it shares the client's UDP port. `ListenUDPClient` gives it
  bindings of its own instead. It keeps each connection ID for its minute and retransmits after
  15 × 2^n seconds (`Timeout`, `Retransmits`), and sends BEP 41 URL data.
- `Client` picks one of the two by URL scheme; `Tiers` announces through the tiers of an
  announce-list as BEP 12 says (shuffled once, a tracker that answers promoted, tracker IDs kept).

`Server` is a tracker on both protocols at once over one `Store`: `ServeHTTP` is a fib/http handler
(the last path segment starting with `announce` or `scrape`, a passkey path segment before it), and
`UDP()` is the `fib.Handler` of UDP bindings. Its UDP connection IDs are an HMAC-SHA256 of a secret,
the minute and the client's address, valid one to two minutes, so it keeps no state per client.
`MemoryStore`, the default `Store`, keeps 64 shards, bounds torrents, peers per torrent and peers
in all, expires peers after `PeerTTL`, and hands out random peers (a random start and a coprime
stride), only leechers to a seeder. `MemoryStore.Range` lists the torrents with their `Stats`,
one shard locked at a time, and `SetConfig` changes the bounds and `PeerTTL` while it serves,
keeping the swarms. For private trackers, `ServerConfig.AllowInfoHash` is an
allow-list and `Authorize` sees each request's `Auth`: remote address, URL (BEP 41 data over UDP)
and passkey (`?passkey=` or `/<key>/announce`).

```go
srv := tracker.NewServer(tracker.ServerConfig{})
engine, err := fib.New(fib.DefaultConfig(),
	fib.Binding{Addr: ":6969", Handler: fibhttp.NewHandler(srv)},
	fib.Binding{Network: "udp", Addr: ":6969", Handler: srv.UDP()})
```

## peer and mse

The codec has no I/O: `AppendHandshake` and `ParseHandshake` with `Reserved` for the extension bits
(`SetExtended`, `SetDHT`, `SetFast`, `SetV2`) and `NewPeerID` for an Azureus-style peer ID; a
`Parser` that takes the stream in pieces of any size and yields each `Message`, a piece's block
aliasing the input when it arrived whole; `AppendMessage`. Messages cover BEP 3 (and `port`,
BEP 5), the Fast extension (BEP 6: suggest, have all, have none, reject, allowed fast, with
`AllowedFastSet`), the extension protocol (BEP 10: `ExtendedHandshake`), ut_metadata (BEP 9:
`MetadataMessage`, and `MetadataAssembler`, which checks the SHA-1 or SHA-256 and returns the parsed
`metainfo.Info`), ut_pex (BEP 11: `Pex`, and `PexState` for the deltas to send and the rate of
those received) and the hash request, hashes and hash reject messages of BEP 52. `Bitfield` is a
set of pieces.

A `Server` is the protocol of a set of torrents (`AddTorrent`, `RemoveTorrent`). As the
`fib.Handler` of a TCP binding it handshakes each connection, MSE or plaintext as
`Config.Encryption` allows, and hands it to the `Torrent` whose info hash the peer asked for: v1, or
v2 truncated, with a hybrid's v1 handshake upgraded to v2 when the peer sets the v2 bit. `Dial`
connects out on fib, `Open` over a `net.Conn`, `ServeConn` and `Serve` take incoming ones over any
`net.Conn` or `net.Listener` (uTP's). Each is a `Conn` whose `Handler` hears the handshake
(`OnHandshake`), each message (`OnMessage`) and the close (`OnClose`), and optionally
`OnWritable` (`WritableHandler`).

A `Conn` tracks choking, interest and the requests outstanding: `Request` keeps up to the peer's
`reqq` (and `Config.MaxRequests`, 64) in flight, aware of choking and allowed-fast pieces, and
without the Fast extension a choke drops them. It sends keepalives every two minutes and closes
after three of silence. What a handler sends from its callbacks goes out in one write when it
returns; `Congested` and `OnWritable` pace uploads by what waits for the socket, and `HoldReads`
stops reading from the peer while the handler's own work backs up. Over a `net.Conn`,
one goroutine reads and another writes, so that neither side ever waits on the other's reading.

Package `mse` is MSE/PE: 768-bit Diffie-Hellman, RC4 with the first 1024 bytes dropped, both
roles. `Initiator` and `Receiver` are the handshakes without I/O; `KeyTable` finds the torrent
(SKEY) a receiver is asked for in O(1); `Client` and `Server` run them over a `net.Conn`. `Policy`
is `Allow` (default: plaintext preferred, encryption accepted), `Prefer` or `Require`; a receiver
also recognizes a plaintext handshake.

## utp

uTP (BEP 29) is a reliable byte stream over UDP with LEDBAT congestion control, wire compatible
with libutp, which Transmission, older libtorrents and anacrolix/torrent (through go-libutp) use.

- `Mux` is uTP without a socket: the connections of one UDP port, keyed by peer address and
  connection ID. `HandleDatagram(from, b)` takes a datagram and reports whether it was uTP; the
  acknowledgements and packets it causes wait for `Flush`, which the caller calls once per burst
  read, so a burst is answered with one acknowledgement per connection and one batch. `Dial`
  starts a connection; a `Mux` is a `net.Listener` of those peers start (`Accept`, `AcceptUTP`).
- `Socket` is a `Mux` on a fib UDP binding: its `OnDatagrams` hands each burst of a peer's
  datagrams to the `Mux` and answers it with one batch (`sendmmsg` on Linux), it dials from the
  same port (`DialContext`, `DialAddrPort`), and passes what is not uTP to `OnOther`. `Listen`
  adds one to a running engine, or `NewSocket` and `Attach` make one the handler of a binding of
  `fib.New`. `utp.Dial` and `utp.DialContext` dial from a binding of their own.
- `Conn` is a `net.Conn` with deadlines, plus `CloseWrite`, `RTT` and `Stats`.

The protocol follows libutp's: version 1 headers, SYN, DATA, STATE, FIN and RESET, its
connection-ID rule, 16-bit sequence numbers with wraparound, selective acknowledgements both ways,
fast retransmission on three duplicate acknowledgements or a SACK three packets past a hole,
retransmission timeouts from the smoothed RTT with backoff (`MinRTO` 500 ms), LEDBAT with libutp's
delay histories (`TargetDelay` 100 ms), the advertised window as the reader's free buffer, Nagle-like
coalescing of small writes (`NoDelay` turns it off), keepalives every 29 s, and FIN with eof_pkt.
Past libutp, a connection also detects loss by RACK and probes the tail (RFC 8985): libutp sends no
selective acknowledgement while it has data to send, so a transfer both ways would otherwise find
each loss only by a timeout. Packets are a fixed 1400 bytes (`PacketSize`); there is no path MTU
discovery and no clock-drift penalty.

## dht

A `Node` is a mainline DHT node (BEP 5): a routing table of k-buckets (K = 8) split around its own
ID, with good, questionable and bad nodes (15 minutes), a replacement cache per bucket, a ping
before a questionable node is evicted, and a refresh of quiet buckets. Only nodes that answered a
query of ours enter it, at most one per public IP. It answers ping, find_node, get_peers and
announce_peer (with implied_port), sample_infohashes (BEP 51) and BEP 44 get and put of immutable
and mutable (ed25519) items. Tokens are bound to the asker's IP and valid 5 to 10 minutes; announced
peers are kept 30 minutes (`PeerTTL`) and items two hours, bounded by `MaxTorrents`,
`MaxPeersPerTorrent` and `MaxItems`; queries are rate-limited per source IP (`QueryRate`).

Its lookups are Kademlia's iterative ones, `Alpha` (3) queries in flight: `FindNode`, `GetPeers`
(peers handed to a callback as they arrive), `Announce` (then announces to the K closest that gave a
token), `Get`, `GetMutable` and `Put`; `Ping` and `SampleInfohashes` ask one node. `Bootstrap`
starts from `Config.Routers` (`DefaultRouters` when nil) and nodes added by `AddNodes` or
`AddTorrentNodes`; `State` saves the ID and routing table across a restart. A mutable `Put`
carries `Item.Cas` when it is set, BEP 44's compare and swap: a node stores the put only if the
sequence number it holds is that one, so a writer that gets an item, changes it and puts it back
with the sequence number it got does not overwrite a newer item another writer stored in between.

BEP 42: the ID is derived from the external address when known (`Config.PublicIP`, or by vote of
the `ip` key of responses), and `Config.EnforceNodeID` keeps nodes whose IDs do not match their
addresses out of the table. BEP 43: `Config.ReadOnly` queries but answers nothing. BEP 32: a `Node`
is of one address family; `Config.IPv6` makes one that speaks `nodes6`, and a client on both runs
two.
`Config.Filter`, with the meaning of `fib.Binding.Filter`, leaves the addresses it refuses alone:
their datagrams are dropped unread, and they enter no routing table and are left out of lookups,
`AddNodes`, and the nodes and values of responses.

`New` makes a `Node` that sends through `Config.Send` and is fed by `HandleDatagram`, which claims
datagrams that begin with `'d'`; `Listen` runs one on a binding of its own. Timers are
`time.AfterFunc`: one per query in flight, and one that maintains the node every few seconds.

```go
node, err := dht.Listen(engine, ":6881", dht.Config{})
err = node.Bootstrap(ctx)
n, err := node.Announce(ctx, infoHash, 0, true, func(peers []netip.AddrPort) {
	// connect to peers
})
```

## Client (package bittorrent)

A `Client` is one fib engine (its own, or a shared one) and one port: TCP for the peer wire protocol (a `peer.Server`), and
UDP shared by a `utp.Socket`, a `dht.Node` and a `tracker.UDPClient`, as in
[One port for TCP and UDP](#one-port-for-tcp-and-udp). Its `Config` zero value is a working client:
it stores in the working directory, listens on `:6881` (`DefaultListenAddr`; a zero port picks one
free for both TCP and UDP), and speaks TCP, uTP, MSE, the DHT, PEX, local service discovery and
trackers, each of which a `Disable*` field turns off.

```go
c, err := bittorrent.NewClient(bittorrent.Config{DataDir: "downloads"})
defer c.Close()
t, err := c.AddMagnet("magnet:?xt=urn:btih:...", nil) // or AddTorrent, AddTorrentFile
<-t.GotInfo()                                         // the info dictionary, from peers
r := t.Files()[0].NewReader()                         // io.ReadSeekCloser: streams as it downloads
defer r.Close()
_, err = io.Copy(w, r)
<-t.Done()
```

- **Torrents** come from .torrent files (v1, v2, hybrid) or magnet links (ut_metadata; `so=` selects
  files). `AddOptions` start one paused, in sequential order, with file priorities, extra peers and
  trackers, or on a storage of its own. A `Torrent` has `GotInfo`, `Done` and `Removed` channels,
  `State` and `Err`, `Start`, `Pause`, `Stop` and `Remove(deleteData)`, `SetSequential`,
  `SetFilePriority` (`PriorityNone`, `Low`, `Normal`, `High`), `AddPeers`, `Files`, `Stats`, `Peers`,
  `Trackers`, `Sources`, `WebSeeds`, `Recheck`
  and `NewReader`. `Config.OnEvent` hears metadata, checked, piece verified, hash failed, completed,
  peer connected, disconnected and banned, seed limit, state changes and errors, in order. The
  queue of events waiting while `OnEvent` runs is bounded (`Config.EventQueue`,
  `DefaultEventQueue` = 4096): past it piece and peer events are dropped, the oldest first, the
  others never; an `EventDropped` (with `Dropped`, the count) follows the events taken when some
  were dropped, and `Client.DroppedEvents()` counts them all. A `Reader`'s `Close` may come from
  any goroutine: it ends a `Read` waiting for a piece, which returns `net.ErrClosed`, without
  waiting for it.
- **Storage** is a `Storage` (`ReadAt` and `WriteAt` by file index, `Close`): files below
  `DataDir` (`NewFileStorage`, paths made safe for the operating system by `SanitizePath`, BEP 47
  padding never written) or memory (`NewMemoryStorage`). What storage holds when a torrent is added
  is hash-checked, so an interrupted download resumes.
- **Fast resume** skips that check: `Torrent.ResumeData()` returns a small versioned bencoded
  blob (the info hashes, the bitfield of the pieces had, and each file's size and modification
  time from the storage, which must be a `StatStorage`; both built-in storages are), and
  `AddOptions.Resume` takes it back on `AddTorrent`, `AddTorrentFile` or `AddMagnet` (applied once
  the info dictionary arrives). Pieces it lists whose files all still match are had without
  hashing; pieces in a file whose size or modification time changed are hash-checked; pieces in a
  missing file, and pieces the blob does not list, are neither read nor had. A blob that does not
  decode, is of another torrent or of a newer version, or storage that is not a `StatStorage`,
  is reported as an `EventError` whose `Err` wraps `ErrResumeData`, and the storage is checked in
  full. `ResumeGen()` changes whenever a piece is had (or a piece taken as had by `Seed` passes or
  fails its check): save when it differs from the last save,
  and once more after `Stop` or `Client.Close`. `ResumeData` errs before the info dictionary and
  while the torrent checks its storage (keep the blob saved before).

  ```go
  data, _ := t.ResumeData()           // after t.Stop(), or when t.ResumeGen() moved
  os.WriteFile(resumePath, data, 0o644)
  // on restart:
  t, _ = c.AddTorrentFile(torrentPath, &bittorrent.AddOptions{Resume: data})
  ```

  Like libtorrent's, it trusts the stamps: content changed in place with the same size and
  modification time is not seen, and the pieces taken as had are served to peers without being
  verified again (a peer that gets a bad piece fails its own check and may ban this client).
- **Seed mode** (`AddOptions.Seed`) is for a torrent just made from the files its storage holds
  (`metainfo.Builder`), which would otherwise be hashed twice: every piece is taken as had, with
  no check and no storage read when the info dictionary is known (`EventChecked` is still emitted,
  and the torrent seeds at once). Each piece is checked on the disk pool the first time a block of
  it is to be served; one that fails (or cannot be read) is no longer had, the request is rejected,
  an `EventHashFailed` is emitted (with the error in `Err`), the torrent leaves seeding and
  downloads that piece like any other. `Stats.Trusted` counts the pieces not checked yet;
  `ResumeData` lists them apart (`trusted`), so a torrent added again with its resume data keeps
  checking them on first serve. With a magnet link it applies once the info dictionary arrives.
  `Seed` with `Resume` is refused with `ErrSeedResume`. A `Reader` reads unchecked pieces as they
  are.

  ```go
  b := metainfo.Builder{Version: metainfo.Hybrid}
  mi, _ := b.BuildPath(dir)
  t, _ := c.AddTorrent(mi, &bittorrent.AddOptions{Seed: true}) // no second hashing pass
  ```
- **Recheck** (`Torrent.Recheck()`) checks a running torrent's data again, after its files were
  changed or restored behind the client's back, keeping its connections, priorities, limits and
  counters. The torrent is in `StateChecking` until an `EventChecked`, then downloading or seeding
  as its pieces say, or paused or stopped again if it was (a stopped torrent's storage is opened for
  the check and closed after it). Every piece had becomes unchecked, as in seed mode, and the check
  hashes them in order on the disk pool, one job per piece: a piece that fails or cannot be read is
  no longer had (`EventHashFailed`, counted in `HashFails`) and is downloaded again once the check
  ends; a piece not had that passes becomes had and is announced with `have`. Peers keep the pieces
  they were told of, since the protocol cannot take a `have` back: a request for a piece not reached
  yet checks that piece first, and one for a piece lost is rejected (or, without the Fast
  extension, not answered). Nothing is requested during the check; blocks already asked for are
  taken. `Stop` or `Remove` interrupts it (`EventChecked` with `Err` = `ErrRecheckInterrupted`; the
  pieces not reached stay unchecked, checked when first served and listed so in resume data); a
  `Recheck` while a check runs (the first one included) checks again once it ends; `ResumeData`
  errs during it. It errs before the info dictionary, and on a removed torrent or one in
  `StateError`.
- **Disk pool**: storage is never read or written, and no piece is hashed, on a fib worker (or on
  the goroutine reading a uTP connection). `Config.DiskWorkers` goroutines (GOMAXPROCS, at most
  `DefaultMaxDiskWorkers` = 8) take the jobs from one queue: a received block is copied into its
  piece's buffer, and once the piece's last block is in, the piece is checked from that buffer on
  the pool and, when it passes, written in one write per file it covers (data that fails is never
  written; a v2 piece whose layer is not known yet is written and checked from storage once it
  is); a piece that found no room for a buffer has each block copied into a pooled buffer and its
  write queued, and is read back and checked once its last block lands. An upload's reads run
  there, one job per peer at a time of up to 16 blocks, still paced by `Congested`, `OnWritable`
  and `UploadRate`; so do the answers to BEP 52 hash requests and the check of a fetched piece
  layer. The piece buffers held and the bytes waiting to be written are each bounded by
  `Config.DiskQueueBytes` (`DefaultDiskQueueBytes`, 64 MiB): a piece reserved past the first bound
  goes without a buffer, and past the second the connections that sent the bytes stop reading
  (`peer.Conn.HoldReads`, which is `fib.Connection.HoldReads` or a paused reading goroutine) until
  half has been written. `Stop`, `Remove` and `Close` close a storage only once the reads and writes
  under way are over; those still queued are dropped.
- **Picking and requests**: a peer reserves a piece and is asked for its 16 KiB blocks in order,
  then for the next piece's, rather than the picker running again for every block; its pipeline
  (the peer's `reqq`, at most `peer.DefaultMaxRequests` = 64 blocks) is refilled once at most half
  of it is outstanding, the requests going out together. A new piece is chosen by priority (file
  priorities, sequential mode and the windows of open `Reader`s, the nearest piece most urgent;
  readahead 4 MiB by default, `SetReadahead`), then rarest first with random ties, the first 4
  pieces at random. The picker reads an index of the pieces to download, by priority and then by
  how many peers have each, kept up to date as have, bitfield and have-all messages arrive and
  peers close, so a pick does not scan the pieces. A peer that chokes this side, closes, or sends
  nothing for 60 s (snubbed: its requests go to others) gives up its pieces, whose blocks not
  received any peer takes; pieces a `Reader` waits for are never reserved, so every peer that has
  them helps. When priorities change, each peer looks for a better piece at its next request. In
  endgame a block goes to a second peer and the slower request is cancelled.
- **Verification**: SHA-1 for v1, the merkle tree for v2. A v2-only magnet's torrent fetches its
  piece layers with BEP 52 hash requests, and the client answers peers' hash requests from the
  layers it has. A hybrid torrent added from a magnet link has no layers in its info dictionary:
  the client computes them from the data on the disk pool (a job of up to 4 MiB at a time) once
  the download completes, or a check finds the data complete, and from then on answers v2 peers;
  `MetaInfo()` then includes them. A hybrid's info dictionary that arrives by magnet also
  registers the other info hash, so peers of the v2 hash alone reach it. A peer that sent a whole piece
  that failed is banned; when several sent it, their blocks are compared with the good piece once
  it passes and those that sent bad ones are banned.
- **Choking**: four upload slots (`UploadSlots`) for the peers it downloads most from (that take
  most, when seeding), plus an optimistic unchoke that moves every 30 s and favours new peers
  threefold. Fast extension: have all and have none, 10 pieces allowed fast, a choked peer's
  requests rejected. Uploads pace to the socket (`Congested`, `OnWritable`) and to `UploadRate`.
- **Connections** dial uTP first, then TCP; MSE first and plaintext after a refusal
  (`EncryptionPrefer`, the default), the reverse with `EncryptionAllow`, never plaintext with
  `EncryptionRequire`; bounded by `MaxConns` (200), `MaxConnsPerTorrent` (50), `MaxHalfOpen` (32)
  and `DialsPerTick` (8), with backoff. Peers are dialed as soon as they are added (`AddOptions.Peers`,
  `AddPeers`, trackers, the DHT and the rest), and a torrent that starts dials those it knows, rather
  than at the next one-second tick; `DialsPerTick` bounds each such burst. Of two connections to
  one peer, the one the lower peer ID began is kept.
- **Peers** come from trackers (tiered, started, completed and stopped, under both hashes of a
  hybrid; completed only for a download that finished in this session, never for data that was
  complete when its check ended), the DHT (announce every 15 minutes, every minute while there are none; `PORT` both
  ways), PEX (a message a minute per peer), local service discovery (BEP 14, IPv4), a magnet's
  `x.pe`, `AddPeers` and `Config.PeerSources`; a private torrent uses its trackers alone. Web seeds
  (BEP 19) serve whole pieces through range requests on the fib/http client.
- **The DHT's state across a restart**: `Client.DHTState()` returns a small, versioned bencoded
  blob of each DHT node's ID and the nodes of its routing table (`dht.State`), and
  `Config.DHTState` takes it back on the next start: each node takes its ID from it and bootstraps
  from the saved nodes in place of `Config.DHT.Routers`, so a restart needs neither the routers nor
  the lookups through them. A state that does not decode, or is of a newer version, is reported as
  an `EventError` whose `Err` wraps `ErrDHTState`, and the nodes bootstrap from the routers as
  without it. As fast resume data is, the state is the caller's to keep: save it while the client
  runs, or after `Client.Close`.

  ```go
  state, _ := c.DHTState()
  os.WriteFile(statePath, state, 0o644)
  // on restart:
  c, _ = bittorrent.NewClient(bittorrent.Config{DataDir: "downloads", DHTState: state})
  ```
- **Trackers, sources and web seeds as they are**: `Torrent.Trackers()` returns a `TrackerInfo` per
  URL of the torrent's announce-list, in tier order (`URL`, `Tier`), with the state of its announces
  (`TrackerStatus`): `Updating`, `Last`, `Err` (nil when it answered; a `*tracker.Error` holds a
  refusal's reason), `Warning`, `Fails` in a row, `Next` (zero while the torrent does not run),
  `Interval` and `MinInterval`, `Peers` of the last answer, and `Seeders`, `Leechers` and
  `Downloaded` (-1 until known) from the last answer or scrape. The tracker that answers an announce
  is scraped once in 30 minutes at most (`Scraped`), for `Downloaded`. A hybrid's announces under its
  truncated v2 hash are in `V2`. `Torrent.Sources()` lists the peer sources (trackers, DHT, PEX, LSD,
  manual, `PeerSources`), whether each is used for the torrent, and how many of its candidates each
  found and are connected; `Torrent.WebSeeds()` gives each HTTP web seed's pieces in flight,
  failures, last error and next try. All are bounded by the torrent's own lists.
- **Seeding** pauses a torrent at `SeedRatio` or `SeedTime`; `Ban` bans an address from every torrent.
- **Limits** change while the client runs, keeping its peers: `Client.SetLimits(Limits)` replaces
  `UploadRate`, `DownloadRate`, `MaxConns`, `MaxConnsPerTorrent`, `MaxHalfOpen`, `DialsPerTick`,
  `UploadSlots`, `SeedRatio` and `SeedTime` (zero keeps its `Config` meaning: unlimited for the rates
  and seed limits, the default for the counts), and `Client.Limits` returns them. A torrent has its
  own `TorrentLimits` (`AddOptions.Limits`, `Torrent.SetLimits`, `Torrent.Limits`): `UploadRate`
  and `DownloadRate` under the client's (a byte passes both), and `MaxConns`, `UploadSlots`,
  `SeedRatio` and `SeedTime` in place of the client's; zero takes the client's, negative is no limit
  for that torrent. New rates apply within a quarter second; lowered connection limits close the
  excess peers at once, least useful first (nothing flowing either way, then snubbed, then slowest,
  then newest); a changed `UploadSlots` rechokes at once; seed limits are looked at each second.
- **Address filter**: `Config.Filter func(netip.AddrPort) bool` has the meaning of
  `fib.Binding.Filter` (true serves the peer, asked every time, never cached; IPv4-mapped addresses
  unmapped). It is the TCP binding's `Binding.Filter`, the uTP `Mux`'s `Config.Accept` (a SYN from a
  refused address gets no connection), and the DHT nodes' `dht.Config.Filter` (no answers, no
  routing table entry, no lookups through, and no peers from a refused address); and peers from
  trackers, the DHT, PEX, LSD, a magnet's `x.pe`, `AddPeers` and `PeerSources` are dropped before
  they become candidates, checked again before each dial and at the handshake. Trackers and web
  seeds are URLs and are not asked about. Open connections are not asked again until
  `Client.Refilter`, which closes those Filter now refuses (by remote or listen address), their
  handshakes in flight included, and forgets refused candidates; call it after a policy change.
  `Ban` stays separate.
- **Shared engine**: `Config.SharedEngine` serves the client on a running engine of the caller's
  instead of one of its own (`Config.Engine` is then ignored). The client adds its TCP binding and
  its UDP binding (`utp.Listen`) to it, dials, runs the DHT and the UDP tracker client, and builds
  its fib/http client (trackers, web seeds) on it; `Close` removes the two bindings (the TCP one
  with `Engine.ShutdownBinding` and a done context, which closes the connections it accepted at
  once), closes the connections it dialed and its HTTP client, and leaves the engine, its other
  bindings and their connections running. `Engine()` returns the engine in use. Several clients
  may share one engine, each on its own port. A client's own engine is `fib.DefaultConfig()`
  named `bittorrent` (16 KiB read buffer, the adaptive shared task pool, I/O pollers), unless
  `Config.Engine` says otherwise; downloading, it is as fast as fit's shared engine (64 KiB reads,
  100 workers a CPU), see [Performance](#performance).

## Performance

Downloading one 1 GiB torrent (v1, 1 MiB pieces, in `/dev/shm`) from 4 local fib seeders over
TCP, the client measured pinned to 4 CPUs and the seeders on 8 others, on fit's benchmark host
(16 CPUs, Linux 7.0), with fit's `test/btinterop/btbench` driver: medians of 3 alternating rounds,
2026-11-09. "Before" is e633fc2; "fit" is fit's `bittorrent.client` role on its shared engine;
"shared" is fib's client alone on an engine configured as fit's; anacrolix, the same day, is
for reference.

| Connections | Client | MiB/s before | MiB/s after | CPU s per GiB before | after | Peak RSS MiB before | after |
| --- | --- | --- | --- | --- | --- | --- | --- |
| plain | fib, own engine | 470 | 2687 | 2.30 | 1.16 | 168 | 48 |
| plain | fib, shared | | 2871 | | 1.15 | | 47 |
| plain | fit | 689 | 2705 | 2.28 | 1.12 | 179 | 66 |
| plain | anacrolix 1.61 | | 1030 | | 2.29 | | 1050 |
| MSE (RC4) | fib, own engine | 357 | 1308 | 3.87 | 2.70 | 139 | 43 |
| MSE (RC4) | fib, shared | | 1337 | | 2.60 | | 46 |
| MSE (RC4) | fit | 549 | 1377 | 3.67 | 2.63 | 172 | 54 |
| MSE (RC4) | anacrolix 1.61 | | 789 | | 3.82 | | 1051 |

Three things held the download back: every block took the torrent's lock and ran the picker,
which scanned every piece with a random tie-break (a quarter of the CPU, and the lock waited on
for three times the download's duration); every 16 KiB block was a write of its own, and every
piece was read back to be checked; and the first dial waited for the client's one-second tick,
which was most of the 0.68 ratio between fib alone and fit (fit's client had been running for a
while, so its tick came sooner). A CPU profile after: the piece writes (`pwrite` into tmpfs, the
kernel allocating its pages) 49%, SHA-1 30%, socket reads 16%, the torrent's message handling,
requests and picker 3%. The own engine's defaults and fit's (64 KiB reads, a pool of 100 workers a
CPU) download at the same rate, before and after, so they are unchanged.

## Interop

[`bittorrent/interop`](../bittorrent/interop) is a module of its own (`replace
github.com/lesismal/fib => ../..`), so that anacrolix/torrent v1.61.0, anacrolix/dht v2.23.0 and
go-libutp v1.5.1 are never fib's dependencies. go-libutp wraps libutp through cgo, so the module
needs cgo and a C++ compiler; it runs on Linux and macOS, not Windows. libtorrent-rasterbar 2.0.11
is driven through its Python binding (`python3-libtorrent`, `libtorrent_peer.py`), so its test
runs only with `FIB_LIBTORRENT=1`: `libtorrent.sh` runs it in a container, and the CI job installs
the package and sets the variable. It all runs in CI as the `bittorrent-interop` job, and the
network parsers of every package are fuzzed in the `fuzz-bittorrent` job.

| Package | What is checked |
| --- | --- |
| metainfo | fib's v1, v2 and hybrid torrents read the same in anacrolix (info hashes, files, pieces roots, `ValidatePieceLayers`); anacrolix's torrents parse the same in fib and their pieces verify; v1 info dictionaries are byte-identical where the file orders agree; anacrolix's test torrents, libtorrent's v2 and hybrid ones among them, read from its module directory (skipped when absent); magnet links round-trip |
| tracker | anacrolix's tracker client announces to and scrapes fib's HTTP and UDP servers on 127.0.0.1 and ::1, with a passkey through BEP 41; fib's clients announce to anacrolix's HTTP and UDP tracker servers; by hand, fib's clients announce to and scrape opentracker (Debian's package, in docker) over HTTP and UDP |
| peer, mse | over TCP, fib fetches the metadata and every piece, verified, from an anacrolix seeder: plaintext, MSE offering plaintext, and MSE with RC4 required; anacrolix, given only the info hash, downloads 3 MB from a fib seeder with default settings, RC4 forced, RC4 required on both sides and plaintext forced; fib's `mse` against anacrolix's `mse` package in both roles, the SKEY one of 100 |
| utp | fib against libutp (go-libutp) in both roles: 4 MB each way, checksummed; write, close and read to EOF; through a relay that drops 1 datagram in 20 and holds back 1 in 7, 1 MB each way |
| client, anacrolix | fib's client downloads from anacrolix's and anacrolix's from fib's, each over TCP and over uTP (go-libutp) separately, from a .torrent and from a btih magnet, with RC4 required, and hybrid torrents; fib's client finds an anacrolix seeder through a fib `tracker.Server`. anacrolix cannot add v2-only torrents, so libtorrent covers those |
| client, libtorrent | 22 of 22: each downloads from the other v1, hybrid and v2-only torrents, from .torrent files and magnets (btih; btmh for v2, whose piece layers come by BEP 52 hash requests both ways), over TCP and over uTP, with RC4 required |
| dht | 6 fib and 6 anacrolix nodes on loopback: they bootstrap from each other and hold each other in their tables, ping both ways, find_node converges, announce and get_peers both ways (explicit and implied port), anacrolix asks fib for sample_infohashes, BEP 44 immutable and mutable items both ways, and the two compute the same BEP 42 IDs for 200 addresses; by hand, fib bootstraps from the public DHT (13 s) and finds 240 peers of an Ubuntu image in 2.6 s |

```sh
cd bittorrent/interop
go test -race -count=1 -timeout 12m ./...                                    # everything (CI)
go test -race -count=1 -run 'Torrents|Magnet' .                              # metainfo
go test -race -count=1 -run Tracker .                                        # tracker
go test -race -count=1 -run TestPeer .                                       # peer, mse
CGO_ENABLED=1 go test -count=1 -timeout 300s -run TestUTP -v .               # utp, 35-65 s
go test -race -count=1 -run DHT .                                            # dht
go test -race -count=1 -run TestClient .                                     # client against anacrolix
./libtorrent.sh                                                              # client against libtorrent, needs docker
FIB_LIBTORRENT=1 CGO_ENABLED=1 go test -count=1 -run TestClientLibtorrent .  # the same with python3-libtorrent installed
./opentracker.sh                                                             # opentracker, needs docker
FIB_DHT_PUBLIC=1 FIB_DHT_INFOHASH=<40 hex> go test -run TestDHTPublic -v .   # public DHT, needs internet
```

### Upstream bugs found

- **libutp: the initiator's `fast_resend_seq_nr`.** `utp_connect` starts a connection at a random
  sequence number but leaves `fast_resend_seq_nr` at the 1 `utp_create_socket` set. For about half
  of the random start numbers that 1 then compares as ahead of every packet sent, and the
  initiator never retransmits on a selective acknowledgement, only on its retransmission timeout of
  a second or more. Through the lossy relay, libutp to libutp moved 4 MB in 45 s, against 12–16 s
  with fib at either end. Recorded in `bittorrent/interop/utp_test.go`.
- **anacrolix/dht v2.23.0: `peer_store.InMemory` never returns announced peers.** It keys peers by
  IP and decodes the key as a whole address, so what it returns has a mangled IP and port. The
  interop test gives the anacrolix servers a correct store. (anacrolix in turn rejects an immutable
  BEP 44 put without `seq`, so fib's carries `seq` 0.)
- **libutp: a lost SYN answer leaves a half-open connection for good.** libutp ignores a repeated
  SYN for a connection ID it already has, and that half-open connection never times out, so a
  dialer that only resends its SYN waits forever. fib's dialer resends once under the same ID and
  then resets and starts again under a new one; libutp may still hand its application the
  abandoned connection.
- **anacrolix/torrent v1.61.0: the connection writer can lose a wake-up.** A reason to send
  requests (an unchoke) that arrives between the writer filling its buffer and its waiting is
  dropped (`chansync.BroadcastCond`), and nothing is requested until its keepalive timer
  (`KeepAliveTimeout`, a minute) fires. A seeder with nothing more to say saw downloads stall a
  minute in 1–2% of runs; the interop tests set the keepalive to 2 s.

## BEP coverage

| BEP | Title | Status | Package |
| --- | --- | --- | --- |
| 3 | The BitTorrent Protocol Specification | full | `bencode`, `metainfo`, `tracker`, `peer`, `bittorrent` |
| 5 | DHT Protocol | full (torrent `nodes` key, `port` message and reserved bit included); the client keeps its node state across a restart (`Client.DHTState`, `Config.DHTState`) | `dht`, `metainfo`, `peer`, `bittorrent` |
| 6 | Fast Extension | full (checked against the BEP's test vectors) | `peer` |
| 7 | IPv6 Tracker Extension | full | `tracker`, `bittorrent` |
| 9 | Extension for Peers to Send Metadata Files | full (ut_metadata, magnet links) | `peer`, `metainfo` |
| 10 | Extension Protocol | full | `peer` |
| 11 | Peer Exchange (PEX) | full | `peer` |
| 12 | Multitracker Metadata Extension | full | `metainfo`, `tracker`, `bittorrent` |
| 14 | Local Service Discovery | partial: IPv4 only | `bittorrent` |
| 15 | UDP Tracker Protocol | full, client and server | `tracker`, `bittorrent` |
| 16 | Superseeding | not done | — |
| 19 | WebSeed (GetRight style) | full: `url-list` and `ws` read, whole pieces fetched by range requests | `metainfo`, `bittorrent` |
| 21 | Extension for Partial Seeds | full in the client (`upload_only` sent once nothing wanted is missing, and heeded from peers; `EventPaused` in the tracker client); the tracker server gives paused peers no special handling | `tracker`, `peer`, `bittorrent` |
| 23 | Tracker Returns Compact Peer Lists | full | `tracker` |
| 24 | Tracker Returns External IP | full | `tracker` |
| 27 | Private Torrents | full: the `private` flag, trackers alone in the client, and the server's allow-list and authorization hooks | `metainfo`, `tracker`, `bittorrent` |
| 29 | uTorrent transport protocol | full, without path MTU discovery and the clock-drift penalty | `utp`, `bittorrent` |
| 30 | Merkle Hash Torrent Extension | not done (superseded by BEP 52) | — |
| 31 | Failure Retry Extension | not done | — |
| 32 | IPv6 extension for DHT | partial: one `Node` per address family, `want` for the other family ignored; the client's IPv6 node is optional (`DHTIPv6`) | `dht`, `bittorrent` |
| 33 | DHT Scrape | not done | — |
| 35 | Torrent Signing | not done | — |
| 38 | Finding Local Data Via Torrent File Hints | not done | — |
| 40 | Canonical Peer Priority | not done | — |
| 41 | UDP Tracker Protocol Extensions | full | `tracker` |
| 42 | DHT Security Extension | full | `dht` |
| 43 | Read-only DHT Nodes | full | `dht` |
| 44 | Storing Arbitrary Data in the DHT | full | `dht` |
| 47 | Padding Files and Extended File Attributes | full | `metainfo` |
| 48 | Tracker Protocol Extension: Scrape | full, without full scrape | `tracker` |
| 51 | DHT Infohash Indexing | full | `dht` |
| 52 | The BitTorrent Protocol Specification v2 | full: torrents, handshake upgrade, hash requests asked and answered from piece layers; proofs served with `proof_layers` > 0 are not interop-tested | `metainfo`, `peer`, `bittorrent` |
| 53 | Magnet URI Extension: Select Specific File Indices | full | `metainfo`, `bittorrent` |
| 55 | Holepunch Extension (ut_holepunch) | not done | — |
| — | Message Stream Encryption (MSE/PE) | full | `peer/mse`, `peer`, `bittorrent` |

## Decisions pending review

Decided while building, recorded here for review: the question, the choice and why, and the
alternative.

### bencode and metainfo

- **Builder's default version**: hybrid, which v1-only and v2 clients both read. Alternative: v1,
  smaller and what most tools make.
- **File order**: by path components, even for v1, so a hybrid's v1 list and v2 tree agree.
  anacrolix sorts joined path strings, so `z.bin` and `z/x` come out in a different order there.
- **Hybrid padding**: a `.pad/<n>` file with attribute `p` after every file but the last that
  does not end on a piece boundary, as libtorrent does; the `x` and `h` attributes are not
  recorded, so builds are reproducible.
- **Automatic piece length**: the smallest power of two from 16 KiB that gives under 2048 pieces,
  at most 16 MiB (`ChoosePieceLength`).
- **What Builder takes**: regular files and symlinks to files; symlinks to directories, other
  special files and empty directories are skipped; a torrent of nothing is an error.
- **Parse tolerance**: keys of the wrong type outside `info` are ignored; inside it they are left
  empty and then fail validation; whitespace after the dictionary is accepted.
- **Piece layers**: missing ones are accepted (a client fetches them from peers), wrong ones are an
  error. A hybrid's `VerifyPiece` falls back to v1 when a layer is missing; v2-only returns
  `ErrNoPieceLayer`.
- **Paths**: `..`, `.`, empty components, `/` and NUL are rejected; Windows reserved names,
  backslashes and case-only clashes are left to the storage.
- **v2 single-file torrents**: only when the file tree has one entry and its key equals `name`.
- **bencode syntax**: leading zeros and `-0` are always rejected, also without `Strict`.
- **Decoding into `any`**: integers as `int64`, byte strings as `string`.
- **Limits**: `MaxDepth` 256, `MaxSize` 64 MiB for a stream; `Load` reads at most 128 MiB
  (`MaxFileSize`).
- **Magnets**: an all-zero hash is rejected; `so` is kept as ranges.
- **Builder hashes on one goroutine.** Alternative: a hashing goroutine per CPU.
- **How often `BuildContext` looks at its context**: before each file and every megabyte hashed,
  so a cancelled build stops within about a megabyte read plus the megabyte its read buffer runs
  ahead; a read of the `fs.FS` that blocks is not interrupted, since `fs.FS` takes no context.
  Alternatives: every 16 KiB block (a context lookup per block for nothing), or closing the open
  file on cancellation (not every `fs.File` unblocks a read on close).
- **Builder still keeps a v2 file's piece layer** in memory, 32 bytes per piece, since it is part
  of the result (`MetaInfo.PieceLayers`); with the automatic piece length that is under 64 KiB a
  file. Alternative: stream layers to the caller, which would change what `Build` returns.

### tracker

- **fib/http `Client`, not `net/http`**, for HTTP trackers. Alternative: a `Doer` interface either
  could satisfy.
- **`NumWant`**: 0 means the tracker's default and a negative number none (anacrolix uses -1 for the
  default).
- **A negative `Left`** (unknown size) is sent as `MaxInt64`.
- **The server records only the source address**; the `ip`, `ipv4`, `ipv6` parameters and the UDP
  IP field count only with `TrustIPParam`, so the tracker cannot be used to reflect traffic at a
  third party.
- **The store keys peers by peer ID**, which merges a peer's IPv4 and IPv6 announces, at the price
  that whoever knows an ID can overwrite its address. Alternative: by ip:port, as opentracker does.
- **Defaults**: interval 30 min, numwant 50 capped at 200, UDP replies at most 1400 bytes,
  `PeerTTL` one hour; at most 1M torrents, 64K peers per torrent, 2M peers (about 300 MB at worst).
- **A seeder is given only leechers**; BEP 21's paused peers get no special handling.
- **No full scrape**; an HTTP scrape takes at most 64 hashes (`MaxScrape`), a UDP one 74.
- **A UDP request with a bad connection ID is dropped** without an error reply.
- **UDP scrapes carry no URL data**, so a passkey only guards announces over UDP.
- **A UDP announce goes to the first address resolved** (IPv4 first for `udp`), without falling
  back to the others.
- **UDP retransmission**: connect and announce share one counter and the transaction ID is reused;
  an expired connection ID means connecting again.
- **`Tiers.Timeout`** 30 s per tracker (`DefaultTrackerTimeout`).
- **An empty 8-byte UDP announce reply is an `*Error`**, as opentracker sends it.
- **`MemoryStore.Range` copies a shard's torrents and calls `fn` with no lock held**, so `fn` may
  use the store and announces of that shard do not wait for it; each torrent's `Stats` are as of
  one moment, but torrents added or forgotten meanwhile may be missed or seen once gone. It expires
  the peers it looks at, as `Scrape` does, and leaves out torrents with none. Alternative: call
  `fn` under the shard's lock (no copy, but a slow `fn` stalls announces and must not call the
  store).
- **Lowered `MemoryStore` bounds drop nothing**: new torrents and peers are refused until the store
  is back under them, and the ones past them leave as peers stop or expire, within `PeerTTL`.
  Alternative: trim at once, which means picking which swarms and peers to drop (they would only
  announce again and be refused) and a pass over every shard.
- **A shorter `PeerTTL` applies to the peers kept** (none outlives `PeerTTL` from the change), in a
  pass over every peer, one shard locked at a time; a longer one applies from each peer's next
  announce. Alternative: only from the next announce, which keeps peers up to the old TTL.

### peer and mse

- **Encryption policy**: `Allow` (default, plaintext preferred), `Prefer`, `Require`. Alternative:
  libtorrent's separate in/out policies and encryption level.
- **No automatic plaintext retry** after an MSE dial is refused: that is the client's choice.
- **MSE**: the info hash of the BitTorrent handshake inside must equal the SKEY.
- **BEP 52 upgrade**: as receiver, a hybrid's v1 handshake is upgraded to v2 when the peer sets the
  v2 bit (anacrolix never does); as initiator the v2 bit is set only when dialing a hybrid by its
  v1 hash.
- **Allowed-fast set for IPv6**: the address masked to /48, all 16 bytes hashed.
- **`Conn.HoldReads`** pauses a `net.Conn` transport's reading goroutine before its next read,
  and is `fib.Connection.HoldReads` on a fib one; holds do not nest. Alternative: blocking inside
  the handler, which a fib worker must not do.
- **No write backpressure** on peer connections, so two peers uploading to each other cannot
  deadlock; uploads are paced by `fib.Connection.NotifyOutput` and `MaxQueuedBytes` (1 MiB)
  through `Congested` and `OnWritable`. Over a `net.Conn` the writer goroutine's queue is
  unbounded.
- **Limits and defaults**: messages at most 1 MiB + 64, metadata 16 MiB, advertised `reqq` 250, at
  most 64 requests outstanding, handshake timeout 20 s, idle 3 min, keepalive 2 min, extension IDs
  ut_metadata 1 and ut_pex 2.
- **PEX**: a message less than 45 s after the last heeded one is ignored, not a reason to
  disconnect; sends are truncated to 50 peers per family; all six keys are sent.
- **Protocol violations close the connection**: Fast messages without the Fast bit, extended ones
  without BEP 10, a bad extended handshake.
- **MSE padding**: PadC empty, PadA, PadB and PadD random 0–512 bytes; up to 512 accepted.
- **Peer ID prefix** `-FB0001-` ("FB" is not a registered client code).
- **Choke and cancel**: without the Fast extension a choke drops the requests outstanding and a
  cancel drops a request at once; with it, they wait for the reject or the piece.

### utp

- **`MinRTO` 500 ms**, as BEP 29 says (libutp: 1 s).
- **First timeout 1 s, four SYNs over about 15 s** (libutp: 3 s, three SYNs over about 21 s).
- **Slow start** doubles the window each RTT until the delay reaches 90% of the target (libutp
  grows about one packet per RTT).
- **A window under one packet** still lets one packet be in flight.
- **An acceptor may write before the initiator's first data**; such packets acknowledge one short
  of the SYN, so a libutp initiator whose SYN acknowledgement was lost does not hang.
- **A fib initiator sends a STATE** once connected.
- **A duplicate SYN is answered again.**
- **An acknowledgement that is stale but not ahead**: the data is kept, the acknowledgement ignored.
- **RACK, tail-loss probe and three-duplicate-ack retransmission** added beyond libutp. The probe
  is armed again by an acknowledgement that selectively acknowledges new packets while none is
  armed (RFC 8985), so that a lost oldest packet with fewer than three packets arriving past it is
  sent again within two round trips, rather than when the timeout, which each such
  acknowledgement puts off, finally fires.
- **RACK on every acknowledgement, up to its SACK's reach**: a packet in flight sent a RACK window
  (a round trip and a quarter) before the newest packet an acknowledgement delivers, cumulatively
  or selectively, is lost and goes again at once, whatever the windows, but only up to the end of
  what that acknowledgement's SACK covers (32 packets past the hole without one). A burst lost
  whole, longer than a SACK reaches, otherwise left every mask empty: the tail loss probe
  recovered it a packet each two round trips, as each probe's acknowledgement moved the
  cumulative one on by a packet, armed the probe again and put the timeout off (on Windows CI a
  hundred packets lost to the loopback when a lifted download limit let 64 blocks go at once
  took seconds a block; `TestTorrentRateUnderClient`, `TestBurstLossKeepsRTT`). Packets past the
  reach may have arrived, unacknowledged: the acknowledgements of the packets sent again take the
  recovery on to them, a reach each round trip, so nothing is sent again on a guess.
  Alternatives: RFC 6675's pipe estimate, or a timeout's go-back-N, which sends again what
  arrived past the reach.
- **Karn for a whole acknowledgement, and for a recovery**: one whose cumulative advance covers a
  packet sent again gives no round-trip sample, from the packets it acknowledges cumulatively or
  those it newly acknowledges selectively, and neither does any while the oldest packet in flight
  is one sent again (libutp samples every packet sent once). The second covers the packets past a
  hole that a lost acknowledgement or a slow path left unacknowledged for seconds. When a burst is lost, its
  packets come back one per tail loss probe, and each that fills the hole slides the SACK's 32
  packets by one, acknowledging a packet that arrived long before; as samples their ages grew the
  RTT, the probe's wait and the timeout without bound (on Windows CI, from a 1 ms path to an RTO of
  20 to 70 s, which stalled transfers for minutes; `TestBurstLossKeepsRTT`). Alternative: sample
  only the newest packet an acknowledgement covers, which a slide still makes old.
- **Zero-window probes** start at max(RTO, 500 ms) and double up to 15 s (libutp: a fixed 15 s).
- **Timeouts**: idle 3 min, half-open 10 s, close linger 30 s then RESET; a RESET is sent on idle,
  on linger and on `Mux.Close`.
- **After both FINs** a connection lingers at most 3 s to acknowledge the peer's FIN again.
- **The name `Socket`**, not `Listener`, since it also dials and carries other protocols.
- **`HandleDatagram` defers sends to `Flush`**, which the caller must call after each burst.
- **Fixed 1400-byte packets and a 32-bit SACK mask.**
- **The receiver accepts `RecvBuffer` plus 8 packets** before dropping.
- **No clock-drift penalty, and an allocation per packet.**

### dht

- **One `Node` per address family**, as libtorrent does; `want` for the other family is ignored.
- **Routing table admission**: only nodes that answered our queries; a node that queries us is
  pinged first if its bucket has room; nodes from replies enter only after they answer.
- **One node per public IP** (private and loopback addresses exempt).
- **Node failure**: bad after 2 unanswered queries in a row, dropped after 5; not configurable.
- **Lookups** count only answering nodes towards K; a query unanswered after `QueryTimeout`/4
  stops counting against `Alpha`; lookups never resend, pings and single queries resend once;
  at most 64 candidates and 256 queries per lookup.
- **`Bootstrap`** returns after the lookup of its own ID (up to 3 times if BEP 42 changed the ID),
  and asks the seeds once more when it ends with an empty table, as a lost query or answer leaves
  a lookup with no node to route around; refresh continues in the background, and the node
  bootstraps again when it has fewer than K nodes.
- **Defaults**: 20 queries/s per IP with a 5 s burst; 4096 torrents × 512 peers; 2048 items;
  get_peers answers at most 64 values (32 for IPv6); BEP 51: 20 samples, interval 6 h.
- **Unknown methods** with a `target` or `info_hash` are answered as find_node, others with error
  204.
- **A put with zero `k` and signature is immutable.**
- **`cas` is the writer's, not `Put`'s**: `Item.Cas` is the sequence number the caller got, and
  `Put` sends it as it is. Alternative: derive it from `Put`'s own token lookup, as anacrolix's
  `getput` does, which spares the caller the field; but a writer that puts a sequence number it
  did not read (a timestamp, say) would then send the newest one it can see and overwrite the item
  it meant to preserve, which is the lost update `cas` is for.
- **Version `v` = `"FB\x00\x01"`** (an unregistered client code).
- **BEP 42 votes** need at least 3 distinct voter IPs, at most 64 kept; an ID set in `Config.ID` is
  never changed; `EnforceNodeID` is off by default.
- **Tokens**: 8 bytes of HMAC-SHA1 of the asker's IP.
- **Not done**: BEP 33.

### Client (package bittorrent)

- **`ListenAddr` defaults to `:6881`**; with port 0 the client takes the port TCP got and tries
  again if UDP's is taken. Alternative: `:0` by default.
- **`Encryption`'s zero value is `EncryptionPrefer`** (MSE first, as libtorrent and anacrolix), and
  there is no mode that disables MSE altogether.
- **Local service discovery is IPv4 only**, on the standard library's `net.ListenMulticastUDP`,
  since fib has no multicast bindings; it turns itself off silently if joining the group fails.
- **Bans** are by IP (a loopback peer by its listen address) and last for the client's lifetime.
- **Blocks are gathered in a piece buffer and the piece written whole (A89)**, checked from memory
  first: one write per file a piece covers instead of one per 16 KiB block, no read-back, and data
  that fails is never written (smart-ban hashes come from the buffer). The buffers share
  `DiskQueueBytes` as their own bound (a second 64 MiB by default); a piece reserved past it falls
  back to the old way, each block written as it comes and the piece read back. A buffer is taken
  when a piece is reserved, whole (a piece's length), and pooled per torrent; one whose piece is
  dropped while blocks may still be copied into it is left to the collector. Alternatives: writing
  contiguous runs of blocks with `pwritev` (still a read-back; the buffer being contiguous, plain
  `pwrite` suffices and `syscall`/`os` stay the only dependencies), or no bound of their own.
- **A block is copied into its piece's buffer outside the torrent's lock (A89)**: it is marked
  done under the lock, so no second copy of it lands, and an atomic count of the blocks copied
  tells the last copier to queue the check. A write that fails after the check passes drops the
  piece (emitting `EventError` as before), whose blocks are requested again.
- **One disk pool per client, one FIFO queue** for writes, piece checks, upload reads and hash
  answers: simple and fair enough, as an upload job yields after 16 blocks. Alternatives: a queue
  per torrent or per kind of job (writes before reads, as libtorrent's disk threads favour), or a
  goroutine per job, which would bound nothing.
- **`DiskWorkers` defaults to min(GOMAXPROCS, 8)**: hashing is CPU-bound, and more than 8
  concurrent writes rarely help a disk. Alternative: a fixed number, or separate hashing and I/O
  workers.
- **The byte bound counts received blocks only** (`DiskQueueBytes`, 64 MiB): they are the memory
  peers can grow. Upload reads and piece checks hold a buffer only while running, so at most
  DiskWorkers of them; their jobs are bounded by one upload job per peer and one check per piece
  in flight. Alternatives: counting every buffer, or a bound per torrent.
- **The bound is soft**: a block is never refused or dropped, since it arrives on a fib worker that
  must not wait; reads stop once it is reached, so it is exceeded by what reads already delivered
  (one read round per connection). Reads resume at half the bound, all held connections at once.
  Alternative: dropping blocks past it, which the peer would have to send again.
- **A block's write that finds its storage closed** (a stopped or removed torrent) is dropped
  without an `EventError`; the block becomes missing again. A real write error still emits
  `EventError`.
- **Closing a storage waits for the reads and writes under way** (a lock per torrent the jobs hold
  for their I/O), not for the queue: queued jobs find the storage gone and do nothing. `Stop`,
  `Remove` and `Client.Close` therefore return after at most one slow I/O per disk worker.
- **Not on the pool**: the initial check (a goroutine per torrent, as before), a web seed's write
  and check (on its fetch goroutine), `Reader` reads (the caller's goroutine), and the
  `StorageOpener`, which a magnet link's torrent calls on a fib worker when the info dictionary
  arrives: an opener must not block (the default one does no I/O). The SHA-1 of a received info
  dictionary also runs there; it is hashed once and at most a few MiB.
- **The wanted empty files are created at the end of the initial check**, rather than at
  completion, so they exist once `Done` is closed; files selected later are still created at
  completion, on the pool.
- **Padding bytes are never requested** (anacrolix refuses requests inside padding).
- **v2-only torrents serve the whole last 16 KiB block** of a file, zeros past its end, because
  libtorrent requests whole blocks.
- **BEP 52 hash requests** ask for up to 512 hashes with `proof_layers` 0, as anacrolix does, and
  the assembled layer is checked against the file's root. Answers carry uncles for
  max(0, `proof_layers` − log2(length)) levels, a reading of libtorrent's semantics that only the
  0-proof path has interop-tested; only the piece layer is served.
- **Hybrids are dialed with the v1 hash** (and the v2 bit) unless the peer came from a v2
  announce; hybrids announce both hashes to trackers, the DHT and LSD.
- **Seeding unchokes by upload rate** (libtorrent's fastest_upload) rather than round robin; a
  full seed drops seeds and upload-only peers; peer candidates are retried after 2 s << failures
  and dropped after 6 failures unless added by hand.
- **A `Reader` that raises pieces of an unselected file** reopens `Done()` until they arrive.
- **The DHT state is a blob the caller keeps too** (`Client.DHTState` / `Config.DHTState`), for the
  reason fast resume data is: the caller chooses where and when it saves it. Its nodes replace
  `Config.DHT.Routers` rather than joining them, so that a restart really does not bootstrap from
  the routers; a state whose nodes are all gone leaves the node with its torrents' nodes and the
  `PORT` messages it hears until it hears more. Alternative: a file below `Config.DataDir` that the
  client writes on a timer and at `Close` (libtorrent's session state), which would tie the state to
  a write policy the client cannot see; or handing `dht.State` values around (one per address
  family), which leaves the version and the two-in-one blob to the caller.
- **Fast resume is a blob the caller keeps** (`ResumeData` / `AddOptions.Resume`), not a file the
  client writes: the caller (fit) already persists its torrent list and chooses where and when.
  Alternative: a resume directory in `Config`, written by the client.
- **Fast resume trusts size and modification time** (nanoseconds as the storage reports them),
  as libtorrent does; content changed in place under the same stamps is not seen, and resumed
  pieces are served without being verified again. Alternatives: a per-file content hash (costs a
  read of the file, which is what resume avoids), or verifying each piece the first time it is
  served (a read and hash per first upload, possible later).
- **What resume does with each piece**: listed and all files unchanged: had, no read; a file
  changed (size or mtime, shorter included): hash-checked as without resume; a file missing: not
  read, not had; not listed and files unchanged: not read, downloaded again. The last loses a
  piece fully written but not yet verified at save time, and partial pieces; checking them would
  read the whole unfinished (often preallocated) data at every start. Alternative: keep partial
  pieces' block bitmaps in the blob, as libtorrent's `unfinished`.
- **Unusable resume data is reported as `EventError` wrapping `ErrResumeData`** and falls back to
  a full check: undecodable, version 0 or newer than 1, an info hash that differs (any present
  hash must match), a bitfield or file count that does not fit, or storage that is not a
  `StatStorage`. Alternative: a dedicated event type; `EventError` does not change the torrent's
  state, and `errors.Is` tells it apart.
- **The "save now" signal is `ResumeGen()`**, a count of the changes to the resume bitfields (it
  only grows: a piece had, or a `Seed` piece checked or failed), rather than
  an event: `EventPieceVerified` already fires per piece, and a cheap counter lets a caller save
  on a timer only when something changed. Writes to unfinished pieces change file stamps without
  moving it, so callers save once more after `Stop` / `Client.Close`.
- **`ResumeData` errs while the torrent checks its storage**, since the bitfield is then partial
  and saving it would lose the pieces not yet reached; a stopped torrent's storage is reopened just
  for the stamps (`fileStorage.Stat` only calls `os.Stat`). Alternative: return the blob it was
  added with during the check.
- **Resume data holds no v2 piece layers**: a v2 magnet resumed has its pieces but fetches layers
  only for pieces it must still verify; a caller that wants them keeps `MetaInfo()`'s bytes.
  Alternative: layers in the blob, 32 bytes per piece.
- **Seed mode and resume data cannot be combined** (`ErrSeedResume` from `AddTorrent` and
  `AddMagnet`): resume data written by a seed-mode torrent already carries its unchecked pieces
  (the `trusted` bitfield), so a caller adds with `Seed` the first time and with `Resume` after.
  Alternatives: `Seed` wins and `Resume` is ignored (silently losing the checked pieces), or the
  two merged (resume's checked pieces had, the rest trusted), more rules for no gain.
- **Seed mode with a magnet link applies once the info dictionary arrives**, rather than being
  refused: the dictionary is checked against the info hash, and the storage is trusted as for a
  .torrent. For a v2-only magnet, a piece cannot be checked before its layer comes by hash
  requests; until then its blocks are rejected. Alternative: refusing `Seed` without an info
  dictionary.
- **Seed-mode unchecked pieces go in a separate `trusted` bitfield in resume data**, and `pieces`
  lists checked ones only, so the format stays version 1: an older reader ignores the key and
  downloads those pieces again (safe), rather than taking them as verified. Pieces whose files
  changed are hash-checked at add, as for resume. Alternatives: listing them in `pieces` (they
  would be trusted for good), or leaving them out (a restarted seed would download its own data).
- **A seed-mode piece is checked whole on first serve**, the block then read again from storage
  (16 KiB more); concurrent first requests of one piece wait for the one check. A piece that fails
  is reported as `EventHashFailed` (its `Err` the hash or read error), not `EventError`: the
  torrent goes on, downloading it. Peers that were told the piece is had keep asking and are
  rejected; the protocol cannot take a have back. `Reader` reads are not checked (they run on the
  caller's goroutine, and the caller vouched for the data). Alternatives: serving the block from the
  check's buffer; checking in `Reader` too.
- **Layers of a hybrid from a magnet link are computed only when its data was hashed in this
  session** (a download, a check, or `Seed` pieces all checked), not when every piece came from
  resume data without a read: a resumed seed would otherwise read everything at each start. In
  that case the first hash request for a missing layer is rejected and starts the computation, and
  later requests are answered. Each job reads up to 4 MiB then goes to the back of the disk queue;
  a `Stop` ends it and `Start` begins again. A file whose computed layer does not match its pieces
  root is left without one. Alternatives: layers in resume data (32 bytes per piece), or computing
  at every start.
- **`MemoryStorage` implements `StatStorage`** with a strictly increasing in-process clock per
  write (and `Corrupt`), so resume works within a process (the opener returns the same storage for
  an info hash).
- **`Preallocate` truncates** files to length (sparse) rather than `fallocate`.
- **Web seeds**: 4 pieces in flight per seed, a seed dropped after 5 failures, whole pieces only.
- **Events** are delivered in order on one dispatcher goroutine that never blocks the client;
  connect and disconnect carry a `PeerInfo` snapshot.
- **Run-time limits are a separate `Limits` type**, not an embedded part of `Config`, so that
  `Config{UploadRate: ...}` literals keep compiling; NewClient builds the first `Limits` from
  `Config`. Alternative: move the fields into an embedded `Config.Limits` (one source of truth, but
  a breaking change).
- **Zero means what it meant in `Config`**: unlimited for rates and seed limits, the default for
  counts; negative is the same as zero in `Limits`, and `Limits()` returns the counts with defaults
  filled in. Alternative: zero as "unchanged", which would need pointers or a mask to say "unlimited".
- **In `TorrentLimits`, zero inherits and negative is no limit** (`MaxConns` then bounded by the
  client's `MaxConns` only, `UploadSlots` unchokes every interested peer, seed limits never pause).
  A torrent's rates can only be lower than the client's, since every byte passes both buckets, so a
  negative rate is the same as zero. A torrent's `MaxConns` replaces `MaxConnsPerTorrent` and may be
  higher. Alternatives: a separate `NoSeedLimit` flag; per-torrent values capped by the client's.
- **The download rate is spent when a block is requested**, not when it arrives, so the limit holds
  back requests (the peer sends no more than was asked) instead of reading and dropping data. Tokens
  spent on requests later cancelled (snubbing, a choke, a closed peer) are not refunded; the bucket
  holds one second of rate and may go one block into debt per refill, so a limited transfer runs up
  to ~1.5× the rate over a couple of seconds on loopback. Web seeds still spend on arrival.
  Alternative: refund cancelled requests, or a smaller bucket.
- **Lowered connection limits close peers least useful first**: neither side interested and
  unchoked, then snubbed, then lowest download+upload rate, then the newest; per torrent first, then
  across the client for `MaxConns`. Dials back to a full client are refused at the handshake as
  before. A changed `UploadSlots` rechokes whether raised or lowered; raising a seed limit does not
  restart a torrent already paused by it (`Start` does).
- **`Config.Filter` (A78)**: one predicate on `netip.AddrPort`, the shape of `fib.Binding.Filter`,
  rather than an IP-range list type, so that fit can back it with allow/deny lists and eMule
  `.p2p`/`.dat` blocklists behind an atomic pointer. The UDP binding gets no `Binding.Filter`,
  because the port is the UDP trackers' too and trackers are not peers: uTP uses the existing
  `utp.Config.Accept` (no new utp API), and the DHT a new `dht.Config.Filter`, which drops a refused
  node's datagrams unread and leaves it out of seeds, lookups, the nodes and values of responses,
  and `GetPeers`/`Announce` results. A refused node already in a routing table is not removed at
  once; it stops being answered and falls out as a silent node does. A peer whose extension
  handshake names a refused listen port is closed, as a ban by it would be. Alternatives: an
  IP-prefix set type in fib; the UDP binding's `Binding.Filter`, which would also cut off trackers
  and DHT routers on refused addresses.
- **`Client.Refilter()` (A78)**: closes the open and handshaking connections Filter now refuses,
  and drops refused candidates that are neither connected nor being dialed, so that they come back
  only when a source names them again. The closed connections end with `EventPeerDisconnected`, not
  `EventPeerBanned`, and are not banned. Alternative: a policy setter (`SetFilter`) that refilters
  itself; kept apart so that one fit policy change can refilter many clients and other modules.
- **`Config.SharedEngine *fib.Engine` (A79)**, a field next to `Config.Engine` rather than a
  `NewClientOn(engine, cfg)` constructor, so that a Config alone describes the client and the
  other construction paths need no second constructor. The engine must already run; NewClient
  waits for its loop. On `Close` the TCP binding is removed with `ShutdownBinding` and an already
  done context, which core documents as closing the binding's connections at once; no core API
  was added, since `RemoveBinding` and `ShutdownBinding` already exist on every backend. The
  dialed connections are closed by the client (peers and half-open dials; a dial that completes
  after `Close` closes itself). Requests of the HTTP client in flight at `Close` end with their
  contexts (the torrents' are cancelled), not by stopping the engine. Alternatives: a
  `NewClientOn` constructor; a core `Engine.RemoveBindingAndConns`.
- **`Config.EventQueue` (A80): drop, not coalesce, and only piece and peer events.** The queue
  counts the events waiting while `OnEvent` runs (4096 by default; zero or negative takes the
  default). A full queue drops a new `EventPieceVerified`, `EventHashFailed`,
  `EventPeerConnected` or `EventPeerDisconnected`; any other event drops the oldest queued one of
  those to make room, and is queued past the bound when none is left, so metadata, checked,
  completed, banned, seed limit, state changes and errors always arrive, in order. Those come a
  few per torrent, so the excess stays small. Why: the dropped kinds come in bursts, and
  `Torrent.Stats` and `Torrent.Peers` give their sum at any time. Dropping keeps
  every delivered event a real one with its fields; coalescing (one "pieces verified" event with a
  range, or the last state per torrent) would need new event shapes. The drop count is both an
  event and a counter: `EventDropped` (a new type, appended so the others keep their values, with
  a new `Event.Dropped` field and `Torrent` nil) follows the batch the dispatcher took, telling a
  handler such as an SSE stream to resynchronise from `Stats`; `Client.DroppedEvents()` is the
  total since the client started. `EventPeerBanned` is never dropped, being rare and acted on.
  Alternatives: coalescing piece events per torrent; blocking `emit` (it runs under the torrent's
  lock, often on a fib worker); keeping an unbounded queue as an option (say `EventQueue`
  negative), not offered.
- **`Reader.Close` interrupts a `Read` (A83)** instead of waiting for it on the reader's lock:
  `Close` closes a channel the waits in `Read` select on (beside the context and the torrent's
  removal) and drops the reader's window under the torrent's lock without taking the reader's,
  so it returns at once even while a `Read` is in a storage read. The interrupted `Read` returns
  `net.ErrClosed`, as a `Read` after `Close` already did (and as `net.Conn` does), rather than
  `os.ErrClosed` or `io.ErrClosedPipe`. A `Read` that had passed its check and sets its window
  after `Close` finds the reader closed under the torrent's lock and sets nothing, so a closed
  reader never keeps pieces urgent. A `Read` already copying data from storage finishes that copy
  and returns it. Alternative: cancel a per-read context derived from `SetContext`'s, which would
  turn `ctx.Err()` into the close error.
- **A seed does not announce `completed` (A86)**: the tracker loops announce `completed` only
  when the torrent was missing wanted pieces at some point after its first storage check ended,
  and then had them all: a download this session. Data complete at the end of the check (a seed,
  or a download finished in an earlier run and checked or resumed now) never announces it,
  whether the `started` announce went out during the check or after. A seed whose selection later
  grows and which downloads the new files does announce it, being a download. As before, at most
  one `completed` per torrent per session, and none when the download finished before the tracker
  loop started (a torrent paused while completing) or before its `started` announce succeeded.
  Alternatives: comparing `left` at the `started` announce (wrong when started goes out during the
  check, as it does), or never announcing `completed` after a pause.
- **`Torrent.Trackers()` (A87): one `TrackerInfo` per URL, a hybrid's second hash in `V2`.** The
  list follows the torrent's announce-list (tiers in order, URLs in their listed order, a URL listed
  twice once, empty tiers not counted in `Tier`), not the order `tracker.Tiers` tries them after
  shuffling and promoting, so that it is stable from call to call. A hybrid is announced under two
  hashes, which are two swarms with their own counts: the v1 (or only) hash's state is embedded,
  the truncated v2 hash's is `V2 *TrackerStatus`, nil for a torrent of one hash. Alternatives:
  merging both into one status (whose counts would mean nothing), or a row per URL and hash, as
  libtorrent's announce endpoints.
- **How the state is recorded (A87)**: the announce loops announce through a recording
  `tracker.Announcer` wrapped around the client's, so every tracker `Tiers` tries gets its own
  result; the tracker package is unchanged. An announce cancelled because the torrent paused or was
  removed is not recorded as an error. `Next` is the loop's next announce, set on every URL of the
  tiers, documented as reaching a tracker only when those tried before it do not answer (BEP 12);
  announcing to every tracker at once (qBittorrent's default) was not adopted. `Seeders` and
  `Leechers` are -1 before any answer, then what the last answer or scrape said, 0 from a tracker
  that gives no counts (the codecs cannot tell missing from zero). `Err` is an `error` (a
  `*tracker.Error` for a refusal) rather than a string, with `Warning` apart since the announce
  worked. The state lives in a table with its own mutex, not under `Torrent.mu`, holding an entry
  per URL of the torrent's tiers only. Alternatives: an `OnAnnounce` hook in `tracker.Tiers`;
  strings for errors.
- **Scrapes for `Downloaded` (A87)**: the tracker that answered an announce is scraped right after
  it, under that hash, at most once in 30 minutes per tracker and hash, on the announce loop's
  goroutine with a 15 s bound; a failed scrape (a tracker without a scrape URL, say) changes nothing
  shown. There is no switch to turn it off. Alternatives: no scrapes (`Downloaded` always -1);
  scraping every tracker of the list on a timer; a `Config` field.
- **`Torrent.Sources()` and `Torrent.WebSeeds()` (A87)**: sources are counted from the torrent's
  candidates (each keeps the bits of every source that named it), so a peer found by both the DHT
  and PEX counts in both; connections peers opened to this side are in no source; there is no
  per-source last-run time. They are a method of their own rather than pseudo-trackers in the
  `Trackers` list (qBittorrent's "** [DHT] **" rows), which would mix URLs with kinds. Web seeds of
  HTTP(S) URLs only, the only ones used; a web seed records its last error (fetch, or a piece that
  failed its check). The request's "trackers a magnet's info or PEX brought in later" have no
  source in fib: an info dictionary carries no trackers, and no tracker exchange extension is
  spoken, so the list is the .torrent file's or magnet link's plus `AddOptions.Trackers`.
- **`Torrent.Recheck()` (A88): pieces had become unchecked, not forgotten.** Recheck reuses seed
  mode's trusted pieces: every piece had is taken as not checked, still had, and the check goes
  through them in order; a peer's request for one not reached yet checks it first (on the disk pool,
  once, shared with the recheck), so peers are never sent data the recheck would fail. Forgetting
  every piece at the start (libtorrent's `force_recheck`, which also disconnects the peers) would
  leave peers asking for pieces they were told of and being rejected, since a `have` cannot be taken
  back; with trusted pieces only those that really fail are lost. `Stats.Trusted` counts the pieces
  not reached during the check.
- **The recheck's pace and its effects (A88)**: one disk pool job per piece, one at a time, driven
  by a goroutine of the torrent's, so block writes and uploads interleave with it in the pool's FIFO
  (the first check still runs on its own goroutine, as before). No piece is requested during it
  (`fillRequests`, web seeds and hash requests already stop while a torrent checks); blocks already
  asked for are taken and their pieces checked as usual. A piece lost is an `EventHashFailed` and
  counts in `HashFails`, as in seed mode, rather than a new event or counter. `EventChecked` ends
  each recheck, with `Err` = `ErrRecheckInterrupted` when `Stop`, `Remove` or `Close` closed the
  storage under it; the pieces not reached stay unchecked rather than being re-checked on the next
  `Start`. A seed that loses pieces and downloads them again announces `completed`, being a download
  after the first check (A86). Alternatives: several pieces in parallel; a separate "lost by
  recheck" count.
- **Recheck and the torrent's state (A88)**: `Recheck` returns an error before the info
  dictionary, on a removed torrent and on one in `StateError` (whose storage may not open), rather
  than doing nothing. A paused torrent is checked and stays paused; a stopped one has its storage
  opened for the check and closed after, staying stopped; `Pause` and `Start` during the check work
  (`Start` now keeps `StateChecking` while a check, first or recheck, runs, instead of claiming
  downloading). A `Recheck` while a check runs checks again from the first piece once it ends,
  however many times it was called (one more run); for the first check, after its end. `ResumeData`
  errs during a recheck as during the first check, rather than returning a blob of trusted pieces
  that would skip the check the caller asked for. Alternatives: ignoring a `Recheck` while
  checking; restarting the running check at once.
- **A peer reserves the pieces it is asked for (A89)**: the picker runs once per piece, not once
  per block; the peer's next request is the next block of a piece of its own, then of a piece no
  peer holds (given up, or failed by a web seed), then a new piece. Other peers do not take the
  blocks of a piece reserved by another until it is given up (choke, close, snub) or endgame
  begins, when a peer with nothing else asks for them too, as before. Pieces of urgent priority (a
  `Reader`'s window) are never reserved, so streaming keeps every peer on the nearest piece. A
  better piece appearing (a priority change, `SetSequential`) is taken at a peer's next request;
  one becoming available through a have message is taken at its next piece. Alternatives:
  libtorrent's piece affinity by peer speed class, or stealing a slow peer's piece before endgame.
- **The pipeline is refilled once at most half of it is outstanding (A89)**, not after every
  block: the requests go out in one batch, and the picker and the request code run once per 32
  blocks. `peer.DefaultMaxRequests` stays 64 (1 MiB a peer): on the benchmark 250 (libtorrent's
  reqq) or refilling at three quarters changed nothing beyond noise and 250 doubled the peak
  memory. Alternatives: a pipeline sized by each peer's rate and round trip, as libtorrent does.
- **Rarest first from an index (A89)**: the pieces to download are filed by priority, then by
  availability (up to 1024 buckets), moved on have, bitfield and have-all messages, on a peer's
  close, when a piece is had, and rebuilt when priorities change. Ties are broken by starting at a
  random place in the bucket rather than uniformly among the pieces a peer can give; the first 4
  pieces start at a random bucket. Urgent and sequential picks take the lowest index from the
  class, walking from the first piece missing when the class is large. A pick whose count of
  pieces filed differs from the count of pieces missing rebuilds the index first, so a change made
  elsewhere (a recheck, a seed piece failing its check) cannot hide a piece from the picker for
  long. Pieces under way stay filed and are passed over. Alternatives: a heap per priority, or
  libtorrent's sorted piece list with availability ranges.
- **Peers are dialed as they are added (A89, A90)**: `addPeersLocked` and the start of a torrent
  call the connection loop at once instead of leaving it to the next one-second tick, which was
  most of a fast download's time and the cause of the 0.68 ratio A90 measured. Each call dials up
  to `DialsPerTick`, so a burst of tracker, DHT or PEX peers dials more than that per second, still
  bounded by `MaxHalfOpen` and the connection limits. Alternative: a dial-rate limiter separate from
  the tick.
- **The own engine's defaults are unchanged (A90)**: `fib.DefaultConfig()` downloads at the rate
  of fit's engine configuration (64 KiB read buffer, 100 workers a CPU) and of a 64 KiB read buffer
  or that pool alone, before and after A89, within noise (64 KiB reads cost about 5% less CPU per GiB, at
  the same rate). Alternative: a 64 KiB read buffer for the client's own engine.

