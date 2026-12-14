# WebDAV

[English](webdav.md)

[`webdav`](../webdav) 包在 fib 的 HTTP 服务器上提供 WebDAV（[RFC 4918](https://www.rfc-editor.org/rfc/rfc4918)），
支持 class 1 与 class 2，HTTP/1.1、HTTP/2、HTTP/3 都能用。除标准库外没有依赖；设计参考
`golang.org/x/net/webdav`（`FileSystem`、`LockSystem`、`Handler`），代码是自己写的。

## 用法

```go
dir, err := webdav.NewDir("/srv/dav") // 或 webdav.NewMemFS()
if err != nil { ... }
defer dir.Close()

r := fibhttp.NewRouter()
r.Mount("/dav", &webdav.Handler{Prefix: "/dav", FileSystem: dir})
```

`Handler` 是一个 `fibhttp.Handler`，可以直接服务、挂到 `Router` 上，或套上中间件（通常在前面加认证
中间件：本包不做认证）。请求路径会去掉 `Prefix`，返回的每个 `href` 都会加回它；不在前缀下的请求返回 404。

| 字段 | 默认值 | 作用 |
| --- | --- | --- |
| `Prefix` | 无 | 目录树所在的 URL 路径 |
| `FileSystem` | 必填 | 目录树：`Dir`、`MemFS`，或自己的实现 |
| `LockSystem` | 一个 `MemLS` | 锁保存在哪里 |
| `MaxLocks` | 10000 | `Handler` 自建的 `MemLS` 最多持有的锁数，超过后 LOCK 答 503；负数为不限 |
| `MaxLockTimeout` | 1 小时 | 锁的最长时长；为负数时允许 `Infinite` |
| `MaxXMLBytes` | 1 MiB | PROPFIND、PROPPATCH、LOCK 请求体的上限（超过返回 413） |
| `AllowPropfindInfinity` | false | 允许 PROPFIND 列出整棵树（Depth infinity，或没有 Depth 头）；否则返回 403 |
| `MaxPropfindResponses` | 100000 | 一次 PROPFIND 最多给出的 response 数，超过后在 207 内以 507 结束；负数为不限 |
| `Logger` | 无 | 每个返回 5xx 的请求及原因都会告诉它 |
| `Principal` | 无 | 给出请求的发送者；设置后锁令牌只对加锁的那个主体有效 |
| `Offload` | 无 | 把 `FileSystem` 的工作移出处理请求的 goroutine（见下文）；不设则在原处执行 |
| `ReadOnly` | false | 只服务 OPTIONS、GET、HEAD、PROPFIND；其他方法（含 LOCK）答 405，OPTIONS 报 `DAV: 1` |
| `Hide` | 无 | 指出哪些成员名隐藏：路径经过它答 404，COPY/MOVE 到它答 403，PROPFIND 和列表不列出 |
| `MaxPutBytes` | `DefaultMaxPutBytes`，10 GiB | PUT 正文上限：Content-Length 超出立即 413，流式正文超出立即放弃并答 413；负数表示不限 |
| `NoListing` | false | GET/HEAD 集合答 403，而不是 HTML 列表 |
| `OnPut` | nil | 每个已建立临时文件的 PUT 结束时调用一次：名字、已接收的正文字节数，成功为 nil，否则为结束的原因（磁盘错误，或上传被放弃：正文出错、超过 `MaxPutBytes`、被 `Offload` 拒绝）；用于指标 |

PUT 的请求体走 fib 的请求体处理：不超过 `Config.MaxBodyBytes`（默认 16 MiB）的整块到达，一次写入；
开启 `Config.StreamRequestBody` 后，更大的请求体通过 `Context.OnBody` 边到边写入文件，不会整个放在内存里。

写入要么完整生效，要么不生效。PUT 把请求体写进目标旁边的临时文件，只有整个请求体写完后才重命名覆盖目标，所以上传失败或
中断时旧内容保留，期间的 GET 读到的是完整的旧内容；任何失败（包括连接断开）都会删除临时文件。COPY 先在临时名下建好副本，
MOVE 则是重命名；带 `Overwrite: T` 时，已有的目标先被挪到一边，新目标就位后才删除，就位失败则挪回原处，所以失败的 COPY
或 MOVE 不会改动目标，也不会留下复制了一半的树。文件覆盖文件是一次原子重命名。临时名以 `.fib-webdav-` 开头：这类名字是
保留的，任何请求都返回 403，列表、PROPFIND 和 COPY 都会跳过它们。
GET 和 HEAD 走 `http.ServeContent`，所以 Range、`If-None-Match`、`If-Modified-Since` 都可用，`Dir`
的文件在 HTTP/1 上用 sendfile(2) 发送。

## 把 FileSystem 的工作移出 worker

在 fib 的服务器上，handler 运行在不能阻塞的 worker 上，而磁盘上的 `FileSystem` 会阻塞。
`Handler.Offload` 把这些工作交给别处，例如一个有界的 goroutine 池：

```go
h := &webdav.Handler{Prefix: "/dav", FileSystem: dir, Offload: func(work func(error)) {
	if !pool.TrySubmit(func() { work(nil) }) {
		work(errPoolFull) // 答 503，带 Retry-After
	}
}}
```

`Offload` 只调用 `work` 一次：在可以阻塞的 goroutine 上（不能是调用者自己的）传 nil；或者在无法执行时
（池满、排队超时）从任何地方传入错误，此时请求答 503 Service Unavailable 并带 `Retry-After`，错误交给
`Logger`。`Offload` 自身不得阻塞。`work` 运行前请求一直被 retain。设置后：

- 所有 `FileSystem` 与 `File` 调用都在 `work` 里：`If` 头的实体标签查找、OPTIONS、GET、HEAD、PROPFIND、
  LOCK 以及所有修改，设置了 `LockSystem` 时还有对它的每个调用；只有在查找任何东西之前就被拒绝的请求（前缀不符、
  保留名、未知方法），以及使用 `Handler` 自己的 `MemLS` 时的 UNLOCK，在原处应答；
- 等待其他请求命名空间持有的修改，在持有空出后经 `Offload` 继续；被拒绝时归还持有；
- 流式 PUT 的请求体到达时复制，每次由一个 `work` 写盘；等待写盘的数据超过 1 MiB 时暂停读取请求体
  （`Context.HoldBody`），磁盘比客户端慢时由磁盘给客户端限速，一次上传最多占约 2 MiB；中途被拒绝则答 503
  并删除临时文件；
- PROPFIND 每次遍历一个资源，用 `WriteNoWait` 写 Multi-Status；客户端跟不上时交还 `work`，在
  `OnWritable` 报告有空间时以新的 `work` 继续，慢读者不占池里的 goroutine。此时被拒绝则以一个针对请求 URL 的
  503 response 结束响应体。（不设 `Offload` 时同样按此节奏，遍历在 `OnWritable` 所在的 goroutine 上继续。）
- 对文件的 GET 和 HEAD 像 `http.ServeContent` 那样判定前置条件与范围但不读文件，然后在文件是 `*os.File`
  或包装了它（`Dir` 的文件即是）时用 `Context.SendFile` 发送（HTTP/1 上走 sendfile(2)），否则在 `work`
  中每次读 32 KiB，由 `WriteNoWait` 与 `OnWritable` 控制节奏。请求多个范围时答整个文件（RFC 9110 14.2
  允许），不发 multipart。

## 性能

基准机上 5 次运行的中位数（AMD Ryzen 7 7800X3D，16 线程，`-benchtime 300ms`）：经 Handler 的 1 MiB PUT，
内联在服务 goroutine 上跑，以及丢给四 goroutine 的池（每 gathered piece 的池跳转代价），还有不同锁数量下的
`MemLS`。

| 路径 | 每次 | 分配/次 |
| --- | --- | --- |
| PUT 1 MiB，内联 | 628 µs（1.67 GB/s） | 169（3.4 MB） |
| PUT 1 MiB，offload | 669 µs（1.57 GB/s） | 228（4.6 MB） |
| MemLS Lookup，10 / 1,000 / 100,000 把锁 | 96 / 102 / 95 ns | 3（152 B） |
| MemLS Create+Unlock，10 / 1,000 / 100,000 把锁 | 823 / 838 / 888 ns | 17（792 B） |

锁数量涨四个数量级，lookup 仍是平的——路径索引起了作用；取锁与释放只随过期堆的深度略涨。把 1 MiB 的
PUT offload 比内联多花 6% 的时间和一点内存，这是 offload 路径的池跳转代价；PUT 本身会分配约三倍于负载的
内存。

## 方法

| 方法 | 说明 |
| --- | --- |
| OPTIONS | `DAV: 1, 2`，按资源类型给出 `Allow` |
| GET、HEAD | 文件用 `ServeContent`；集合返回一个简单的 HTML 列表 |
| PUT | 返回 201 或 204 并带新的 `ETag`；没有父集合返回 409；拒绝 `Content-Range`（400） |
| DELETE | 只接受 Depth infinity |
| MKCOL | 带请求体返回 415，资源已存在返回 405，没有父集合返回 409 |
| COPY、MOVE | `Destination`（必须同主机同前缀，否则 502）、`Overwrite`，COPY 的 `Depth` 为 0 或 infinity；死属性一并复制 |
| PROPFIND | Depth 0 和 1；infinity（没有 Depth 头也是它）需开启 `AllowPropfindInfinity`，否则 403 `propfind-finite-depth`；`allprop`、`propname`、`prop`；207 Multi-Status，流式发送 |
| PROPPATCH | 死属性，全部成功或全部不做：受保护属性返回 403，其余 424 |
| LOCK | 独占与共享写锁，Depth 0 或 infinity，`Timeout`，空请求体加 `If` 里的令牌即刷新；对未映射的 URL 加锁会创建空文件（201） |
| UNLOCK | `Lock-Token` 必须是该资源上的锁，否则 409 |

活属性：`resourcetype`、`displayname`、`getcontentlength`、`getcontenttype`、`getetag`、
`getlastmodified`、`creationdate`、`supportedlock`、`lockdiscovery`，以及
[RFC 4331](https://www.rfc-editor.org/rfc/rfc4331) 的配额属性 `quota-available-bytes` 和 `quota-used-bytes`；
配额属性只有 PROPFIND 点名请求时才返回（`allprop`、`propname` 不含，这是 RFC 4331 的要求）。

- `creationdate`（RFC 3339 格式）在文件系统知道创建时间时才有：实现了 `CreationTimer` 的 `FileInfo`，否则取
  `Sys()` 中的出生时间（macOS 与各 BSD）或创建时间（Windows）。`Dir` 在 Linux 上通过 statx 取得（Linux 4.11
  起，且文件系统记录了它）；`MemFS` 会记录。
- 配额属性来自实现了 `QuotaFileSystem` 的 `FileSystem`。`Dir` 报告所在文件系统的可用空间（对非特权用户）和
  已用空间，每个资源都一样，与 Apache 的 mod_dav_fs 相同：Unix 用 statfs，Windows 用 `GetDiskFreeSpaceEx`，
  NetBSD 没有。

## 大目录树上的 PROPFIND

PROPFIND 的 207 Multi-Status 边遍历边写出，从不在内存里整个构建：

- 集合每次读 256 个成员（`Readdir(256)`），按 `FileSystem` 给出的顺序列出：`MemFS` 按名字，`Dir` 按操作系统的
  顺序。遍历是深度优先，每下一层保持一个集合打开。
- 响应体先攒在 32 KiB 的缓冲里。始终没超过它的响应体整块发送，带 `Content-Length`，与以前相同。更大的则流式发送
  （HTTP/1.1 用 chunked，HTTP/2 和 HTTP/3 用 DATA 帧），由客户端控制节奏：给它排队的数据达到 64 KiB 时写入会等待，
  所以读得慢的客户端拖住的是遍历，而不是内存。
- 只有请求要死属性时（`allprop`、`propname`，或 `prop` 里有 `DAV:` 活属性以外的名字）才读取成员的死属性，在 `Dir`
  以外的 `FileSystem` 上这需要打开它。
- `MaxPropfindResponses` 限制 response 的个数：超过后停止遍历，响应体以请求 URL 的一个 response 结束，状态为
  `507 Insufficient Storage`，带 `<D:error><D:number-of-matches-within-limits/></D:error>`，这是 RFC 5323（2.4）和
  RFC 6578（3.6）标记结果被截断的方式。无论响应体是否已开始流式发送都一样。
- 尚未发送任何内容时出错，请求以该错误的状态码（404、403、500……）作答，与以前相同。207 的响应头发出后状态码就无法
  再改：此后的错误（集合无法打开或列出、成员的属性无法读取）会以一个格式完整的结尾结束响应体，最后一个 response
  指向遍历出错的资源，带该错误的状态码和 `PROPFIND stopped here: ...` 的 `responsedescription`；5xx 也会交给
  `Logger`。这时该资源的 href 可能出现两次，一次带属性，一次带错误。客户端无法写入或请求被取消时，遍历直接停止。

## 锁与 If 头

每个方法都会求值 `If` 头（带标签和不带标签的列表、`Not`、状态令牌和实体标签）：没有一个列表成立就返回 412。
修改资源的方法还要求该资源上每个锁的令牌都在 `If` 头中提交，否则返回 423，并带上指出锁根的
`lock-token-submitted` 错误：

- 锁覆盖它的根；深度为 infinity 时也覆盖根之下的一切，包括之后新建的资源；
- 删除或添加集合的成员（DELETE、MOVE 移走，以及 PUT、MKCOL、COPY、MOVE 移入）还需要集合本身上锁的令牌，
  包括深度 0 的锁，因为这种锁保护集合的成员列表；
- DELETE 和 MOVE 会带走以该资源及其下级为根的锁。

检查与修改是一步完成的。修改目录树的方法（PUT、DELETE、MKCOL、COPY、MOVE、PROPPATCH）先在 `Handler`
内部对它涉及的名字取得命名空间持有，然后才求值 `If`、确认锁并执行修改；回复之后才归还持有，对请求体流式
到达的 PUT 来说，就是最后一块写完之后。LOCK 在授予锁之前也对它的根取得持有，所以在某个资源（或者对深度
infinity 的锁来说，其上级）正在修改时，不会有锁被授予，同一个名字上的两次修改也不会交叠：

- 方法修改的名字上是独占持有（DELETE、MOVE 以及 COPY、MOVE 的目标是整个子树），被添加或删除成员的集合和
  COPY 的源上是共享持有；LOCK 对它的根取共享持有（深度 infinity 时覆盖子树），以及可能在其中创建空资源的
  父集合。共享持有之间互不等待，所以并发的 LOCK、对同一集合不同成员的并发 PUT 可以同时进行；
- GET、HEAD、PROPFIND 和 OPTIONS 不取持有，从不等待写操作；
- 一个请求要么一次取得全部持有，要么一个也不取，所以涉及两个名字的 COPY 和 MOVE 不会死锁；需要等待的请求
  按顺序排队，不占用 goroutine（请求被保留，持有空出后在自己的 goroutine 上继续），会与已排队请求冲突的新请求
  排在它之后，写操作不会饿死；
- 持有按名字建立索引，开销取决于名字的深度而与其他持有无关，保护它的互斥锁从不跨 `FileSystem` 调用持有。

持有属于单个 `Handler`：两个 `Handler` 服务同一棵树，或多台服务器共享一个 `LockSystem` 时，彼此看不到对方的持有。
一台服务器上授予的 LOCK，只有另一台上的修改查找锁时才会被检查到，因此已经通过检查的修改会完成，如同它恰在加锁前结束。

保存在其他服务器上的 `LockSystem` 可能失败。它实现 `LookupErrer`，`Handler` 用其 `LookupErr` 代替 `Lookup`；
无法访问时，其他方法返回的错误包裹 `ErrLockSystemUnavailable`。`Handler` 此时应答 503 并带 `Retry-After`，
而不是当作没有锁来执行修改：所有修改、LOCK、刷新与 UNLOCK 都如此。GET 与 PROPFIND 照常服务，`lockdiscovery`
不显示锁；失败期间被删除或移走的资源上的锁留待过期，并告知 `Logger`。

设置 `Principal` 后，每个锁记录加锁的主体，它的令牌只在该主体的请求中算作已提交（RFC 4918 6.4）：其他人修改
被锁资源时返回 423，与没提交令牌一样；其他人 UNLOCK 或刷新这个锁返回 403。`If` 头本身照旧求值，不论是谁发送。
不设置时，谁提交令牌都算。

## 后端

- **`Dir`** 通过 `os.Root` 访问目录，因此任何名字（包括 `..` 和符号链接）都出不了这个目录；指向外部的链接返回 403。
  PROPFIND 和 COPY 不会进入链接指向的集合，所以链接成环也不会无穷递归。

  `Dir` 把死属性存在旁路文件里：`/a/b.txt` 的在 `/a/.davprops/b.txt`，根集合的在 `/.davprops/.davprops`，
  格式为 JSON，先写临时文件再改名到位。所有以 `.davprops` 开头的名字（不分大小写）都被保留：列表中不出现，
  请求它们返回 403。属性随 MOVE 移动、随 COPY 复制、随 DELETE 删除；PUT 覆盖文件时保留属性，新建的资源不会
  继承之前同名资源的属性。设置 `Win32LastModifiedTime`（命名空间 `urn:schemas-microsoft-com:`，Windows 的
  Mini-Redirector 上传后会连同 `Win32CreationTime`、`Win32FileAttributes` 一起设置）时也会设置文件的修改时间。
  `Dir.Sub(name)` 把 `Dir` 下的一个目录当作另一个 `FileSystem` 的根，用于给每个用户一个家目录的服务器：它与
  `Dir` 共用 `os.Root` 和旁路属性，不打开任何东西，也不做 I/O，所以目录须先建好；它的根既不能删除也不能移动，
  `Sub` 的 `Close` 什么也不做。
- **`MemFS`** 是内存中的目录树，支持死属性，用于测试和临时用途。
- 自己实现：实现 `FileSystem` 与 `File`（`*os.File` 就是一个 `File`）；同时实现 `DeadPropsHolder` 的 `File`
  即可保存死属性。传给 `FileSystem` 的名字总是绝对、规整的路径。
- **`MemLS`** 在内存中保存锁；要在多台服务器间共享锁就自己实现 `LockSystem`。它按锁根的路径建立索引，
  一次查找的开销取决于名字的深度（深查找再加上其下被锁住的那部分子树），而不是锁的总数；过期通过按到期时间
  排序的堆完成，只处理到期的锁。`LockSystem` 原样保存 `LockDetails.Principal`，并用 `Get` 按令牌查找锁。`MemLS.SetMaxLocks` 可在使用中修改上限（跨配置重载保留锁的服务器），
  `Len` 统计活着的锁。

## 一致性测试

[litmus](https://github.com/notroot/litmus)（Debian 和 Ubuntu 打包的版本）在 `MemFS` 和 `Dir` 上都全部套件通过（basic、
copymove、props、locks、http，共 104 项）。CI 任务 `webdav-litmus` 会运行它（PATH 中有 litmus 时执行
`FIB_WEBDAV_LITMUS=1 go test -run TestLitmus ./webdav/`）。

同一个任务还用真实客户端访问 `Dir` 和 `MemFS`（两者都在 PATH 中时执行
`FIB_WEBDAV_CLIENTS=1 go test -run TestClients ./webdav/`）：

- **rclone**（webdav 后端，Debian 打包的 v1.60）：`copy` 一棵含空格、`%`、非 ASCII 名字、空文件和 3 MiB 文件的树，
  `check --download`、`lsf -R`、`cat`，服务端 `copyto`、`moveto` 和整树 `move`，`deletefile`、`mkdir`、`rmdir`、`purge`；
- **cadaver**，脚本驱动：`mkcol`、`put`、`get`、`propset`、`propget`、`propnames`、`lock`、`discover`、`unlock`、
  `copy` 和 `move`（属性随两者一起走）、`ls`、`rm`、`rmcol`。

没有运行 davfs2：它要挂载，CI 容器没有特权做不到。手工检查（2026-12-01，macOS 27）：`mount_webdav` 挂载 `Dir`，
建目录、写文件、2 MB 文件复制后逐字节比较、改名、递归复制、扩展属性（客户端存为 `._` AppleDouble 文件）和删除都正常；
它不发 PROPPATCH。没有试 Windows 资源管理器；`TestDirWin32Props` 发送它上传后发送的那个 PROPPATCH。

## 待审的决定

- **只读 `Handler` 报 `DAV: 1`** 而不是 `1, 2`：它拒绝 LOCK，macOS Finder 和 Windows 据此以只读方式挂载，而不是在第一次 LOCK 时出错。
- **`Hide` 只是不可见，不是不在树里**：隐藏成员仍属于所在集合，DELETE、COPY、MOVE 集合时一并处理，就像本地删除含点文件的目录一样。
- **`NoListing` 答 403**（同 nginx 的 `autoindex off`），不用 405：集合里的文件仍允许 GET，405 必须带一个列出 GET 的 Allow。
- **流式 PUT 超过 `MaxPutBytes` 立即答 413**，不等客户端发完，剩余部分按 fib 丢弃未读正文的方式丢弃。
- **`Offload` 是一个函数 `func(work func(error))`**，不是池类型或 `Executor` 接口：调用方自己的池
  （有界、超时、503）一行即可适配，nil 保持原行为。请求的 retain 由 `Handler` 负责，池无需了解 fib 的 `Context`。
- **设置 `Offload` 时，多范围请求得到整个文件**（200），使每个文件都经 `SendFile` 或有节奏的泵发出，
  不经 `ServeContent` 的 multipart 管道及其 goroutine。不设 `Offload` 时 GET 仍如以前经 `ServeContent`。
- **流式 PUT 等待写盘的数据超过 1 MiB 即暂停请求体**（常量，不是字段）：每个上传最多约 2 MiB，
  一块在写、一块在收。
- **无论是否设置 `Offload`，PROPFIND 都由 `OnWritable` 控制节奏**，不再用会等待的 `Write`；为此遍历改为
  迭代器（`walker`），顺序、链接与错误处理不变。
- **`MaxLocks` 默认 10000**（`Handler` 自建的 `MemLS`），对依赖无上限的用户是个变化（设负数恢复）；
  `NewMemLS` 建的 `MemLS` 除非设置 `MaxLocks` 否则不限。超过时 LOCK 答 503，`Retry-After: 60`。

- **`Dir` 用 `.davprops` 旁路文件保存死属性，而不用扩展属性。** 旁路文件在所有操作系统（包括 Windows）和所有文件系统上
  行为一致，不出 `os.Root`，也不需要标准库没有的系统调用（macOS 的 xattr 调用要 libc 跳板）。代价：以 `.davprops`
  开头的名字被保留（403）；MOVE 先改名资源再改名旁路文件，两步之间崩溃会丢失属性（新资源不会拾到残留的属性）；
  PROPFIND 对每个有属性的资源读一个小文件。
- **PUT 覆盖文件时保留死属性**，与 Apache 一样；通过 `Dir.Rename` 改名覆盖另一个文件时，自己没有属性就沿用被覆盖者的
  （先写临时文件再改名的上传也因此保留属性），自己有就替换。
- **`Win32LastModifiedTime` 同时设置文件修改时间**（尽力而为：失败仍返回 200 并保留属性）；`Win32CreationTime` 只保存。
- **`creationdate` 是 `os.FileInfo` 上的可选接口**（`CreationTimer`），并回退到 `Sys()`，这样自定义 `FileSystem`
  不用给 `FileSystem` 加方法就能提供。Linux 上 `Dir` 通过 root 以 `O_PATH` 打开资源再调 statx，PROPFIND 每报告一个
  资源的该属性就做一次，`allprop` 也会。应由基准任务测量：Linux 上对含数千文件的 `Dir` 集合做 PROPFIND Depth 1
  `allprop` 的前后对比（每个成员多一次 statx 和一次旁路文件查找）。
- **配额属性报告整个文件系统**，每个资源都一样，与 mod_dav_fs 相同，而不是集合子树所占空间；NetBSD 没有。
- **锁超时默认上限一小时**，`Infinite` 和没有 `Timeout` 也一样，避免消失的客户端永远占着锁；`MaxLockTimeout < 0`
  取消上限。
- **未设置 `Handler.Principal` 时谁提交锁令牌都接受**：本包不做认证，只有由前面的认证提供的 `Principal`
  钩子才能让它检查提交者是否为锁的所有者（RFC 4918 6.4）。设置后，其他主体的令牌不算已提交（修改返回 423），
  其 UNLOCK 或刷新返回 403 而不是 409 或 412，这会透露锁存在；主体按字符串比较，包括 ""（匿名）。`If` 头中
  所有未取反的状态令牌都算已提交，而不只是成立的那个列表里的。
- **检查再修改的原子性由 `Handler` 中的命名空间锁保证**，而不是像 `x/net/webdav` 那样由 `LockSystem` 的
  `Confirm` 保证，这样持有也能覆盖处理函数返回后才结束的流式 PUT，COPY 和 MOVE 也能一次取得两个名字。
  `LockSystem` 新增 `Get`（按令牌取锁，供 `Principal` 使用），`LockDetails` 新增 `Principal`；自己实现的
  `LockSystem` 需要加上 `Get`。持有属于单个 `Handler`，不能为通过其他 `Handler` 或服务器对共享的
  `FileSystem`、`LockSystem` 所做的修改排序。
- **修改遇到冲突时等待而不是失败**，不论要等多久：LOCK、对集合的 MOVE 或 DELETE 会等其下的流式 PUT 完成（或
  失败）。读操作从不等待。等待中的请求如果客户端已离开，轮到它时直接丢弃。没有单独的超时：被等待的 PUT 受
  服务器的请求超时约束。
- **命名空间持有和 `MemLS` 各用一个互斥锁**，每次修改和每次锁查找都要取；锁内的工作量现在取决于名字的深度，
  而不是锁或请求的数量。
- **对集合 GET 返回 HTML 列表**，而不是 405。
- **`getcontenttype` 按扩展名判断**，否则为 `application/octet-stream`，GET 也发同样的值，不嗅探内容（嗅探要读
  PROPFIND 列出的每个文件）。
- **COPY 遇到第一个失败就停止**并返回该错误，而不是用 207 列出每个失败的成员；副本不留任何部分，目标保持原样。
- **原子写入通过 `FileSystem` 接口用临时名加重命名实现**，因此适用于任何后端：文件覆盖文件是一次 `Rename`（在 `Dir` 和
  `MemFS` 上是原子的）；其他情况，或该 `Rename` 被拒绝时，先把目标重命名到一边、事后删除，这样是安全的，但目标会有片刻不存在。
- **以 `.fib-webdav-` 开头的名字是保留的**：任何方法都返回 403（作为 `Destination` 也是，`If` 中指向它的列表永不成立），
  并在列表、PROPFIND 和 COPY 中隐藏，包括用其他方式放进 `Dir` 的这类文件。
- **PUT 覆盖文件时保留其权限位**（通过 `Chmod`，`File` 有该方法时，如 `*os.File`）**和死属性**，但不保留属主；对符号链接或
  硬链接，PUT 会用新文件替换链接本身，而不是写穿到链接目标。`Stat` 失败且不是"不存在"的名字（如指向 `Dir` 之外的链接），
  PUT 返回该错误（403）。
- **重命名前不 fsync**：崩溃可能丢失服务器已应答的 PUT，和没有临时文件时一样。崩溃也会留下临时文件，虽然隐藏但占用空间；
  不会自动清理。
- **默认拒绝 PROPFIND Depth infinity**（`AllowPropfindInfinity` 为 false），返回 403 和
  `propfind-finite-depth`（RFC 4918 9.1），与 Apache mod_dav 的默认一致；没有 Depth 头的 PROPFIND 按 RFC 4918
  视为 infinity，同样拒绝。资源不存在时仍先返回 404。客户端（litmus、Finder、Windows、davfs2、rclone）用 Depth 1
  逐个集合列出。
- **`MaxPropfindResponses` 默认 100000**，超过时在 207 内以请求 URL 的 507 response 截断，而不是拒绝：列表开始
  流式发送后状态码已无法更改；这个上限约束的是一次请求的时间和工作量，内存已由流式发送约束。
- **207 开始流式发送后 PROPFIND 出错**时，以出错位置的错误 response 结束一个格式完整的响应体（见“大目录树上的
  PROPFIND”），而不是断开连接或流让客户端看到不完整的响应体：fib 的 handler API 没有中止响应的办法，格式完整的响应体
  也让客户端能保留已收到的部分。
- **PROPFIND 按 `FileSystem` 给出的顺序列出成员**，不再按名字排序，因为排序需要把整个集合放进内存；`MemFS`
  自己会排序。
- **ETag 在后端能做到时区分每一次写入**：实现了 `ETager` 的 `os.FileInfo` 给出自己的 ETag（`MemFS` 的带有每次修改都会
  递增的版本号）；否则 ETag 由修改时间和大小组成，Unix 上再加 inode。`Dir` 在关闭每个写过的文件时给它一个独有的修改
  时间：取当前时间（精确到微秒）与上一次给出的时间加一微秒中较晚的一个。文件系统自己的时间太粗（Linux 上是一个 jiffy），
  而 PUT 写入的新文件又可能用上被替换文件释放的 inode，没有这一步，短时间内两次同样大小的写入可能得到相同的 ETag，指向前
  一个 ETag 的 `If` 或 `If-Match` 仍然成立。时间精度粗于一微秒的文件系统（FAT、HFS+）上仍可能如此。因此新内容不会把被替换
  文件的 `Win32LastModifiedTime` 当作修改时间，但该属性会保留；COPY 两者都保留。
- **`Dir.Sub` 是视图，不是用 `os.Root.OpenRoot` 打开的独立 `Dir`**：它不占文件描述符，每个用户一个家目录的服务器
  因此不会每个用户占一个；它与 `Dir` 共用属性锁和写入时间戳，`Dir` 和它的各个 `Sub` 可以同时服务同一批文件。它不负责
  建目录，那是 I/O，由调用方放到可以阻塞的地方去做。

- **`OnPut` 传名字而不传 `Context`**：上传因客户端离开而放弃时，它可能在请求结束后才被调用，那时 `Context` 已属于另一个请求。
