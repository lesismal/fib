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
| `MaxLockTimeout` | 1 小时 | 锁的最长时长；为负数时允许 `Infinite` |
| `MaxXMLBytes` | 1 MiB | PROPFIND、PROPPATCH、LOCK 请求体的上限（超过返回 413） |
| `Logger` | 无 | 每个返回 5xx 的请求及原因都会告诉它 |

PUT 的请求体走 fib 的请求体处理：不超过 `Config.MaxBodyBytes`（默认 16 MiB）的整块到达，一次写入；
开启 `Config.StreamRequestBody` 后，更大的请求体通过 `Context.OnBody` 边到边写入文件，不会整个放在内存里。
GET 和 HEAD 走 `http.ServeContent`，所以 Range、`If-None-Match`、`If-Modified-Since` 都可用，`Dir`
的文件在 HTTP/1 上用 sendfile(2) 发送。

## 方法

| 方法 | 说明 |
| --- | --- |
| OPTIONS | `DAV: 1, 2`，按资源类型给出 `Allow` |
| GET、HEAD | 文件用 `ServeContent`；集合返回一个简单的 HTML 列表 |
| PUT | 返回 201 或 204 并带新的 `ETag`；没有父集合返回 409；拒绝 `Content-Range`（400） |
| DELETE | 只接受 Depth infinity |
| MKCOL | 带请求体返回 415，资源已存在返回 405，没有父集合返回 409 |
| COPY、MOVE | `Destination`（必须同主机同前缀，否则 502）、`Overwrite`，COPY 的 `Depth` 为 0 或 infinity；死属性一并复制 |
| PROPFIND | Depth 0、1、infinity（默认）；`allprop`、`propname`、`prop`；207 Multi-Status |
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

## 锁与 If 头

每个方法都会求值 `If` 头（带标签和不带标签的列表、`Not`、状态令牌和实体标签）：没有一个列表成立就返回 412。
修改资源的方法还要求该资源上每个锁的令牌都在 `If` 头中提交，否则返回 423，并带上指出锁根的
`lock-token-submitted` 错误：

- 锁覆盖它的根；深度为 infinity 时也覆盖根之下的一切，包括之后新建的资源；
- 删除或添加集合的成员（DELETE、MOVE 移走，以及 PUT、MKCOL、COPY、MOVE 移入）还需要集合本身上锁的令牌，
  包括深度 0 的锁，因为这种锁保护集合的成员列表；
- DELETE 和 MOVE 会带走以该资源及其下级为根的锁。

## 后端

- **`Dir`** 通过 `os.Root` 访问目录，因此任何名字（包括 `..` 和符号链接）都出不了这个目录；指向外部的链接返回 403。
  PROPFIND 和 COPY 不会进入链接指向的集合，所以链接成环也不会无穷递归。

  `Dir` 把死属性存在旁路文件里：`/a/b.txt` 的在 `/a/.davprops/b.txt`，根集合的在 `/.davprops/.davprops`，
  格式为 JSON，先写临时文件再改名到位。所有以 `.davprops` 开头的名字（不分大小写）都被保留：列表中不出现，
  请求它们返回 403。属性随 MOVE 移动、随 COPY 复制、随 DELETE 删除；PUT 覆盖文件时保留属性，新建的资源不会
  继承之前同名资源的属性。设置 `Win32LastModifiedTime`（命名空间 `urn:schemas-microsoft-com:`，Windows 的
  Mini-Redirector 上传后会连同 `Win32CreationTime`、`Win32FileAttributes` 一起设置）时也会设置文件的修改时间。
- **`MemFS`** 是内存中的目录树，支持死属性，用于测试和临时用途。
- 自己实现：实现 `FileSystem` 与 `File`（`*os.File` 就是一个 `File`）；同时实现 `DeadPropsHolder` 的 `File`
  即可保存死属性。传给 `FileSystem` 的名字总是绝对、规整的路径。
- **`MemLS`** 在内存中保存锁；要在多台服务器间共享锁就自己实现 `LockSystem`。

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
- **谁提交锁令牌都接受**：本包不做认证，无法检查提交者是否为锁的所有者（RFC 4918 6.4）。`If` 头中所有未取反的
  状态令牌都算已提交，而不只是成立的那个列表里的。
- **对集合 GET 返回 HTML 列表**，而不是 405。
- **`getcontenttype` 按扩展名判断**，否则为 `application/octet-stream`，GET 也发同样的值，不嗅探内容（嗅探要读
  PROPFIND 列出的每个文件）。
- **COPY 遇到第一个失败就停止**并返回该错误，而不是用 207 列出每个失败的成员；流式 PUT 中途连接失败时，已写入的部分保留。
- **允许 PROPFIND Depth infinity**，而不是用 `propfind-finite-depth` 拒绝。
