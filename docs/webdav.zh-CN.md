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

写入要么完整生效，要么不生效。PUT 把请求体写进目标旁边的临时文件，只有整个请求体写完后才重命名覆盖目标，所以上传失败或
中断时旧内容保留，期间的 GET 读到的是完整的旧内容；任何失败（包括连接断开）都会删除临时文件。COPY 先在临时名下建好副本，
MOVE 则是重命名；带 `Overwrite: T` 时，已有的目标先被挪到一边，新目标就位后才删除，就位失败则挪回原处，所以失败的 COPY
或 MOVE 不会改动目标，也不会留下复制了一半的树。文件覆盖文件是一次原子重命名。临时名以 `.fib-webdav-` 开头：这类名字是
保留的，任何请求都返回 403，列表、PROPFIND 和 COPY 都会跳过它们。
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
`getlastmodified`、`supportedlock`、`lockdiscovery`。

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
  PROPFIND 和 COPY 不会进入链接指向的集合，所以链接成环也不会无穷递归。`Dir` 不保存死属性。
- **`MemFS`** 是内存中的目录树，支持死属性，用于测试和临时用途。
- 自己实现：实现 `FileSystem` 与 `File`（`*os.File` 就是一个 `File`）；同时实现 `DeadPropsHolder` 的 `File`
  即可保存死属性。传给 `FileSystem` 的名字总是绝对、规整的路径。
- **`MemLS`** 在内存中保存锁；要在多台服务器间共享锁就自己实现 `LockSystem`。

## 一致性测试

[litmus](https://github.com/notroot/litmus)（Debian 和 Ubuntu 打包的版本）在 `MemFS` 上全部套件通过（basic、copymove、props、locks、
http，共 104 项），在 `Dir` 上 basic、copymove、http 通过；`Dir` 上 props 和 locks 套件只在设置死属性的用例失败。
CI 任务 `webdav-litmus` 会运行它（PATH 中有 litmus 时执行 `FIB_WEBDAV_LITMUS=1 go test -run TestLitmus ./webdav/`）。

## 待审的决定

- **`Dir` 不保存死属性**：对它 PROPPATCH 时每个属性都返回 403，与 `x/net/webdav` 的 `Dir` 一样。没有做旁路文件或
  扩展属性的存储；自己的 `FileSystem` 可以通过 `DeadPropsHolder` 加上。
- **锁超时默认上限一小时**，`Infinite` 和没有 `Timeout` 也一样，避免消失的客户端永远占着锁；`MaxLockTimeout < 0`
  取消上限。
- **谁提交锁令牌都接受**：本包不做认证，无法检查提交者是否为锁的所有者（RFC 4918 6.4）。`If` 头中所有未取反的
  状态令牌都算已提交，而不只是成立的那个列表里的。
- **对集合 GET 返回 HTML 列表**，而不是 405。
- **`getcontenttype` 按扩展名判断**，否则为 `application/octet-stream`，GET 也发同样的值，不嗅探内容（嗅探要读
  PROPFIND 列出的每个文件）。
- **没有 `creationdate`**：`FileSystem` 接口没有创建时间可报。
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
- **允许 PROPFIND Depth infinity**，而不是用 `propfind-finite-depth` 拒绝。
