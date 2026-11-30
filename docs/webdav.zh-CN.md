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
| `AllowPropfindInfinity` | false | 允许 PROPFIND 列出整棵树（Depth infinity，或没有 Depth 头）；否则返回 403 |
| `MaxPropfindResponses` | 100000 | 一次 PROPFIND 最多给出的 response 数，超过后在 207 内以 507 结束；负数为不限 |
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
| PROPFIND | Depth 0 和 1；infinity（没有 Depth 头也是它）需开启 `AllowPropfindInfinity`，否则 403 `propfind-finite-depth`；`allprop`、`propname`、`prop`；207 Multi-Status，流式发送 |
| PROPPATCH | 死属性，全部成功或全部不做：受保护属性返回 403，其余 424 |
| LOCK | 独占与共享写锁，Depth 0 或 infinity，`Timeout`，空请求体加 `If` 里的令牌即刷新；对未映射的 URL 加锁会创建空文件（201） |
| UNLOCK | `Lock-Token` 必须是该资源上的锁，否则 409 |

活属性：`resourcetype`、`displayname`、`getcontentlength`、`getcontenttype`、`getetag`、
`getlastmodified`、`supportedlock`、`lockdiscovery`。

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
- **COPY 遇到第一个失败就停止**并返回该错误，而不是用 207 列出每个失败的成员；流式 PUT 中途连接失败时，已写入的部分保留。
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
