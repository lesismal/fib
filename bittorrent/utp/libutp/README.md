# utp_echo: libutp over the loopback, for comparison with fib's uTP

`utp_echo.cpp` drives libutp (bittorrent/libutp, the C++ reference) the way
`bittorrent/utp/bench_test.go` drives fib's uTP: a 64 KiB burst written on one
connection and echoed back, timed. One process, two libutp contexts, each with
its own UDP socket on 127.0.0.1; the echo buffers what `utp_write` does not
take and resumes on the socket's writable state.

Build (the host has no C++ toolchain, so in a container with g++ and make):

```sh
git clone --depth 1 https://github.com/bittorrent/libutp.git /root/libutp
cp utp_echo.cpp /root/libutp/
docker run --rm -v /root/libutp:/src -w /src ubuntu:24.04 bash -c \
  'apt-get update -qq && apt-get install -y -qq g++ make &&
   make -j4 && g++ -O2 -DPOSIX -I. utp_echo.cpp libutp.a -lrt -o utp_echo'
/root/libutp/utp_echo $((256*1024*1024))
```

Results on the benchmark host (Ryzen 7 7800X3D, loopback, 256 MiB each way,
three runs): 140.3-140.5 MB/s, one way. The same shape through fib's uTP,
pinned to one core, is 583-598 MB/s (median ~594); with the whole engine,
~505 MB/s of a 64 KiB echoed burst. So fib's uTP carries about four times what
libutp's harness does per core, with the caveat that the harness is this C++
poll loop: it drains each socket whole and sets 4 MiB buffers, but it still
copies the echo through a 4 MiB pending buffer, and a better-tuned libutp
driver may do more.

The loop's first version read one datagram per `select` (3.5 MB/s); draining
each socket whole, setting non-blocking sockets and 4 MiB socket buffers is
what took it to 140 MB/s.
