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

It completes a 16 MiB transfer each way, but at 3.5 MB/s on the loopback: that
is not libutp's capability, it is this harness's pacing, and the comparison
with fib's ~505 MB/s is not yet a fair one. What to fix is the harness, not
libutp: the poll loop reads one datagram per iteration and the echo's
backpressure may be keeping the window from filling. The comparison stays
open (M4-T09) until it runs at the speed a loopback transfer should.
