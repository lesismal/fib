package core

import "syscall"

// stopListeningFD stops the listening socket fd from taking connections
// while keeping its descriptor: a listening socket that is shut down for
// reading stops listening, and accept on it fails.
func stopListeningFD(fd int) { _ = syscall.Shutdown(fd, syscall.SHUT_RD) }

// acceptRetryable reports whether an accept failed for the one connection it
// took, leaving the rest of the backlog to be accepted: ECONNABORTED, a
// client that reset while queued, and the network errors Linux's accept
// passes on from a pending connection (see accept(2)), which a caller is to
// treat like EAGAIN and accept again, and EPERM, a connection firewall rules
// refused.
func acceptRetryable(err error) bool {
	switch err {
	case syscall.ECONNABORTED, syscall.ENETDOWN, syscall.EPROTO, syscall.ENOPROTOOPT,
		syscall.EHOSTDOWN, syscall.ENONET, syscall.EHOSTUNREACH, syscall.EOPNOTSUPP,
		syscall.ENETUNREACH, syscall.EPERM:
		return true
	}
	return false
}
