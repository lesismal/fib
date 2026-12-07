package core

import "time"

// acceptRetryMin and acceptRetryMax bound how long a listener whose accept
// failed for want of resources waits before it is tried again: an IOCP
// accept slot that could not be posted again, for want of a socket or
// because AcceptEx failed, or an epoll or kqueue listener whose accept ran
// out of descriptors or memory. The wait starts at the first and doubles
// with each failure in a row, up to the second.
const (
	acceptRetryMin = 10 * time.Millisecond
	acceptRetryMax = time.Second
)

// nextAcceptRetry is how long an accept waits before its next attempt,
// after waiting last before its previous one: acceptRetryMin first, then
// twice the last wait, up to acceptRetryMax.
func nextAcceptRetry(last time.Duration) time.Duration {
	switch {
	case last < acceptRetryMin:
		return acceptRetryMin
	case last >= acceptRetryMax/2:
		return acceptRetryMax
	}
	return 2 * last
}
