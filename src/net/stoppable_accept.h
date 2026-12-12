#pragma once

// An accept() loop that another thread can stop without touching the
// listening socket while the loop may still be using it.
//
// Why: ClientServer and RaftTransport used to stop their accept thread by
// closing listen_fd_ from Stop() and setting it to -1, while AcceptLoop()
// read the same int to call accept(). That is a data race (TSan reported it
// in every test that stops a server). Worse, if the loop read the old number
// after close(), the kernel may already have handed that number to a new
// socket in the same process, and accept() would run on the wrong socket.
//
// Now: the accept thread waits in poll() on the listening socket AND on the
// read end of a pipe. Stop() writes one byte to the pipe, joins the thread,
// and only then closes both. The listening fd is written before the thread
// starts and closed after it ends, so the two threads never race on it.
// (shutdown() of a listening socket does not wake accept() on macOS, so it
// cannot be used for this.)

namespace net {

class AcceptStopper {
public:
    AcceptStopper() = default;
    ~AcceptStopper();
    AcceptStopper(const AcceptStopper&) = delete;
    AcceptStopper& operator=(const AcceptStopper&) = delete;

    // Creates the pipe. Call before starting the accept thread.
    bool Open();
    // Wakes the accept thread for good. Safe to call more than once.
    void Signal();
    // Closes the pipe. Call after the accept thread has been joined.
    void Close();

    // For the accept thread: blocks until a connection is ready or Signal()
    // was called. Returns the accepted fd, or -1 once stopped. Transient
    // accept() errors are retried internally.
    int Accept(int listen_fd);

private:
    int read_fd_ = -1;
    int write_fd_ = -1;
};

}  // namespace net
