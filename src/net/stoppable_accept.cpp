#include "net/stoppable_accept.h"

#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>

namespace net {

AcceptStopper::~AcceptStopper() { Close(); }

bool AcceptStopper::Open() {
    int fds[2];
    if (::pipe(fds) != 0) return false;
    ::fcntl(fds[0], F_SETFD, FD_CLOEXEC);
    ::fcntl(fds[1], F_SETFD, FD_CLOEXEC);
    read_fd_ = fds[0];
    write_fd_ = fds[1];
    return true;
}

void AcceptStopper::Signal() {
    if (write_fd_ < 0) return;
    const char byte = 1;
    // One byte is enough: it is never read, so the pipe stays readable and
    // every later poll() returns at once. A full pipe (EAGAIN) cannot happen
    // with a 1-byte write per Stop(), and EINTR is retried.
    while (::write(write_fd_, &byte, 1) < 0 && errno == EINTR) {
    }
}

void AcceptStopper::Close() {
    if (read_fd_ >= 0) ::close(read_fd_);
    if (write_fd_ >= 0) ::close(write_fd_);
    read_fd_ = write_fd_ = -1;
}

int AcceptStopper::Accept(int listen_fd) {
    while (true) {
        pollfd fds[2] = {{read_fd_, POLLIN, 0}, {listen_fd, POLLIN, 0}};
        const int ready = ::poll(fds, 2, -1);
        if (ready < 0) {
            if (errno == EINTR) continue;
            return -1;  // poll itself failed: treat as stopped rather than spin
        }
        if (fds[0].revents != 0) return -1;  // Signal() was called
        if (fds[1].revents & (POLLERR | POLLNVAL)) return -1;
        if (fds[1].revents & POLLIN) {
            const int client = ::accept(listen_fd, nullptr, nullptr);
            if (client >= 0) return client;
            // The connection may have been reset between poll and accept
            // (ECONNABORTED), or we hit a transient limit: poll again.
        }
    }
}

}  // namespace net
