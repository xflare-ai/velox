#pragma once
#include <sys/socket.h>
#include "Wire.h"
#if !C68B_LIVE
#include "InterruptTest.h"
#endif

namespace opraw {
// Two inherited UNIX streams. Only the supervisor can advance task barriers.
// The sink cannot supply the run pin or issue a new task.
struct Channel {
  int fd;
  explicit Channel(const char* name, int seconds) : fd(stoi(env(name))) {
    timeval timeout{seconds, 0};
    check(fd >= 3 &&
          !setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) &&
          !setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)),
          "IPC timeout");
  }
  bool sendAll(string_view data, U& error) const {
    while (!data.empty()) {
      auto n = send(fd, data.data(), data.size(), MSG_NOSIGNAL);
      if (n <= 0) {
        error = n < 0 ? errno : 0;
        return false;
      }
      data.remove_prefix(n);
    }
    return true;
  }
  template <class T>
  bool receive(T& value, U& error) const {
    static_assert(is_trivially_copyable_v<T>);
    auto dst = reinterpret_cast<char*>(&value);
    for (size_t left = sizeof(T); left;) {
      auto n = recv(fd, dst, left, 0);
      if (n <= 0) {
        error = n < 0 ? errno : 0;
        return false;
      }
      left -= n;
      dst += n;
    }
    return true;
  }
  void publish(string_view data) const {
    U err = 0;
    check(sendAll(data, err), "supervisor write");
  }
  void barrier(U expected) const {
    U observed, err = 0;
    check(receive(observed, err) && observed == expected, "supervisor barrier");
  }
  [[gnu::noinline]] U transfer(
      string_view data, string_view expected, U& error) const {
    U length = data.size();
    if (!sendAll(bytes(length), error))
      return missing;
#if !C68B_LIVE
    auto interrupt = env("C68B_INTERRUPT");
    if (!interrupt.empty()) {
      // Fill the send queue first, so the interrupted syscall has copied
      // zero bytes. Linux can otherwise return a successful partial count.
      bool sending = interrupt == "send";
      if (sending) {
        while (!data.empty()) {
          auto n = send(fd, data.data(), data.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
          if (n < 0 && errno == EAGAIN)
            break;
          check(n > 0, "prime send");
          data.remove_prefix(n);
        }
        check(!data.empty(), "expected backpressure");
      } else {
        check(sendAll(data, error), "prime receive");
      }
      InterruptTest signal;
      U reply;
      bool ok = sending ? sendAll(data, error) : receive(reply, error);
      check(!ok && error == EINTR && signal.delivered, "expected EINTR");
      shutdown(fd, SHUT_WR);
      return missing;
    }
    if (env("C68B_PARTIAL_SEND") == "1") {
      if (sendAll(data.substr(0, length / 2), error) &&
          shutdown(fd, SHUT_WR) < 0)
        error = errno;
      return missing;
    }
#endif
    U received, sinkError;
    array<char, 56> ack;
    if (!sendAll(data, error) || !receive(sinkError, error))
      return missing;
    if (sinkError) {
      error = sinkError;
      return missing;
    }
    if (!receive(ack, error) || bytes(ack) != expected ||
        !receive(received, error) || !validTime(received))
      return missing;
    return received;
  }
};
} // namespace opraw
