#pragma once
#if C68B_LIVE
#error Synthetic transfer tests only
#endif
#include <signal.h>
#include <sys/socket.h>
#include "Wire.h"

namespace opraw {
// Deliver a single non-restarting signal to this thread, never another process.
struct InterruptTest {
  timer_t timer{};
  static inline volatile sig_atomic_t delivered = 0;
  static void mark(int) { delivered = 1; }
  InterruptTest() {
    struct sigaction action{};
    action.sa_handler = mark;
    sigemptyset(&action.sa_mask);
    check(!sigaction(SIGUSR1, &action, nullptr), "test sigaction");
    sigevent event{};
    event.sigev_notify = SIGEV_THREAD_ID;
    event.sigev_signo = SIGUSR1;
    event._sigev_un._tid = gettid();
    check(!timer_create(CLOCK_MONOTONIC, &event, &timer), "test timer");
    itimerspec due{};
    due.it_value.tv_nsec = 80000000;
    check(!timer_settime(timer, 0, &due, nullptr), "test alarm");
  }
  ~InterruptTest() { timer_delete(timer); }
};
} // namespace opraw
