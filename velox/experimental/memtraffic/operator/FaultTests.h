#pragma once
#if C68B_LIVE
#error Fake-only tests
#endif
namespace opraw {
inline void exerciseFaults(const Schedule& schedule) {
  int count = 0;
  for (auto fault : {Group::Open, Group::Id, Group::Map, Group::Enable,
                     Group::Read, Group::Eof, Group::Short, Group::Disable,
                     Group::Unmap, Group::Close}) {
    bool read = fault >= Group::Read && fault <= Group::Short;
    int slots = read ? 6 : fault == Group::Enable || fault == Group::Disable ? 1 : 4;
    for (int i = 0; i < slots; ++i) {
      auto store = make_unique<Store>();
      Listener l(*store, schedule, 8, true);
      auto& h = store->h;
      auto& g = l.group;
      g.inject = fault;
      g.target = i;
      if (l.start() && read) {
        if (i == 5) check(g.disable(), "disable");
        check(!g.direct(i, 100), "read fault");
      }
      l.teardown();
      if (read) {
        auto& d = h.direct[i];
        check(d.state == 1 && d.length == (fault == Group::Short ? 16 :
            fault == Group::Eof ? 0 : missing) &&
            d.error == (fault == Group::Read ? EIO : 0), "short/read/EOF");
      } else if (fault < Group::Read) {
        check(h.fail.stage == (fault == Group::Open ? 2 : fault == Group::Id ?
            1 : fault == Group::Map ? 3 : 5) && h.fail.error &&
            h.status == (fault == Group::Open ? 1 : 2), "acquisition");
      } else {
        check(h.fail.reason == Cleanup && h.fail.stage ==
            (fault == Group::Disable ? 15 : fault == Group::Unmap ? 17 : 18),
            "cleanup reason");
      }
      vector<int> expected;
      for (int stage : {17, 18})
        for (int j = 3; j >= 0; --j)
          if ((stage == 17 ? h.mapped : h.opened) & (1U << j))
            expected.push_back(stage * 10 + j);
      check(g.trace == expected &&
            (h.opened ^ h.closed) == (fault == Group::Close ? 1U << i : 0) &&
            (h.mapped ^ h.unmapped) == (fault == Group::Unmap ? 1U << i : 0),
            "reverse cleanup");
      ++count;
    }
  }
  for (int bits = 1; bits <= 7; ++bits) {
    auto store = make_unique<Store>();
    Listener l(*store, schedule, 8, true);
    check(l.start(), "setup");
    if (bits & 1) {
      for (auto& id : schedule.keys) {
        auto key = Listener::expected(id);
        auto token = l.enter(key);
        auto& row = store->rows[l.h.rows - 1];
        if (!(row.flags & 1)) l.h.strata[row.k].active = missing;
        l.leave(key, token, false);
        if (l.h.status) break;
      }
    }
    if (bits & 2) l.group.inject = Group::Close;
    l.teardown();
    l.deadline(bits & 4 ? 100 : 99, 100);
    check(l.h.fail.reason == U(bits) * 512 &&
          l.h.fail.stage == (bits & 1 ? 11 : bits & 2 ? 18 : 19), "first failure");
    ++count;
  }
  cout << "fake descriptor and reason cases " << count << endl;
}
} // namespace opraw
