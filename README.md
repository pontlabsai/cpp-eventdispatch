# cpp-eventdispatch

C++17 implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched on its own thread, and finished — and only an event's
`finish` decides what is dispatched next.

**eventdispatch spec v0.3.3: base, sim, recording, on the trunk.**
Versions 0.3.x implement spec 0.3. The classes, their names, their
methods and their inheritance match the reference,
[python-eventdispatch](https://github.com/pontlabsai/python-eventdispatch).

Header-only. Needs a C++17 compiler, CMake 3.16+ and
[nlohmann/json](https://github.com/nlohmann/json) (fetched automatically
if it is not installed).

## Install

1. **Package:** this repository, tagged releases (`v0.3.3`); header-only.
2. **Install (CMake):** `FetchContent_Declare(eventdispatch GIT_REPOSITORY https://github.com/pontlabsai/cpp-eventdispatch GIT_TAG v0.3.3)`, `FetchContent_MakeAvailable(eventdispatch)`, then `target_link_libraries(app PRIVATE eventdispatch::eventdispatch)`. Or, with nlohmann/json installed, `cmake --install` it and `find_package(eventdispatch)`.
3. **Use:** `#include <eventdispatch/eventdispatch.hpp>`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch) · [Rust](https://github.com/pontlabsai/rust-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```cpp
#include <future>
#include <iostream>
#include <eventdispatch/eventdispatch.hpp>

namespace ed = eventdispatch;

std::promise<void> done;

// Greet prints, then hands off to the next event.
struct Greet : ed::CommonEvent {
  using CommonEvent::CommonEvent;
  ed::json dispatch(ed::EventDispatch&, const ed::Args& args) override {
    std::cout << "hello, " << args[0].get<std::string>() << "\n";
    return nullptr;
  }
  void finish(ed::EventDispatch& d, const ed::Args& args) override {
    ed::enqueue_on(d, {ed::item("Bye", args[0])});
  }
};

struct Bye : ed::CommonEvent {
  using CommonEvent::CommonEvent;
  ed::json dispatch(ed::EventDispatch&, const ed::Args&) override { return nullptr; }
  void finish(ed::EventDispatch&, const ed::Args& args) override {
    std::cout << "bye, " << args[0].get<std::string>() << "\n";
    done.set_value();
  }
};

int main() {
  ed::Blackboard blackboard;  // the blackboard is the registry
  blackboard.set("Greet", ed::event_type<Greet>());
  blackboard.set("Bye", ed::event_type<Bye>());

  ed::CSBQCVED d(blackboard, "main");
  d.start();
  // waits for a round of "a" and "b", then runs Greet
  d.enqueue(ed::item("CSWait", "a,b", "main", "Greet", "world"));
  d.enqueue(ed::item("CSRelease", "a,b", 0, 0));
  done.get_future().wait();
  d.stop();
  d.join();
}
```

## The trunk

Each class extends the one above it, and every level is usable on its
own and as a base to branch from (spec `trunk.md`):

| Class | Extends | Adds |
|---|---|---|
| `EventDispatch` | | `dispatch(event, args)` on its own thread, then `dispatch_finish`; the switch; pooled ids |
| `BlackboardQueueCVED` | `EventDispatch` | `<name>_queue`, `<name>_cv`, `<name>_hb` on the blackboard; `run(blackboard)` drains the queue |
| `CSBQCVED` | `BlackboardQueueCVED` | `CSWait` / `CSRelease`: the composite-semaphore gate |
| `SimClockCSBQCVED` | `CSBQCVED` | a sim clock; `step_world`, `cancel`, `now` |
| `SimClockRecordingDispatch` | `RecordingMixin<SimClockCSBQCVED>` | a record per completion, on the sim clock |
| `WallClockRecordingDispatch` | `RecordingMixin<CSBQCVED>` | a record per completion, on the wall clock |

1. **Blackboard**: shared by every dispatch on it. It holds the event
   types by name (`blackboard.set("Greet", event_type<Greet>())`), each
   dispatch (`<name>_dispatch`), its queue keys, the CS state
   (`volatile`) and `recordings`.
2. **Item**: a JSON array `[name, arg1, ...]`; `item(name, args...)`
   builds one. An event type's `deserialize(ed, blackboard, tokens)`
   turns the tokens into constructor and dispatch arguments.
3. **Event**: constructed as `(event_id, blackboard)`. `dispatch(ed, args)`
   does the work on its own thread (its result is the duration quote on
   a sim clock); `finish(ed, args)` runs when it returns and enqueues
   what is next. An exception in `dispatch` releases the event without
   `finish`; one in `finish` is logged and the dispatch carries on.
4. **Run**: `run(blackboard)` waits while `idle`, then runs one cycle:
   `prior_cb` (false closes the gate), `drain` → `do_dispatch(item)` per
   item, `post_cb`, then `after_drain(gate_open)`. `start`, `stop` and
   `join` run it on a thread.
5. **Switch**: `dispatch_switch = false` refuses dispatches (items are
   dropped) until it is turned back on.
6. **CS**: `CSWait` holds a pending item until every one of its lefts has
   been released by `CSRelease`; `clear_cs_waits(blackboard)` releases
   waits without their pending items.

### Branching

Subclass any level and override only the hooks you need:

```cpp
struct Routed : ed::BlackboardQueueCVED {
  using BlackboardQueueCVED::BlackboardQueueCVED;
  ~Routed() override { shutdown(); }  // stop run while the overrides are alive
  bool do_dispatch(ed::Blackboard& bb, const ed::Item& it) override {
    ed::Item r = it;
    if (r[0] == "Alias") r[0] = "Greet";
    return BlackboardQueueCVED::do_dispatch(bb, r);
  }
};
```

## Sim clock and recording

`SimClockCSBQCVED` runs events on a simulated clock that moves only when
an event completes: a `SimEvent`'s `dispatch` returns its duration, and
its `finish` runs at completion time, in completion-time order, ties in
quote order. Override `step_world` (and `engine_attached`) to step an
engine's world before each completion.

A `RecordingEvent` (override `run_outcome`; register with
`recording_event_type<E>()`) gets a record per completion from
`SimClockRecordingDispatch` or `WallClockRecordingDispatch`, in
`blackboard["recordings"]`; `take(timeout)` returns everything buffered.
On the wall clock, `cancel(id)` asks the event to stop
(`wait_preempt`), and its PREEMPTED record is written when it returns.

## Tests

The spec is a git submodule at `spec/`:

```bash
git submodule update --init
cmake -S . -B build && cmake --build build && ctest --test-dir build
./build/conformance --spec spec --stress 5 --seed 1   # random delays at every hand-off
```

`Handoff::set_hook` is the seam the stress mode uses: it is called
wherever work moves between threads, and random delays there must never
change an outcome.

## License

Apache-2.0
