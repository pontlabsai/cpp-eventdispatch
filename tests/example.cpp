// The README example.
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
  void finish(ed::EventDispatch& d, const ed::Args& args) override { ed::enqueue_on(d, {ed::item("Bye", args[0])}); }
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
