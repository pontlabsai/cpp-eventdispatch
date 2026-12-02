// Unit tests: the trunk's levels and their hooks.
#include <iostream>
#include <sstream>

#include <eventdispatch/eventdispatch.hpp>

namespace ed = eventdispatch;
using ed::json;
using namespace std::chrono_literals;

static int failures = 0;
#define CHECK(c)                                                              \
  do {                                                                        \
    if (!(c)) {                                                               \
      ++failures;                                                             \
      std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK(" #c ") failed\n"; \
    }                                                                         \
  } while (0)

template <class F>
bool until(F cond, std::chrono::milliseconds limit = 5000ms) {
  auto end = std::chrono::steady_clock::now() + limit;
  while (!cond()) {
    if (std::chrono::steady_clock::now() > end) return false;
    std::this_thread::sleep_for(2ms);
  }
  return true;
}

struct Log {
  std::mutex mu;
  std::vector<std::string> l;
  void add(std::string s) {
    std::lock_guard<std::mutex> g(mu);
    l.push_back(std::move(s));
  }
  bool has(const std::string& s) {
    std::lock_guard<std::mutex> g(mu);
    return std::find(l.begin(), l.end(), s) != l.end();
  }
  std::string str() {
    std::lock_guard<std::mutex> g(mu);
    std::string o;
    for (auto& s : l) o += s + " ";
    return o;
  }
};
Log LOG;

std::string tag(const json& j) { return j.is_string() ? j.get<std::string>() : j.dump(); }

struct Rec : ed::CommonEvent {
  using CommonEvent::CommonEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override {
    LOG.add("d:" + tag(a[0]));
    return nullptr;
  }
  void finish(ed::EventDispatch&, const ed::Args& a) override { LOG.add("f:" + tag(a[0])); }
};

struct Then : Rec {
  using Rec::Rec;
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    Rec::finish(d, a);
    ed::enqueue_on(d, {ed::item("Rec", 2)});
  }
};

struct Bad : Rec {
  using Rec::Rec;
  json dispatch(ed::EventDispatch&, const ed::Args&) override { throw std::runtime_error("boom"); }
};

void reset() {
  std::lock_guard<std::mutex> g(LOG.mu);
  LOG.l.clear();
}

void test_core() {
  reset();
  ed::Blackboard bb;
  ed::EventDispatch d(&bb, "core");
  CHECK(*bb.get<ed::EventDispatch*>("core") == &d);
  auto t = ed::event_type<Rec>();
  int a = d.reserve_event_id(), b = d.reserve_event_id();
  d.dispatch(t->make(a, &bb), json::array({1}));
  d.dispatch(t->make(b, &bb), json::array({2}));
  CHECK(until([&] { return LOG.has("f:1") && LOG.has("f:2") && d.live_events() == 0; }));
  CHECK(a == 0 && b == 1);
  CHECK(d.reserve_event_id() <= 1);  // ids are recycled
  d.dispatch_switch = false;
  bool refused = false;
  try {
    d.dispatch(t->make(5, &bb), json::array({5}));
  } catch (const ed::SwitchOff&) {
    refused = true;
  }
  CHECK(refused);
}

void test_queue() {
  reset();
  ed::Blackboard bb;
  bb.set("Rec", ed::event_type<Rec>());
  bb.set("Then", ed::event_type<Then>());
  bb.set("Bad", ed::event_type<Bad>());
  ed::BlackboardQueueCVED q(bb, "t");
  q.logger = ed::discard_logger();
  q.start();
  q.enqueue(ed::item("Then", 1));
  CHECK(until([&] { return LOG.has("f:2"); }));
  CHECK(LOG.str() == "d:1 f:1 d:2 f:2 ");
  // a producer may use the blackboard keys directly
  (*bb.get<ed::QueuePtr>("t_queue"))->add(ed::item("Rec", 3));
  (*bb.get<ed::ConditionPtr>("t_cv"))->notify_all();
  CHECK(until([&] { return LOG.has("f:3"); }));
  // failures: dispatch error skips finish; bad items are dropped
  q.enqueue(ed::item("Bad", 4), json::array(), ed::item("Nope", 5), json::array({"Rec"}), ed::item("Rec", 6));
  CHECK(until([&] { return LOG.has("f:6") && q.live_events() == 0; }));
  CHECK(!LOG.has("f:4"));
  q.stop();
  q.join();
  int first = q.reserve_event_id(), n = 1;
  while (q.reserve_event_id() != first && n < 2 * ed::MAX_EVENT_ID) ++n;
  CHECK(n == ed::MAX_EVENT_ID);  // ids cycle modulo MAX_EVENT_ID
}

struct Gated : ed::BlackboardQueueCVED {
  using BlackboardQueueCVED::BlackboardQueueCVED;
  ~Gated() override { shutdown(); }
  std::mutex mu;
  int n = 0;
  std::vector<bool> seen;
  bool prior_cb(ed::Blackboard& bb) override {
    {
      std::lock_guard<std::mutex> g(mu);
      if (++n == 1) return false;
    }
    return BlackboardQueueCVED::prior_cb(bb);
  }
  void after_drain(ed::Blackboard&, bool open) override {
    std::lock_guard<std::mutex> g(mu);
    seen.push_back(open);
  }
  bool do_dispatch(ed::Blackboard& bb, const ed::Item& it) override {
    ed::Item r = it;
    if (r[0] == "Alias") r[0] = "Rec";
    return BlackboardQueueCVED::do_dispatch(bb, r);
  }
};

void test_branch() {
  reset();
  ed::Blackboard bb;
  bb.set("Rec", ed::event_type<Rec>());
  Gated g(bb, "t");
  g.start();
  g.enqueue(ed::item("Alias", 1));
  CHECK(until([&] { return LOG.has("f:1"); }));
  std::lock_guard<std::mutex> l(g.mu);
  CHECK(g.seen.size() >= 2 && !g.seen[0] && g.seen[1]);
}

void test_cs() {
  reset();
  ed::Blackboard bb;
  bb.set("Rec", ed::event_type<Rec>());
  ed::CSBQCVED d(bb, "t");
  d.start();
  ed::Handoff::set_hook([](const std::string& site) {
    if (site == "semaphore.acquire") std::this_thread::sleep_for(50ms);
  });
  d.enqueue(ed::item("CSWait", "a", "w1", "Rec", 1), ed::item("CSRelease", "a", 0, 0));
  CHECK(until([&] { return LOG.has("f:1"); }));
  ed::Handoff::set_hook(nullptr);
  d.enqueue(ed::item("CSWait", "b", "w2", "Rec", 2));
  CHECK(until([&] { auto s = d.semaphore("b"); return s && s->waiting("w2"); }));
  d.clear_cs_waits(bb);
  CHECK(until([&] { return d.live_events() == 0 && !d.semaphore("b"); }));
  std::this_thread::sleep_for(20ms);
  CHECK(!LOG.has("f:2"));
}

struct Step : ed::SimEvent {
  using SimEvent::SimEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[1]; }
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    std::ostringstream o;
    o << tag(a[0]) << "@" << dynamic_cast<ed::Clocked&>(d).now();
    LOG.add(o.str());
    std::vector<ed::Item> next(a.begin() + 2, a.end());
    ed::enqueue_on(d, next);
  }
};

// Nothing queued, scheduled or live, held for 20 polls in a row: between
// taking an item off the queue and scheduling it, all three read zero
// for a moment, so one reading is not enough.
template <class D>
void quiet(D& d) {
  int stable = 0;
  until([&] {
    stable = d.queue_length() == 0 && d.scheduled_events() == 0 && d.live_events() == 0 ? stable + 1 : 0;
    return stable >= 20;
  });
}

struct Engine : ed::SimClockCSBQCVED {
  using SimClockCSBQCVED::SimClockCSBQCVED;
  ~Engine() override { shutdown(); }
  std::vector<std::pair<double, double>> steps;
  void step_world(double from, double to) override { steps.emplace_back(from, to); }
  bool engine_attached() const override { return true; }
};

void test_sim() {
  reset();
  ed::Blackboard bb;
  bb.set("S", ed::event_type<Step>());
  {
    ed::SimClockCSBQCVED d(bb, "s");
    d.start();
    d.enqueue(ed::item("S", "a", 3, json::array({"S", "c", 1})), ed::item("S", "b", 2, json::array({"S", "d", 2})), ed::item("S", "e", 4));
    quiet(d);
    CHECK(LOG.str() == "b@2 a@3 e@4 d@4 c@4 ");  // ties fire in quote order
    CHECK(!d.cancel(0) && !d.cancel(12345));
  }
  ed::Blackboard bb2;
  bb2.set("S", ed::event_type<Step>());
  Engine e(bb2, "s");
  e.start();
  e.enqueue(ed::item("S", "a", 2, json::array({"S", "b", 3})));
  quiet(e);
  CHECK(e.steps.size() == 2 && e.steps[0] == std::make_pair(0.0, 2.0) && e.steps[1] == std::make_pair(2.0, 5.0));
}

struct Quick : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[0]; }
  json run_outcome(ed::EventDispatch&, const ed::Args& a) override {
    if (a.size() > 1) set_actual_duration(a[1].get<double>());
    return "DONE";
  }
};

struct Slow : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json run_outcome(ed::EventDispatch&, const ed::Args&) override {
    wait_preempt();
    return "STOPPED";
  }
};

struct RecEngine : ed::SimClockRecordingDispatch {
  using SimClockRecordingDispatch::SimClockRecordingDispatch;
  ~RecEngine() override { shutdown(); }
  void step_world(double, double) override {}
  bool engine_attached() const override { return true; }
};

void test_recording() {
  reset();
  {
    ed::Blackboard bb;
    bb.set("Q", ed::recording_event_type<Quick>());
    bb.set("S", ed::event_type<Step>());
    ed::SimClockRecordingDispatch d(bb, "s");
    d.start();
    d.enqueue(ed::item("Q", 4, 1));
    quiet(d);
    auto r = d.recordings()->snapshot();
    CHECK(r.size() == 1 && r[0]["t"] == 4.0 && r[0]["event"] == "Quick" && d.now() == 1);
    d.enqueue(ed::item("S", "next", 1));  // quoted at the settled clock
    quiet(d);
    CHECK(LOG.has("next@2"));
  }
  {
    ed::Blackboard bb;
    bb.set("Q", ed::recording_event_type<Quick>());
    RecEngine e(bb, "s");
    e.logger = ed::discard_logger();
    e.start();
    e.enqueue(ed::item("Q", 4, 1));
    quiet(e);
    CHECK(e.now() == 4);  // settling refused with an engine attached
  }
  {
    ed::Blackboard bb;
    bb.set("S", ed::recording_event_type<Slow>());
    ed::WallClockRecordingDispatch w(bb, "w");
    w.start();
    w.enqueue(json::array({"S"}));
    CHECK(until([&] { return w.running_recordings().size() == 1; }));
    CHECK(w.cancel(0));
    auto recs = w.recordings()->take(2000ms);
    CHECK(recs.size() == 1 && recs[0]["outcome"] == "PREEMPTED" && recs[0]["partial_outcome"] == "STOPPED");
  }
}

int main() {
  test_core();
  test_queue();
  test_branch();
  test_cs();
  test_sim();
  test_recording();
  std::cout << (failures ? "FAILED: " : "ok: ") << failures << " failure(s)\n";
  return failures ? 1 : 0;
}
