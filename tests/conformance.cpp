// Runs the eventdispatch-spec conformance scenarios (spec/ submodule)
// against this implementation. Profiles: queue, cs, sim, recording.
//
//   conformance [--spec DIR] [--stress N] [--seed S] [--maxdelay MS] [--only PREFIX] [-v]
//
// --stress N runs every scenario N times with random delays (up to
// --maxdelay ms) at every hand-off (Handoff hook) and inside every
// fixture. Delays only perturb timing; every scenario must still pass.

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <set>
#include <sstream>

#include <eventdispatch/eventdispatch.hpp>

namespace ed = eventdispatch;
using ed::json;
using namespace std::chrono_literals;

namespace {

const std::set<std::string> IMPLEMENTED = {"queue", "cs", "sim", "recording"};
const char* ME = "cpp-eventdispatch";

// -- stress jitter --------------------------------------------------------

int STRESS = 0;
int MAX_DELAY_MS = 5;
std::mutex rng_mu;
std::mt19937_64 rng;

void jitter() {
  if (STRESS == 0) return;
  int d;
  {
    std::lock_guard<std::mutex> g(rng_mu);
    d = static_cast<int>(rng() % static_cast<unsigned>(MAX_DELAY_MS + 1));
  }
  if (d > 0)
    std::this_thread::sleep_for(std::chrono::milliseconds(d));
  else
    std::this_thread::yield();
}

void reseed(const std::string& seed, const std::string& id, int rep) {
  std::lock_guard<std::mutex> g(rng_mu);
  rng.seed(std::hash<std::string>{}(seed + ":" + id + ":" + std::to_string(rep)));
}

// -- comparison -------------------------------------------------------------

bool same(const json& a, const json& b) {
  if (a.is_number() && b.is_number()) return std::fabs(a.get<double>() - b.get<double>()) <= 1e-9;
  if (a.is_array() || b.is_array()) {
    if (!a.is_array() || !b.is_array() || a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i)
      if (!same(a[i], b[i])) return false;
    return true;
  }
  if (a.is_object() || b.is_object()) {
    if (!a.is_object() || !b.is_object() || a.size() != b.size()) return false;
    for (auto& [k, v] : a.items())
      if (!b.contains(k) || !same(v, b[k])) return false;
    return true;
  }
  return a == b;
}

// -- the world: the fixtures' trace and latches -------------------------------

struct Latch {
  std::mutex mu;
  std::condition_variable cv;
  bool open = false;
  void wait() {
    std::unique_lock<std::mutex> l(mu);
    cv.wait(l, [&] { return open; });
  }
  void release() {
    {
      std::lock_guard<std::mutex> g(mu);
      open = true;
    }
    cv.notify_all();
  }
};

struct World {
  std::mutex mu;
  json trace = json::array();
  std::map<std::string, std::shared_ptr<Latch>> latches;

  void add(json entry) {
    std::lock_guard<std::mutex> g(mu);
    trace.push_back(std::move(entry));
  }
  json snapshot() {
    std::lock_guard<std::mutex> g(mu);
    return trace;
  }
  std::shared_ptr<Latch> latch(const std::string& key) {
    std::lock_guard<std::mutex> g(mu);
    auto& l = latches[key];
    if (!l) l = std::make_shared<Latch>();
    return l;
  }
  void open_all() {
    std::vector<std::shared_ptr<Latch>> ls;
    {
      std::lock_guard<std::mutex> g(mu);
      for (auto& [k, l] : latches) ls.push_back(l);
    }
    for (auto& l : ls) l->release();
  }
};

using WorldPtr = std::shared_ptr<World>;

World& world_of(ed::Blackboard* bb) { return **bb->get<WorldPtr>("fx_world"); }

std::string key_of(const json& v) { return v.is_string() ? v.get<std::string>() : v.dump(); }

std::vector<ed::Item> items(const ed::Args& args, std::size_t from) {
  std::vector<ed::Item> out;
  for (std::size_t i = from; i < args.size(); ++i)
    if (args[i].is_array()) out.push_back(args[i]);
  return out;
}

double now_of(ed::EventDispatch& d) { return dynamic_cast<ed::Clocked&>(d).now(); }

// -- fixtures (spec conformance/fixtures.md) ---------------------------------

struct FxLog : ed::CommonEvent {
  using CommonEvent::CommonEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"dispatch", a[0]});
    return nullptr;
  }
  void finish(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"finish", a[0]});
  }
};

struct FxThen : FxLog {
  using FxLog::FxLog;
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"finish", a[0]});
    ed::enqueue_on(d, items(a, 1));
  }
};

struct FxId : ed::CommonEvent {
  using CommonEvent::CommonEvent;
  json dispatch(ed::EventDispatch&, const ed::Args&) override {
    jitter();
    return nullptr;
  }
  void finish(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"id", a[0], get_id()});
  }
};

struct FxFail : FxLog {
  using FxLog::FxLog;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"dispatch", a[0]});
    throw std::runtime_error("FxFail: dispatch error (expected)");
  }
};

struct FxLatch : FxLog {
  using FxLog::FxLog;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"dispatch", a[0]});
    world_of(blackboard).latch(key_of(a[1]))->wait();
    return nullptr;
  }
};

struct FxSwitchOff : FxLog {
  using FxLog::FxLog;
  json dispatch(ed::EventDispatch& d, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"dispatch", a[0]});
    d.dispatch_switch = false;
    return nullptr;
  }
};

struct FxFinishFail : FxLog {
  using FxLog::FxLog;
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    jitter();
    ed::enqueue_on(d, items(a, 1));
    world_of(blackboard).add({"finish", a[0]});
    throw std::runtime_error("FxFinishFail: finish error (expected)");
  }
};

// Sim fixtures quote synchronously: no delay in dispatch.
struct FxSim : ed::SimEvent {
  using SimEvent::SimEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[1]; }
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"finish", a[0], now_of(d)});
    ed::enqueue_on(d, items(a, 2));
  }
};

struct FxSimCancel : ed::SimEvent {
  using SimEvent::SimEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[1]; }
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"finish", a[0], now_of(d)});
    dynamic_cast<ed::SimClockCSBQCVED&>(d).cancel(a[2].get<int>());
  }
};

struct FxSimFinishFail : ed::SimEvent {
  using SimEvent::SimEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[1]; }
  void finish(ed::EventDispatch& d, const ed::Args& a) override {
    jitter();
    world_of(blackboard).add({"finish", a[0], now_of(d)});
    throw std::runtime_error("FxSimFinishFail: finish error (expected)");
  }
};

struct FxRec : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[1]; }
  json run_outcome(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    wake = a[3].get<bool>();
    if (a.size() > 4 && !a[4].is_null()) set_actual_duration(a[4].get<double>());
    return a[2];
  }
};

struct FxRecPing : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json dispatch(ed::EventDispatch&, const ed::Args&) override { return 1; }
  json run_outcome(ed::EventDispatch&, const ed::Args&) override {
    jitter();
    return "PONG";
  }
};

struct FxRecFail : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json dispatch(ed::EventDispatch&, const ed::Args& a) override { return a[1]; }
  json run_outcome(ed::EventDispatch&, const ed::Args&) override {
    jitter();
    throw std::runtime_error("FxRecFail: run_outcome error (expected)");
  }
};

struct FxRecWall : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json run_outcome(ed::EventDispatch&, const ed::Args& a) override {
    jitter();
    wake = a[2].get<bool>();
    return a[1];
  }
};

struct FxRecWallWait : ed::RecordingEvent {
  using RecordingEvent::RecordingEvent;
  json run_outcome(ed::EventDispatch&, const ed::Args& a) override {
    world_of(blackboard).add({"dispatch", a[0]});
    wait_preempt();  // no timeout: ends only by cancel
    jitter();
    return "STOPPED";
  }
  json on_preempt(ed::EventDispatch&) override {
    wake = false;
    return {{"note", "stopped"}};
  }
};

std::unique_ptr<ed::Blackboard> make_blackboard() {
  auto bb = std::make_unique<ed::Blackboard>();
  bb->set("fx_world", std::make_shared<World>());
  bb->set("FxLog", ed::event_type<FxLog>());
  bb->set("FxThen", ed::event_type<FxThen>());
  bb->set("FxId", ed::event_type<FxId>());
  bb->set("FxFail", ed::event_type<FxFail>());
  bb->set("FxLatch", ed::event_type<FxLatch>());
  bb->set("FxSwitchOff", ed::event_type<FxSwitchOff>());
  bb->set("FxFinishFail", ed::event_type<FxFinishFail>());
  bb->set("FxSim", ed::event_type<FxSim>());
  bb->set("FxSimCancel", ed::event_type<FxSimCancel>());
  bb->set("FxSimFinishFail", ed::event_type<FxSimFinishFail>());
  bb->set("FxRec", ed::recording_event_type<FxRec>());
  bb->set("FxRecPing", ed::recording_event_type<FxRecPing>());
  bb->set("FxRecFail", ed::recording_event_type<FxRecFail>());
  bb->set("FxRecWall", ed::recording_event_type<FxRecWall>());
  bb->set("FxRecWallWait", ed::recording_event_type<FxRecWallWait>());
  bb->set("CSWait", ed::event_type<ed::CSWait>());
  bb->set("CSRelease", ed::event_type<ed::CSRelease>());
  return bb;
}

// -- branches of trunk levels (fixtures.md#branches) ----------------------------

struct QueueGateOnce : ed::BlackboardQueueCVED {
  using BlackboardQueueCVED::BlackboardQueueCVED;
  ~QueueGateOnce() override { shutdown(); }
  bool closed_once = false;
  bool prior_cb(ed::Blackboard& bb) override {
    if (!closed_once) {
      closed_once = true;
      return false;
    }
    return BlackboardQueueCVED::prior_cb(bb);
  }
  void post_cb(ed::Blackboard& bb) override { world_of(&bb).add({"post_cb"}); }
  void after_drain(ed::Blackboard& bb, bool gate_open) override { world_of(&bb).add({"after_drain", gate_open}); }
};

struct QueueRouted : ed::BlackboardQueueCVED {
  using BlackboardQueueCVED::BlackboardQueueCVED;
  ~QueueRouted() override { shutdown(); }
  bool do_dispatch(ed::Blackboard& bb, const ed::Item& it) override {
    if (it.is_array() && !it.empty() && it[0] == "FxAlias") {
      ed::Item routed = it;
      routed[0] = "FxLog";
      return BlackboardQueueCVED::do_dispatch(bb, routed);
    }
    return BlackboardQueueCVED::do_dispatch(bb, it);
  }
};

struct CSTraced : ed::CSBQCVED {
  using CSBQCVED::CSBQCVED;
  ~CSTraced() override { shutdown(); }
  bool prior_cb(ed::Blackboard& bb) override {
    world_of(&bb).add({"prior_cb"});
    return CSBQCVED::prior_cb(bb);
  }
};

struct SimStepped : ed::SimClockCSBQCVED {
  using SimClockCSBQCVED::SimClockCSBQCVED;
  ~SimStepped() override { shutdown(); }
  void step_world(double from, double to) override { world_of(blackboard).add({"step", from, to}); }
};

std::unique_ptr<ed::BlackboardQueueCVED> make_dispatch(const std::string& kind, ed::Blackboard& bb) {
  std::unique_ptr<ed::BlackboardQueueCVED> d;
  if (kind == "queue") d = std::make_unique<ed::BlackboardQueueCVED>(bb, "fx");
  else if (kind == "cs") d = std::make_unique<ed::CSBQCVED>(bb, "fx");
  else if (kind == "sim") d = std::make_unique<ed::SimClockCSBQCVED>(bb, "fx");
  else if (kind == "sim-recording") d = std::make_unique<ed::SimClockRecordingDispatch>(bb, "fx");
  else if (kind == "wall-recording") d = std::make_unique<ed::WallClockRecordingDispatch>(bb, "fx");
  else if (kind == "queue-gate-once") d = std::make_unique<QueueGateOnce>(bb, "fx");
  else if (kind == "queue-routed") d = std::make_unique<QueueRouted>(bb, "fx");
  else if (kind == "cs-traced") d = std::make_unique<CSTraced>(bb, "fx");
  else if (kind == "sim-stepped") d = std::make_unique<SimStepped>(bb, "fx");
  else throw std::runtime_error("unknown dispatch " + kind);
  d->logger = ed::discard_logger();
  return d;
}

// -- expectations ---------------------------------------------------------------

int index_of(const json& trace, const json& entry) {
  for (std::size_t i = 0; i < trace.size(); ++i)
    if (same(trace[i], entry)) return static_cast<int>(i);
  return -1;
}

std::string check_trace(const json& trace, const json& exp) {
  if (exp.contains("equals") && !same(trace, exp["equals"]))
    return "trace != expected\n  got:  " + trace.dump() + "\n  want: " + exp["equals"].dump();
  for (auto& e : exp.value("contains", json::array()))
    if (index_of(trace, e) < 0) return "trace missing " + e.dump() + " (trace: " + trace.dump() + ")";
  for (auto& e : exp.value("absent", json::array()))
    if (index_of(trace, e) >= 0) return "trace has " + e.dump() + " (trace: " + trace.dump() + ")";
  for (auto& p : exp.value("order", json::array())) {
    int a = index_of(trace, p[0]), b = index_of(trace, p[1]);
    if (a < 0 || b < 0 || a >= b) return "order " + p[0].dump() + " < " + p[1].dump() + " violated (trace: " + trace.dump() + ")";
  }
  if (exp.contains("length") && trace.size() != exp["length"].get<std::size_t>())
    return "trace length " + std::to_string(trace.size()) + " != " + exp["length"].dump() + " (trace: " + trace.dump() + ")";
  return "";
}

std::string check_records(const std::vector<ed::Record>& records, const json& exp) {
  json want = exp.value("equals", json::array());
  if (records.size() != want.size())
    return std::to_string(records.size()) + " records, want " + std::to_string(want.size()) + ": " + json(records).dump();
  for (std::size_t i = 0; i < want.size(); ++i) {
    const json& r = records[i];
    for (auto& [k, v] : want[i].items()) {
      if (k == "$present") {
        for (auto& f : v)
          if (!r.contains(f.get<std::string>())) return "record " + std::to_string(i) + " lacks " + f.dump() + ": " + r.dump();
      } else if (k == "$absent") {
        for (auto& f : v)
          if (r.contains(f.get<std::string>())) return "record " + std::to_string(i) + " has " + f.dump() + ": " + r.dump();
      } else if (!r.contains(k) || !same(r[k], v)) {
        return "record " + std::to_string(i) + " " + k + " = " + (r.contains(k) ? r[k].dump() : "<absent>") + ", want " + v.dump() + ": " + r.dump();
      }
    }
  }
  return "";
}

template <class Sig, class QLen>
std::string settle_on(Sig signature, QLen queue_len) {
  auto deadline = std::chrono::steady_clock::now() + 5s;
  std::string last;
  int stable = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    std::string sig = signature();
    stable = sig == last ? stable + 1 : 0;
    last = sig;
    if (stable >= 15 && queue_len() == 0) return "";
    std::this_thread::sleep_for(10ms);
  }
  return "did not settle: queue, trace, records, live, scheduled = " + last;
}

// -- dispatch scenarios ------------------------------------------------------------

std::string run_core(const json& sc) {
  auto bb = make_blackboard();
  World& w = world_of(bb.get());
  auto d = std::make_unique<ed::EventDispatch>(bb.get(), "fx_dispatch");
  d->logger = ed::discard_logger();
  auto sig = [&] { return json({0, w.snapshot().size(), 0, d->live_events(), 0}).dump(); };
  std::string err;
  for (auto& st : sc["steps"]) {
    jitter();
    std::string op = st["op"];
    if (op == "dispatch_direct") {
      const json& it = st["item"];
      auto type = *bb->get<ed::EventTypePtr>(it[0].get<std::string>());
      auto ds = type->deserialize(*d, *bb, ed::Args(it.begin() + 1, it.end()));
      try {
        d->dispatch(type->make(ds.event_id, ds.blackboard), ds.args);
      } catch (const ed::SwitchOff&) {  // refused: the switch is off
      }
    } else if (op == "settle") {
      err = settle_on(sig, [] { return 0; });
    } else if (op == "switch") {
      d->dispatch_switch = st["on"].get<bool>();
    } else if (op == "expect") {
      if (st.contains("trace")) err = check_trace(w.snapshot(), st["trace"]);
    } else {
      err = "unknown op " + op + " for core";
    }
    if (!err.empty()) break;
  }
  w.open_all();
  d->wait_live();
  return err;
}

std::string run_dispatch(const json& sc) {
  if (sc["dispatch"] == "core") return run_core(sc);
  auto bb = make_blackboard();
  World& w = world_of(bb.get());
  auto d = make_dispatch(sc["dispatch"], *bb);
  auto* sim = dynamic_cast<ed::SimClockCSBQCVED*>(d.get());
  auto* cs = dynamic_cast<ed::CSBQCVED*>(d.get());
  auto* wall = dynamic_cast<ed::WallClockRecordingDispatch*>(d.get());
  auto records = [&]() -> std::vector<ed::Record> {
    auto log = bb->get<ed::RecordingLogPtr>(ed::RECORDINGS_KEY);
    return log ? (*log)->snapshot() : std::vector<ed::Record>{};
  };
  auto sig = [&] {
    return json({d->queue_length(), w.snapshot().size(), records().size(), d->live_events(), sim ? sim->scheduled_events() : 0}).dump();
  };
  d->start();
  std::string err;
  for (auto& st : sc["steps"]) {
    jitter();
    std::string op = st["op"];
    if (op == "inject") {
      d->enqueue_all(st["items"].get<std::vector<ed::Item>>());
    } else if (op == "settle") {
      err = settle_on(sig, [&] { return d->queue_length(); });
    } else if (op == "release_latch") {
      w.latch(key_of(st["key"]))->release();
    } else if (op == "switch") {
      d->dispatch_switch = st["on"].get<bool>();
    } else if (op == "clear_cs_waits") {
      if (cs) cs->clear_cs_waits(*bb, st.contains("key") && st["key"].is_string() ? st["key"].get<std::string>() : "");
    } else if (op == "cancel") {
      int id = st["event_id"].get<int>();
      if (sim) sim->cancel(id);
      if (wall) wall->cancel(id);
    } else if (op == "expect") {
      if (st.contains("trace")) err = check_trace(w.snapshot(), st["trace"]);
      if (err.empty() && st.contains("records")) err = check_records(records(), st["records"]);
    } else {
      err = "unknown op " + op;
    }
    if (!err.empty()) break;
  }
  w.open_all();
  if (cs) cs->clear_cs_waits(*bb);
  if (wall)
    for (int id : wall->running_recordings()) wall->cancel(id);
  d->stop();
  d.reset();  // joins run and waits for live events
  return err;
}

// -- composite semaphore unit scenarios -----------------------------------------------

struct Waiter {
  std::mutex mu;
  std::condition_variable cv;
  bool done = false, registered = false;
  json value;
  std::string error;
  std::thread th;
};

std::string run_unit(const json& sc) {
  ed::CompositeSemaphore cs(sc["keys"].get<std::vector<std::string>>());
  std::map<std::string, std::shared_ptr<Waiter>> waiters;
  std::vector<std::shared_ptr<Waiter>> all;
  std::function<std::string(const json&)> op = [&](const json& st) -> std::string {
    std::string o = st["op"];
    if (o == "acquire") {
      auto w = std::make_shared<Waiter>();
      all.push_back(w);
      std::string id = st["id"];
      w->th = std::thread([&cs, w, id] {
        json v;
        std::string e;
        try {
          v = cs.acquire(id, [&] {
            std::lock_guard<std::mutex> g(w->mu);
            w->registered = true;
            w->cv.notify_all();
          });
        } catch (const std::exception& ex) {
          e = ex.what();
        }
        std::lock_guard<std::mutex> g(w->mu);
        w->done = true;
        w->value = v;
        w->error = e;
        w->cv.notify_all();
      });
      std::unique_lock<std::mutex> l(w->mu);
      w->cv.wait_for(l, 5s, [&] { return w->registered || w->done; });
      if (st.value("expect_error", false)) return w->error.empty() ? "acquire " + id + " should fail" : "";
      if (!w->error.empty()) return "acquire " + id + " failed: " + w->error;
      waiters[id] = w;
      return "";
    }
    if (o == "release") {
      cs.release(st["key"], st.contains("status") ? st["status"] : json(nullptr));
      return "";
    }
    if (o == "add_left") {
      cs.add_left(st["key"]);
      return "";
    }
    if (o == "clear_left") {
      cs.clear_left(st["key"]);
      return "";
    }
    if (o == "forget") {
      waiters.erase(st["id"].get<std::string>());
      return "";
    }
    if (o == "repeat") {
      for (int i = 0; i < st["n"].get<int>(); ++i)
        for (auto& s : st["steps"])
          if (auto e = op(s); !e.empty()) return e;
      return "";
    }
    if (o == "expect") {
      for (auto& id : st.value("released", json::array())) {
        auto w = waiters[id.get<std::string>()];
        std::unique_lock<std::mutex> l(w->mu);
        if (!w->cv.wait_for(l, 200ms, [&] { return w->done; })) return id.get<std::string>() + " not released";
        if (st.contains("status") && !same(w->value, st["status"]))
          return id.get<std::string>() + " status " + w->value.dump() + ", want " + st["status"].dump();
      }
      for (auto& id : st.value("waiting", json::array())) {
        auto w = waiters[id.get<std::string>()];
        std::this_thread::sleep_for(20ms);
        std::lock_guard<std::mutex> g(w->mu);
        if (w->done) return id.get<std::string>() + " released early";
      }
      return "";
    }
    return "unknown op " + o;
  };
  std::string err;
  for (auto& st : sc["steps"])
    if (err = op(st); !err.empty()) break;
  cs.release_all(nullptr);
  for (auto& w : all)
    if (w->th.joinable()) w->th.join();
  return err;
}

}  // namespace

int main(int argc, char** argv) {
  std::string spec = "spec", seed = "1", only;
  bool verbose = false;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&] { return i + 1 < argc ? std::string(argv[++i]) : std::string(); };
    if (a == "--spec") spec = next();
    else if (a == "--stress") STRESS = std::stoi(next());
    else if (a == "--seed") seed = next();
    else if (a == "--maxdelay") MAX_DELAY_MS = std::stoi(next());
    else if (a == "--only") only = next();
    else if (a == "-v") verbose = true;
  }
  auto dir = std::filesystem::path(spec) / "conformance" / "scenarios";
  if (!std::filesystem::exists(dir)) {
    std::cerr << "no scenarios at " << dir << " (git submodule update --init)\n";
    return 2;
  }
  std::vector<json> scenarios;
  for (auto& e : std::filesystem::recursive_directory_iterator(dir))
    if (e.path().extension() == ".json") scenarios.push_back(json::parse(std::ifstream(e.path())));
  std::sort(scenarios.begin(), scenarios.end(), [](const json& a, const json& b) { return a["id"] < b["id"]; });

  if (STRESS > 0) ed::Handoff::set_hook([](const std::string&) { jitter(); });
  int passed = 0, skipped = 0, expected = 0;
  std::vector<std::string> failures;
  for (auto& sc : scenarios) {
    std::string id = sc["id"];
    if (!only.empty() && id.rfind(only, 0) != 0) continue;
    if (!IMPLEMENTED.count(sc.value("profile", ""))) {
      ++skipped;
      continue;
    }
    bool divergent = sc.contains("divergences") && sc["divergences"].contains(ME);
    std::string err;
    int reps = STRESS > 0 ? STRESS : 1;
    for (int rep = 0; rep < reps && err.empty(); ++rep) {
      reseed(seed, id, rep);
      try {
        err = sc.value("unit", "") == "composite_semaphore" ? run_unit(sc) : run_dispatch(sc);
      } catch (const std::exception& e) {
        err = std::string("exception: ") + e.what();
      }
      if (!err.empty() && STRESS > 0) err = "rep " + std::to_string(rep) + " (seed " + seed + "): " + err;
    }
    if (divergent) {
      if (!err.empty()) ++expected;
      else failures.push_back(id + ": listed as a divergence but passes; remove the entry");
    } else if (!err.empty()) {
      failures.push_back(id + ": " + err);
      if (verbose) std::cout << "FAIL  " << id << "\n";
    } else {
      ++passed;
      if (verbose) std::cout << "ok    " << id << "\n";
    }
  }
  ed::Handoff::set_hook(nullptr);
  for (auto& f : failures) std::cout << "FAIL " << f << "\n";
  std::cout << "cpp: " << passed << " passed, " << failures.size() << " failed, " << expected << " expected failures, " << skipped
            << " skipped (profile not claimed)";
  if (STRESS > 0) std::cout << "; stress " << STRESS << " reps, seed " << seed;
  std::cout << "\n";
  return failures.empty() ? 0 : 1;
}
