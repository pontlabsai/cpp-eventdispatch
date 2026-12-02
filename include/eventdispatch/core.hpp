// eventdispatch: work runs as Events, each constructed from a serialized
// queue item, dispatched on its own thread, and finished -- and only an
// event's finish decides what is dispatched next.
//
// The root of the trunk (spec trunk.md#eventdispatch): Blackboard,
// Event, EventType, EventDispatch.
#pragma once

#include <any>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <typeinfo>
#include <unordered_map>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#if defined(__GNUG__)
#include <cxxabi.h>
#endif

namespace eventdispatch {

/// The eventdispatch specification version implemented: v0.3.x implement spec 0.3.
inline constexpr const char* SPEC_VERSION = "0.3";

using json = nlohmann::json;

/// A queue item: `[name, arg1, arg2, ...]`, as decoded from JSON.
using Item = json;

/// An event's dispatch arguments (the reference's `*args`): a JSON array.
using Args = json;

/// Builds an Item: `item("Greet", "world")`.
template <class... T>
Item item(const std::string& name, T&&... args) {
  Item it = json::array({name});
  (it.push_back(json(std::forward<T>(args))), ...);
  return it;
}

/// Raised by dispatch while the dispatch switch is off (spec core.md#dispatch-switch).
struct SwitchOff : std::runtime_error {
  SwitchOff() : std::runtime_error("dispatch switch is off") {}
};

// ---------------------------------------------------------------------
// blackboard
// ---------------------------------------------------------------------

/// The key/value store every dispatch and event on it shares (the
/// reference's blackboard dict). It is also the registry: event types
/// are kept under their names, each dispatch under `<name>_dispatch`,
/// its queue under `<name>_queue`, `<name>_cv` and `<name>_hb`, the CS
/// state under `volatile` and the recordings under `recordings`. Safe
/// for concurrent use.
class Blackboard {
 public:
  void set(const std::string& key, std::any value) {
    std::lock_guard<std::mutex> g(mu_);
    map_[key] = std::move(value);
  }

  /// The value under key as T, if it is set and is a T.
  template <class T>
  std::optional<T> get(const std::string& key) const {
    std::lock_guard<std::mutex> g(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) return std::nullopt;
    if (const T* v = std::any_cast<T>(&it->second)) return *v;
    return std::nullopt;
  }

  bool contains(const std::string& key) const {
    std::lock_guard<std::mutex> g(mu_);
    return map_.count(key) > 0;
  }

  void erase(const std::string& key) {
    std::lock_guard<std::mutex> g(mu_);
    map_.erase(key);
  }

  /// Sets key to create() unless it is already set; returns the value as T.
  template <class T, class F>
  T get_or_set(const std::string& key, F&& create) {
    std::lock_guard<std::mutex> g(mu_);
    auto it = map_.find(key);
    if (it == map_.end()) it = map_.emplace(key, std::any(T(create()))).first;
    return std::any_cast<T>(it->second);
  }

 private:
  mutable std::mutex mu_;
  std::unordered_map<std::string, std::any> map_;
};

/// A condition variable with a notify counter (the reference's
/// `<name>_cv` and the CS state's cs_cv): read generation() before
/// checking the condition, then wait on it, so a notify in between is
/// never lost.
class Condition {
 public:
  std::uint64_t generation() const {
    std::lock_guard<std::mutex> g(mu_);
    return gen_;
  }

  /// Blocks until a notify after seen.
  void wait(std::uint64_t seen) {
    std::unique_lock<std::mutex> l(mu_);
    cv_.wait(l, [&] { return gen_ != seen; });
  }

  /// As wait, giving up after timeout; false on timeout.
  template <class Rep, class Period>
  bool wait_for(std::uint64_t seen, std::chrono::duration<Rep, Period> timeout) {
    std::unique_lock<std::mutex> l(mu_);
    return cv_.wait_for(l, timeout, [&] { return gen_ != seen; });
  }

  void notify_all() {
    {
      std::lock_guard<std::mutex> g(mu_);
      ++gen_;
    }
    cv_.notify_all();
  }

 private:
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::uint64_t gen_ = 0;
};

// ---------------------------------------------------------------------
// logging and the stress seam
// ---------------------------------------------------------------------

enum class Level { Debug, Warn, Error };

/// Where a dispatch reports failures.
using Logger = std::function<void(Level, const std::string&)>;

inline Logger default_logger() {
  return [](Level level, const std::string& msg) {
    if (level != Level::Debug) std::fprintf(stderr, "eventdispatch %s: %s\n", level == Level::Warn ? "WARN" : "ERROR", msg.c_str());
  };
}

inline Logger discard_logger() {
  return [](Level, const std::string&) {};
}

/// The seam stress testing injects delays through: the hook is called
/// wherever work moves between threads -- an event's dispatch and
/// finish, a composite semaphore's acquire and release, the CS gate
/// ("gate", "gate.wait", "gate.open") and a CSWait's cleanup
/// ("cswait.cleanup"). Delays there must never change an outcome.
class Handoff {
 public:
  using Hook = std::function<void(const std::string&)>;

  static void set_hook(Hook hook) {
    std::lock_guard<std::mutex> g(mu());
    slot() = hook ? std::make_shared<Hook>(std::move(hook)) : nullptr;
  }

  static void at(const std::string& site) {
    std::shared_ptr<Hook> h;
    {
      std::lock_guard<std::mutex> g(mu());
      h = slot();
    }
    if (h) (*h)(site);
  }

 private:
  static std::mutex& mu() {
    static std::mutex m;
    return m;
  }
  static std::shared_ptr<Hook>& slot() {
    static std::shared_ptr<Hook> s;
    return s;
  }
};

// ---------------------------------------------------------------------
// events
// ---------------------------------------------------------------------

class EventDispatch;

/// One unit of work (spec core.md#lifecycle): the reference's Event,
/// constructed as `(event_id, blackboard)`. dispatch does the work on
/// its own thread; its result is the duration quote on a sim clock,
/// ignored elsewhere. When it returns, finish runs with the same
/// arguments and decides what happens next. If dispatch throws, the
/// event is released and finish is not called; if finish throws, the
/// error is logged and the dispatch carries on (spec core.md#errors).
class Event {
 public:
  Event(int event_id, Blackboard* blackboard) : event_id(event_id), blackboard(blackboard) {}
  virtual ~Event() = default;

  int get_id() const { return event_id; }

  virtual json dispatch(EventDispatch& ed, const Args& args) = 0;
  virtual void finish(EventDispatch& ed, const Args& args) = 0;

  const int event_id;
  Blackboard* const blackboard;
  /// The dispatch the event runs on; set when it is dispatched.
  std::atomic<EventDispatch*> event_dispatch{nullptr};
  /// Set when dispatch threw: finish is then skipped.
  std::atomic<bool> dispatch_failed{false};
};

/// The reference's CommonEvent: an Event whose type rejects an item with no tokens.
class CommonEvent : public Event {
 public:
  using Event::Event;
};

/// What EventType::deserialize returns: the constructor arguments and the dispatch arguments.
struct Deserialized {
  int event_id;
  Blackboard* blackboard;
  Args args;
};

/// What the blackboard keeps under an event's name: the event's class,
/// as C++ can hold it. deserialize is the reference's static
/// `deserialize(ed, blackboard, tokens)`; make calls the constructor.
/// Register with `blackboard.set("Greet", event_type<Greet>())`.
class EventType {
 public:
  virtual ~EventType() = default;
  /// Reserves an id and keeps every token as a dispatch argument; rejects an item with no tokens.
  virtual Deserialized deserialize(EventDispatch& ed, Blackboard& blackboard, const Args& tokens) const;
  virtual std::shared_ptr<Event> make(int event_id, Blackboard* blackboard) const = 0;
};

using EventTypePtr = std::shared_ptr<const EventType>;

template <class E>
class EventTypeOf : public EventType {
 public:
  std::shared_ptr<Event> make(int event_id, Blackboard* blackboard) const override {
    return std::make_shared<E>(event_id, blackboard);
  }
};

/// E's type, as the blackboard keeps it: `blackboard.set("Greet", event_type<Greet>())`.
template <class E>
EventTypePtr event_type() {
  return std::make_shared<EventTypeOf<E>>();
}

/// The name an event's records carry: its class name.
inline std::string event_name_of(const Event& event) {
  const char* raw = typeid(event).name();
#if defined(__GNUG__)
  int status = 0;
  std::unique_ptr<char, void (*)(void*)> d(abi::__cxa_demangle(raw, nullptr, nullptr, &status), std::free);
  std::string name = status == 0 && d ? d.get() : raw;
#else
  std::string name = raw;
  for (const char* p : {"class ", "struct "})
    if (name.rfind(p, 0) == 0) name = name.substr(std::string(p).size());
#endif
  auto colon = name.rfind("::");
  return colon == std::string::npos ? name : name.substr(colon + 2);
}

// ---------------------------------------------------------------------
// the root of the trunk
// ---------------------------------------------------------------------

/// The root level (spec trunk.md#eventdispatch): the reference's
/// `EventDispatch(blackboard, ed_id)`. dispatch starts the event on its
/// own thread; when its dispatch returns, dispatch_finish calls finish
/// (unless dispatch failed) and releases the event id. While the switch
/// is off, dispatch refuses (throws SwitchOff).
///
/// Every level is a class: subclass it and override only the hooks you
/// need. Destroy a dispatch only once its events have finished.
class EventDispatch {
 public:
  explicit EventDispatch(Blackboard* blackboard = nullptr, std::string ed_id = "")
      : blackboard(blackboard), ed_id(std::move(ed_id)) {
    if (blackboard && !this->ed_id.empty()) blackboard->set(this->ed_id, this);  // register self
  }

  virtual ~EventDispatch() { wait_live(); }

  EventDispatch(const EventDispatch&) = delete;
  EventDispatch& operator=(const EventDispatch&) = delete;

  Blackboard* const blackboard;
  const std::string ed_id;
  /// The dispatch switch (spec core.md#dispatch-switch).
  std::atomic<bool> dispatch_switch{true};
  Logger logger = default_logger();

  /// An id unique among live events; recycled.
  virtual int reserve_event_id() {
    std::lock_guard<std::mutex> g(id_mu_);
    if (!id_pool_.empty()) {
      int id = id_pool_.back();
      id_pool_.pop_back();
      return id;
    }
    return id_count_++;
  }

  virtual void release_event_id(int event_id) {
    std::lock_guard<std::mutex> g(id_mu_);
    id_pool_.push_back(event_id);
  }

  /// Runs event's dispatch on its own thread, then dispatch_finish.
  virtual void dispatch(std::shared_ptr<Event> event, Args args) {
    if (!dispatch_switch.load()) throw SwitchOff();
    event->event_dispatch = this;
    register_live(event->get_id());
    std::thread([this, event, args = std::move(args)] {
      Handoff::at("dispatch");
      event->dispatch_failed = false;
      if (!guard("dispatch", *event, [&] { event->dispatch(*this, args); })) event->dispatch_failed = true;
      Handoff::at("finish");
      dispatch_finish(event, args);
    }).detach();
  }

  /// Calls finish unless dispatch failed; then unregisters the event and releases its id.
  virtual void dispatch_finish(std::shared_ptr<Event> event, const Args& args) {
    if (!event->dispatch_failed) guard("finish", *event, [&] { event->finish(*this, args); });
    int id = event->get_id();
    release_event_id(id);
    unregister_live(id);
  }

  /// Events dispatched whose finish has not returned (the reference's thread_registry size).
  std::size_t live_events() const {
    std::lock_guard<std::mutex> g(live_mu_);
    return live_.size();
  }

  /// Blocks until no event is live.
  void wait_live() {
    std::unique_lock<std::mutex> l(live_mu_);
    live_cv_.wait(l, [&] { return live_.empty(); });
  }

  /// Runs fn, logging an exception, which it reports as false.
  template <class F>
  bool guard(const char* stage, const Event& event, F&& fn) {
    try {
      fn();
      return true;
    } catch (const std::exception& e) {
      log_exception(stage, event, e.what());
    } catch (...) {
      log_exception(stage, event, "unknown exception");
    }
    return false;
  }

  void log_exception(const std::string& stage, const Event& event, const std::string& what) {
    logger(Level::Error, ed_id + ": " + stage + " " + event_name_of(event) + "@" + std::to_string(event.get_id()) + " raised: " + what);
  }

  void internal_log(const std::string& msg) { logger(Level::Debug, ed_id + ": " + msg); }

 protected:
  /// Marks an event live (levels that run finishes themselves).
  void register_live(int event_id) {
    std::lock_guard<std::mutex> g(live_mu_);
    live_.insert(event_id);
  }

  void unregister_live(int event_id) {
    // notify under the lock: once it is released the dispatch may be destroyed
    std::lock_guard<std::mutex> g(live_mu_);
    if (auto it = live_.find(event_id); it != live_.end()) live_.erase(it);
    live_cv_.notify_all();
  }

 private:
  std::mutex id_mu_;
  std::vector<int> id_pool_;
  int id_count_ = 0;

  mutable std::mutex live_mu_;
  std::condition_variable live_cv_;
  std::multiset<int> live_;
};

inline Deserialized EventType::deserialize(EventDispatch& ed, Blackboard& blackboard, const Args& tokens) const {
  if (tokens.empty()) throw std::invalid_argument("not enough tokens");
  return {ed.reserve_event_id(), &blackboard, tokens};
}

}  // namespace eventdispatch
