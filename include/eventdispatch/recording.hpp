// Recording (spec recording.md): RecordingLog, RecordingEvent,
// RecordingMixin, SimClockRecordingDispatch, WallClockRecordingDispatch.
#pragma once

#include "sim.hpp"

namespace eventdispatch {

/// The blackboard key of the recordings field (spec recording.md#blackboard-keys).
inline constexpr const char* RECORDINGS_KEY = "recordings";

/// The outcome of a preempted event's record.
inline constexpr const char* PREEMPTED = "PREEMPTED";

/// A record (spec schemas/record.schema.json): a JSON object, as the reference's dict.
using Record = json;

/// The recordings field: a buffer with exactly one consumer. Safe for concurrent use.
class RecordingLog {
 public:
  void append(Record r) {
    {
      std::lock_guard<std::mutex> g(mu_);
      records_.push_back(std::move(r));
    }
    arrived_.notify_all();
  }

  /// Blocks until a record is buffered (or timeout passes), then takes everything buffered.
  std::vector<Record> take(std::optional<std::chrono::milliseconds> timeout = std::nullopt) {
    auto seen = arrived_.generation();
    if (pending() == 0) {
      if (timeout)
        arrived_.wait_for(seen, *timeout);
      else
        arrived_.wait(seen);
    }
    std::lock_guard<std::mutex> g(mu_);
    std::vector<Record> out;
    out.swap(records_);
    return out;
  }

  std::size_t pending() const {
    std::lock_guard<std::mutex> g(mu_);
    return records_.size();
  }

  /// A copy of everything buffered; does not consume.
  std::vector<Record> snapshot() const {
    std::lock_guard<std::mutex> g(mu_);
    return records_;
  }

 private:
  mutable std::mutex mu_;
  std::vector<Record> records_;
  Condition arrived_;
};

using RecordingLogPtr = std::shared_ptr<RecordingLog>;

/// An event that opts in to recording (spec recording.md): the
/// reference's RecordingEvent. Override dispatch (the quote, on the sim
/// clock) and run_outcome, and optionally on_preempt; never finish. Its
/// type is recording_event_type<E>(), which accepts an item with no tokens.
class RecordingEvent : public ClockedEvent {
 public:
  using ClockedEvent::ClockedEvent;

  /// Whether this record requests the consumer's attention.
  std::atomic<bool> wake{true};

  /// Keeps the arguments and returns a duration quote; the default quotes nothing (wall clock only).
  json dispatch(EventDispatch&, const Args&) override { return nullptr; }

  /// The work: produces and applies the outcome, and returns it.
  virtual json run_outcome(EventDispatch& ed, const Args& args) = 0;

  /// Called when preempted; may set wake; may return notes. Must not change world state.
  virtual json on_preempt(EventDispatch&) { return nullptr; }

  /// Only reached on a dispatch that does not record: runs the outcome.
  void finish(EventDispatch& ed, const Args& args) override { run_outcome(ed, args); }

  std::optional<double> actual_duration() const {
    std::lock_guard<std::mutex> g(rec_mu_);
    return actual_duration_;
  }

  /// Set when the outcome consumed less than quoted (sim clock settling).
  void set_actual_duration(double d) {
    std::lock_guard<std::mutex> g(rec_mu_);
    actual_duration_ = d;
  }

  bool preempt_requested() const {
    std::lock_guard<std::mutex> g(rec_mu_);
    return preempted_;
  }

  /// Blocks until a preempt is requested (true), or timeout passes (false).
  bool wait_preempt(std::optional<std::chrono::milliseconds> timeout = std::nullopt) {
    std::unique_lock<std::mutex> l(rec_mu_);
    if (!timeout) {
      preempt_cv_.wait(l, [&] { return preempted_; });
      return true;
    }
    return preempt_cv_.wait_for(l, *timeout, [&] { return preempted_; });
  }

  void request_preempt() {
    {
      std::lock_guard<std::mutex> g(rec_mu_);
      preempted_ = true;
    }
    preempt_cv_.notify_all();
  }

  /// The outcome a wall-clock run produced.
  json outcome;

 private:
  mutable std::mutex rec_mu_;
  std::condition_variable preempt_cv_;
  bool preempted_ = false;
  std::optional<double> actual_duration_;
};

/// A RecordingEvent's type: the recording deserialize, which allows zero tokens.
template <class E>
class RecordingEventTypeOf : public EventTypeOf<E> {
 public:
  Deserialized deserialize(EventDispatch& ed, Blackboard& bb, const Args& tokens) const override {
    return {ed.reserve_event_id(), &bb, tokens};
  }
};

template <class E>
EventTypePtr recording_event_type() {
  return std::make_shared<RecordingEventTypeOf<E>>();
}

/// The reference's RecordingMixin: writes a record when a recording
/// event completes, on any clock. As in the reference, it is mixed in
/// above a level: `RecordingMixin<SimClockCSBQCVED>`. The clock's class
/// provides clock_now and outcome_of, and optionally clock_fields,
/// was_preempted and settle.
template <class Base>
class RecordingMixin : public Base {
 public:
  RecordingMixin(Blackboard& bb, const std::string& name) : Base(bb, name) {
    RecordingMixin::register_blackboard_assets(bb, name);
  }

  ~RecordingMixin() override { this->shutdown(); }

  void register_blackboard_assets(Blackboard& bb, const std::string& name) override {
    Base::register_blackboard_assets(bb, name);
    bb.get_or_set<RecordingLogPtr>(RECORDINGS_KEY, [] { return std::make_shared<RecordingLog>(); });
  }

  /// `blackboard["recordings"]`.
  RecordingLogPtr recordings() const { return *this->blackboard->template get<RecordingLogPtr>(RECORDINGS_KEY); }

  virtual double clock_now() const = 0;
  virtual json outcome_of(RecordingEvent& event, const Args& args) = 0;
  virtual json clock_fields(RecordingEvent&) { return json::object(); }
  virtual bool was_preempted(RecordingEvent&) { return false; }
  virtual void settle(RecordingEvent&) {}

  Record record(RecordingEvent& event, const Args& args, const json& outcome, const json& fields = json::object()) {
    Record r = json::object();
    r["event_id"] = event.get_id();
    r["event"] = event_name_of(event);
    r["args"] = args;
    auto s = event.started_at();
    r["started_at"] = s ? json(*s) : json(nullptr);
    r["t"] = clock_now();
    r.update(clock_fields(event));
    r["wake"] = event.wake.load();
    r["outcome"] = outcome;
    if (auto a = event.actual_duration()) r["actual_duration"] = *a;
    r.update(fields);
    recordings()->append(r);
    return r;
  }

  Record record_preempted(RecordingEvent& event, const Args& args, const json& fields = json::object()) {
    json f = json::object();
    json notes = event.on_preempt(*this);
    if (notes.is_object() && !notes.empty()) f["notes"] = notes;
    auto s = event.started_at();
    if (s) {
      double el = clock_now() - *s;
      f["elapsed"] = el;
      auto q = event.quoted_duration();
      if (q && *q != 0) f["progress"] = el / *q;
    } else {
      f["elapsed"] = nullptr;
    }
    f.update(fields);
    return record(event, args, PREEMPTED, f);
  }

  /// A recording event's outcome (or PREEMPTED) is recorded and the
  /// clock settled; any other event finishes as the level does.
  void dispatch_finish(std::shared_ptr<Event> event, const Args& args) override {
    auto* re = dynamic_cast<RecordingEvent*>(event.get());
    if (!re) return Base::dispatch_finish(event, args);
    finish_recording(*re, args);
    int id = event->get_id();
    this->release_event_id(id);
    this->unregister_live(id);
  }

 private:
  void finish_recording(RecordingEvent& re, const Args& args) {
    if (re.dispatch_failed) {
      was_preempted(re);  // forget it as live
      return;
    }
    json outcome;
    if (!this->guard("run_outcome", re, [&] { outcome = outcome_of(re, args); })) {
      was_preempted(re);
      return;
    }
    if (was_preempted(re)) {
      record_preempted(re, args, {{"partial_outcome", outcome}});
    } else {
      record(re, args, outcome);
      settle(re);
    }
  }
};

/// Recording on the sim clock: the reference's
/// `SimClockRecordingDispatch(blackboard, name)`. A recording event's
/// run_outcome runs at completion time; its record carries the quote.
class SimClockRecordingDispatch : public RecordingMixin<SimClockCSBQCVED> {
 public:
  SimClockRecordingDispatch(Blackboard& bb, const std::string& name) : RecordingMixin(bb, name) {}

  ~SimClockRecordingDispatch() override { shutdown(); }

  double clock_now() const override { return now(); }

  json outcome_of(RecordingEvent& event, const Args& args) override { return event.run_outcome(*this, args); }

  json clock_fields(RecordingEvent& event) override { return {{"duration", event.quoted_duration().value_or(0.0)}}; }

  /// Settles the clock back to started_at + actual_duration (spec recording.md#settling).
  void settle(RecordingEvent& event) override {
    auto actual = event.actual_duration();
    auto started = event.started_at();
    if (!actual || !started) return;
    double settled = *started + *actual;
    double n = now();
    if (settled >= n) return;  // at or beyond the quote: recorded, never settled
    if (engine_attached()) {
      logger(Level::Error, ed_id + ": cannot settle the clock for " + event_name_of(event) + "@" + std::to_string(event.get_id()) +
                               " back from " + std::to_string(n) + " to " + std::to_string(settled) +
                               ": step_world() steps an engine, which has already stepped to the quote");
      return;
    }
    if (auto next = time_to_next(); next && n + *next < settled) return;
    set_now(settled);
  }

  /// A cancelled recording event's PREEMPTED record is written now.
  bool cancel(int event_id) override {
    auto p = take_pending(event_id);
    if (!p) return false;
    if (auto* re = dynamic_cast<RecordingEvent*>(p->first.get())) record_preempted(*re, p->second);
    return true;
  }
};

/// Recording on the wall clock: the reference's
/// `WallClockRecordingDispatch(blackboard, name)`. A recording event's
/// dispatch runs first (its quote is ignored), then run_outcome on its
/// own thread; the record is written when it returns. now() is
/// monotonic seconds.
class WallClockRecordingDispatch : public RecordingMixin<CSBQCVED>, public Clocked {
 public:
  WallClockRecordingDispatch(Blackboard& bb, const std::string& name)
      : RecordingMixin(bb, name), origin_(std::chrono::steady_clock::now()) {}

  ~WallClockRecordingDispatch() override { shutdown(); }

  double now() const override {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - origin_).count();
  }

  double clock_now() const override { return now(); }

  void dispatch(std::shared_ptr<Event> event, Args args) override {
    auto* re = dynamic_cast<RecordingEvent*>(event.get());
    if (!re) return RecordingMixin::dispatch(std::move(event), std::move(args));
    if (!dispatch_switch.load()) throw SwitchOff();
    event->event_dispatch = this;
    re->stamp(now(), std::nullopt);
    int id = event->get_id();
    {
      std::lock_guard<std::mutex> g(wall_mu_);
      live_[id] = std::shared_ptr<RecordingEvent>(event, re);
    }
    register_live(id);
    std::thread([this, event, re, args = std::move(args)] {
      Handoff::at("dispatch");
      event->dispatch_failed = false;
      bool ok = guard("run_outcome", *event, [&] {
        re->dispatch(*this, args);  // keeps the arguments; the quote is ignored
        re->outcome = re->run_outcome(*this, args);
      });
      if (!ok) event->dispatch_failed = true;
      Handoff::at("finish");
      dispatch_finish(event, args);
    }).detach();
  }

  json outcome_of(RecordingEvent& event, const Args&) override { return event.outcome; }

  bool was_preempted(RecordingEvent& event) override {
    std::lock_guard<std::mutex> g(wall_mu_);
    live_.erase(event.get_id());
    return cancelled_.erase(event.get_id()) > 0;
  }

  /// Asks a running recording event to stop; its PREEMPTED record is written when it returns.
  virtual bool cancel(int event_id) {
    std::shared_ptr<RecordingEvent> ev;
    {
      std::lock_guard<std::mutex> g(wall_mu_);
      auto it = live_.find(event_id);
      if (it == live_.end()) return false;
      ev = it->second;
      cancelled_.insert(event_id);
    }
    ev->request_preempt();
    return true;
  }

  /// Recording events running now.
  std::vector<int> running_recordings() const {
    std::lock_guard<std::mutex> g(wall_mu_);
    std::vector<int> ids;
    for (auto& [id, e] : live_) ids.push_back(id);
    return ids;
  }

 private:
  std::chrono::steady_clock::time_point origin_;
  mutable std::mutex wall_mu_;
  std::map<int, std::shared_ptr<RecordingEvent>> live_;
  std::set<int> cancelled_;
};

}  // namespace eventdispatch
