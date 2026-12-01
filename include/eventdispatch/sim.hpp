// The sim level (spec trunk.md#simclockcsbqcved): ClockedEvent,
// SimEvent, SimClockCSBQCVED.
#pragma once

#include <limits>

#include "cs.hpp"

namespace eventdispatch {

/// A dispatch with a clock: the sim and wall-clock levels.
class Clocked {
 public:
  virtual ~Clocked() = default;
  virtual double now() const = 0;
};

/// An event that reads its dispatch's clock (the reference's
/// ClockedEvent): the dispatch stamps started_at and quoted_duration.
class ClockedEvent : public Event {
 public:
  using Event::Event;

  std::optional<double> started_at() const {
    std::lock_guard<std::mutex> g(clock_mu_);
    return started_at_;
  }

  std::optional<double> quoted_duration() const {
    std::lock_guard<std::mutex> g(clock_mu_);
    return quoted_duration_;
  }

  void stamp(double started_at, std::optional<double> quote) {
    std::lock_guard<std::mutex> g(clock_mu_);
    started_at_ = started_at;
    quoted_duration_ = quote;
  }

  /// The dispatch's clock.
  std::optional<double> now() const {
    auto* c = dynamic_cast<Clocked*>(event_dispatch.load());
    return c ? std::optional<double>(c->now()) : std::nullopt;
  }

  /// Clock time since the event started.
  std::optional<double> elapsed() const {
    auto n = now();
    auto s = started_at();
    return n && s ? std::optional<double>(*n - *s) : std::nullopt;
  }

  /// Elapsed over the quoted duration, when the quote is positive.
  std::optional<double> progress() const {
    auto e = elapsed();
    auto q = quoted_duration();
    return e && q && *q > 0 ? std::optional<double>(*e / *q) : std::nullopt;
  }

 private:
  mutable std::mutex clock_mu_;
  std::optional<double> started_at_, quoted_duration_;
};

/// An event on the sim clock (the reference's SimEvent): dispatch
/// returns the duration (a number >= 0) and keeps the arguments; finish
/// is the completion step.
class SimEvent : public ClockedEvent {
 public:
  using ClockedEvent::ClockedEvent;
};

/// The sim level: the reference's `SimClockCSBQCVED(blackboard, name)`.
/// Its clock starts at 0 and moves only when an event completes; run
/// fires one completion per cycle, soonest first, ties in quote order. A
/// subclass that steps an engine overrides step_world and engine_attached.
class SimClockCSBQCVED : public CSBQCVED, public Clocked {
 public:
  SimClockCSBQCVED(Blackboard& bb, const std::string& name) : CSBQCVED(bb, name) {}

  ~SimClockCSBQCVED() override { shutdown(); }

  double now() const override {
    std::lock_guard<std::mutex> g(sim_mu_);
    return now_;
  }

  void set_now(double t) {
    std::lock_guard<std::mutex> g(sim_mu_);
    now_ = t;
  }

  /// Quotes the event inline and schedules its completion; the CS pair dispatches threaded.
  bool do_dispatch(Blackboard& bb, const Item& item) override {
    if (is_cs(item)) return BlackboardQueueCVED::do_dispatch(bb, item);
    try {
      auto type = lookup(bb, item);
      Deserialized d = type->deserialize(*this, bb, Args(item.begin() + 1, item.end()));
      auto event = type->make(d.event_id, d.blackboard);
      if (!dispatch_switch.load()) throw SwitchOff();
      event->event_dispatch = this;
      // dispatch's return is the duration: it quotes and keeps the arguments
      json quote = event->dispatch(*this, d.args);
      if (!quote.is_number() || !std::isfinite(quote.get<double>()) || quote.get<double>() < 0)
        throw std::invalid_argument("sim-time protocol: dispatch() must return a duration >= 0, got " + quote.dump());
      double duration = quote.get<double>();
      std::lock_guard<std::mutex> g(sim_mu_);
      if (auto* c = dynamic_cast<ClockedEvent*>(event.get())) c->stamp(now_, duration);
      pending_[event->get_id()] = Scheduled{now_ + duration, seq_++, event, std::move(d.args)};
      return true;
    } catch (const std::exception& e) {
      logger(Level::Warn, ed_id + ": failed dispatch " + item.dump() + ": " + e.what());
      return false;
    }
  }

  /// Steps the world from `from` to `to`. Base: no world. Engine subclasses override it, and engine_attached.
  virtual void step_world(double /*from*/, double /*to*/) {}

  /// Whether step_world steps an engine: then a settled clock cannot move back.
  virtual bool engine_attached() const { return false; }

  /// Fires the soonest scheduled completion; its event id, if any.
  virtual std::optional<int> advance_one() {
    Scheduled next;
    double from;
    {
      // taking it is one step: a cancel from now on is a no-op
      std::lock_guard<std::mutex> g(sim_mu_);
      auto best = pending_.end();
      for (auto it = pending_.begin(); it != pending_.end(); ++it)
        if (best == pending_.end() || it->second.at < best->second.at ||
            (it->second.at == best->second.at && it->second.seq < best->second.seq))
          best = it;
      if (best == pending_.end()) return std::nullopt;
      next = std::move(best->second);
      pending_.erase(best);
      from = now_;
    }
    step_world(from, next.at);
    set_now(next.at);
    register_live(next.event->get_id());
    Handoff::at("finish");
    dispatch_finish(next.event, next.args);
    return next.event->get_id();
  }

  /// Removes a scheduled completion; its event and arguments.
  std::optional<std::pair<std::shared_ptr<Event>, Args>> take_pending(int event_id) {
    std::lock_guard<std::mutex> g(sim_mu_);
    auto it = pending_.find(event_id);
    if (it == pending_.end()) return std::nullopt;
    auto out = std::make_pair(it->second.event, it->second.args);
    pending_.erase(it);
    return out;
  }

  /// Removes a scheduled completion: the event never finishes. An unknown id does nothing.
  virtual bool cancel(int event_id) { return take_pending(event_id).has_value(); }

  bool has_pending() const { return scheduled_events() > 0; }

  /// Completions scheduled and not yet fired or cancelled.
  std::size_t scheduled_events() const {
    std::lock_guard<std::mutex> g(sim_mu_);
    return pending_.size();
  }

  /// Clock time until the next scheduled completion.
  std::optional<double> time_to_next() const {
    std::lock_guard<std::mutex> g(sim_mu_);
    if (pending_.empty()) return std::nullopt;
    double best = std::numeric_limits<double>::infinity();
    for (auto& [id, s] : pending_) best = std::min(best, s.at);
    return best - now_;
  }

  /// The CS gate as a verdict: false while an accepted CSWait is not yet
  /// waiting; it never blocks. Once open, CSReleases dispatch threaded.
  bool prior_cb(Blackboard& bb) override {
    Handoff::at("gate");
    auto ids = dispatch_cs_waits(bb);
    auto s = volatile_of(bb);
    std::vector<std::string> check;
    {
      std::lock_guard<std::mutex> g(sim_mu_);
      cs_outstanding_.insert(ids.begin(), ids.end());
      check.assign(cs_outstanding_.begin(), cs_outstanding_.end());
    }
    bool open = true;
    for (auto& id : check) {
      if (s->outstanding({id})) {
        open = false;
      } else {
        std::lock_guard<std::mutex> g(sim_mu_);
        cs_outstanding_.erase(id);
      }
    }
    if (!open) return false;
    auto releases = (*bb.get<QueuePtr>(queue_name))->take_if([](const Item& it) {
      return it.is_array() && !it.empty() && it[0] == "CSRelease";
    });
    for (auto& r : releases) BlackboardQueueCVED::do_dispatch(bb, r);
    return true;
  }

  /// Idle only when nothing is queued and nothing is scheduled.
  bool idle(Blackboard& bb) override { return (*bb.get<QueuePtr>(queue_name))->empty() && !has_pending(); }

  /// Fires one completion per cycle; gated with nothing scheduled, waits (briefly) for a registration.
  void after_drain(Blackboard& bb, bool gate_open) override {
    if (has_pending()) {
      advance_one();
    } else if (!gate_open) {
      auto s = volatile_of(bb);
      s->cs_cv.wait_for(s->cs_cv.generation(), std::chrono::milliseconds(100));
    }
  }

 private:
  struct Scheduled {
    double at = 0;
    long long seq = 0;
    std::shared_ptr<Event> event;
    Args args;
  };

  static bool is_cs(const Item& it) {
    return it.is_array() && !it.empty() && (it[0] == "CSWait" || it[0] == "CSRelease");
  }

  mutable std::mutex sim_mu_;
  double now_ = 0;
  std::map<int, Scheduled> pending_;
  long long seq_ = 0;
  std::set<std::string> cs_outstanding_;
};

}  // namespace eventdispatch
