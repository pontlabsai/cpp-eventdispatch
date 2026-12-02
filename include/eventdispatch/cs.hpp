// The CS level (spec trunk.md#csbqcved, cs.md): CompositeSemaphore,
// CSBQCVED, CSWait, CSRelease.
#pragma once

#include <algorithm>
#include <cmath>
#include <set>
#include <sstream>

#include "queue.hpp"

namespace eventdispatch {

/// The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear).
inline constexpr int CLEARED_STATUS = -1;

/// The blackboard key of the CS state (the reference's `volatile`).
inline constexpr const char* VOLATILE_KEY = "volatile";

/// The round counter wraps here (spec cs.md#rounds).
inline constexpr int ROLLOVER = 100;

/// Raised by CompositeSemaphore::acquire when the right is already waiting.
struct RightWaiting : std::logic_error {
  explicit RightWaiting(const std::string& id) : std::logic_error("right is already waiting: " + id) {}
};

/// Normalizes a lefts string: split on ",", deduplicated, sorted. The
/// identifier is the normalized lefts joined with "," (spec cs.md#lefts).
inline std::pair<std::vector<std::string>, std::string> parse_lefts(const std::string& s) {
  std::set<std::string> uniq;
  std::stringstream ss(s);
  std::string part;
  while (std::getline(ss, part, ',')) uniq.insert(part);
  if (!s.empty() && s.back() == ',') uniq.insert("");
  if (s.empty()) uniq.insert("");
  std::vector<std::string> lefts(uniq.begin(), uniq.end());
  std::string id;
  for (std::size_t i = 0; i < lefts.size(); ++i) id += (i ? "," : "") + lefts[i];
  return {lefts, id};
}

/// Releases every waiting right once each of its lefts has been
/// released in the current round (spec cs.md#composite-semaphore). The
/// cut point: a right that acquires before a round completes is
/// released by it; one that acquires after waits for the next round.
class CompositeSemaphore {
 public:
  explicit CompositeSemaphore(const std::vector<std::string>& lefts) {
    for (auto& l : lefts) counters_[l] = 0;
    key_count_ = static_cast<int>(counters_.size());
  }

  /// Releases left k for the current round. If that completes the round,
  /// every waiting right is released with status (1 if null) and a new
  /// round begins. A key that is not a left does nothing.
  void release(const std::string& k, json status = nullptr) {
    Handoff::at("semaphore.release");
    release_now(k, std::move(status));
  }

  void release_now(const std::string& k, json status) {
    std::map<std::string, std::shared_ptr<Right>> taken;
    {
      std::lock_guard<std::mutex> g(left_mu_);
      if (!counters_.count(k) || !tick_left(k)) return;
      in_round_ = true;
      if (key_count_ > 0) --key_count_;
      if (key_count_ > 0) return;
      if (status.is_null()) status = 1;
      {
        std::lock_guard<std::mutex> r(right_mu_);
        taken.swap(rights_);  // exactly the rights waiting now
      }
      tick_ = (tick_ + 1) % ROLLOVER;
      key_count_ = static_cast<int>(counters_.size());
      in_round_ = false;
    }
    round_done_.notify_all();
    for (auto& [id, r] : taken) r->complete(status);
  }

  /// Registers the right id and blocks until a round releases it,
  /// returning the round's status. on_registered, if given, runs once
  /// the right is waiting.
  json acquire(const std::string& id, const std::function<void()>& on_registered = nullptr) {
    Handoff::at("semaphore.acquire");
    auto r = std::make_shared<Right>();
    {
      std::lock_guard<std::mutex> g(right_mu_);
      if (rights_.count(id)) throw RightWaiting(id);
      rights_[id] = r;
    }
    if (on_registered) on_registered();
    return r->wait();
  }

  bool waiting(const std::string& id) const {
    std::lock_guard<std::mutex> g(right_mu_);
    return rights_.count(id) > 0;
  }

  /// Releases every waiting right with status, without a round (clearing CS waits).
  void release_all(const json& status) {
    std::map<std::string, std::shared_ptr<Right>> taken;
    {
      std::lock_guard<std::mutex> g(right_mu_);
      taken.swap(rights_);
    }
    for (auto& [id, r] : taken) r->complete(status);
  }

  /// Adds a left; if a round is in progress, waits for it to end.
  void add_left(const std::string& k) {
    std::unique_lock<std::mutex> l(left_mu_);
    round_done_.wait(l, [&] { return !in_round_; });
    if (counters_.count(k)) return;
    counters_[k] = ((tick_ - 1) % ROLLOVER + ROLLOVER) % ROLLOVER;
    ++key_count_;
  }

  /// Removes a left (a key that is not a left does nothing); waits for a round in progress.
  void clear_left(const std::string& k) {
    std::unique_lock<std::mutex> l(left_mu_);
    round_done_.wait(l, [&] { return !in_round_; });
    if (counters_.erase(k)) --key_count_;
  }

 private:
  struct Right {
    std::mutex mu;
    std::condition_variable cv;
    bool done = false;
    json status;
    void complete(const json& s) {
      {
        std::lock_guard<std::mutex> g(mu);
        if (done) return;
        done = true;
        status = s;
      }
      cv.notify_all();
    }
    json wait() {
      std::unique_lock<std::mutex> l(mu);
      cv.wait(l, [&] { return done; });
      return status;
    }
  };

  bool tick_left(const std::string& k) {
    int v = counters_[k];
    if (tick_ > v) {
      counters_[k] = v + 1;
      return true;
    }
    if (tick_ < v) {
      counters_[k] = 0;  // the round counter wrapped
      return true;
    }
    return false;
  }

  std::mutex left_mu_;
  std::condition_variable round_done_;
  std::map<std::string, int> counters_;
  int tick_ = 1;
  int key_count_ = 0;
  bool in_round_ = false;

  mutable std::mutex right_mu_;
  std::map<std::string, std::shared_ptr<Right>> rights_;
};

using SemaphorePtr = std::shared_ptr<CompositeSemaphore>;

/// The CS registry, kept on the blackboard under `volatile` and shared
/// by every CS dispatch on that blackboard (the reference's cs_registry,
/// cs_set, cs_pending and cs_cv). One mutex guards it.
class CSState {
 public:
  std::mutex mu;
  std::map<std::string, SemaphorePtr> cs_registry;  // left -> semaphore
  std::set<std::string> cs_set;                     // identifiers of live CSWaits
  std::map<std::string, int> cs_pending;            // dispatched CSWaits not yet waiting
  std::map<CompositeSemaphore*, int> users;
  /// Notified whenever a CSWait registers.
  Condition cs_cv;

  /// Counts one CSWait on identifier as waiting (or as never going to), and wakes waiters.
  void registered(const std::string& identifier) {
    {
      std::lock_guard<std::mutex> g(mu);
      auto it = cs_pending.find(identifier);
      if (it != cs_pending.end() && --it->second <= 0) cs_pending.erase(it);
    }
    cs_cv.notify_all();
  }

  bool outstanding(const std::vector<std::string>& ids) {
    std::lock_guard<std::mutex> g(mu);
    for (auto& id : ids)
      if (cs_pending.count(id)) return true;
    return false;
  }

  SemaphorePtr semaphore(const std::string& left) {
    std::lock_guard<std::mutex> g(mu);
    auto it = cs_registry.find(left);
    return it == cs_registry.end() ? nullptr : it->second;
  }
};

using CSStatePtr = std::shared_ptr<CSState>;

/// The CS state on a blackboard, created if absent.
inline CSStatePtr volatile_of(Blackboard& bb) {
  return bb.get_or_set<CSStatePtr>(VOLATILE_KEY, [] { return std::make_shared<CSState>(); });
}

/// Holds a pending item until every one of its lefts has been released
/// (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
class CSWait : public CommonEvent {
 public:
  using CommonEvent::CommonEvent;

  json dispatch(EventDispatch& ed, const Args& args) override {
    state_ = cs_of(ed);
    struct Signal {
      CSWait* w;
      EventDispatch& ed;
      ~Signal() { w->signal(ed); }  // however dispatch ends, the gate must not wait for it
    } signal_guard{this, ed};
    if (args.size() < 2) throw std::invalid_argument("CSWait: want lefts, requester, pending item");
    if (!args[0].is_string()) throw std::invalid_argument("CSWait: lefts is not a string");
    std::tie(lefts_, identifier_) = parse_lefts(args[0].get<std::string>());
    std::string requester = args[1].is_string() ? args[1].get<std::string>() : args[1].dump();
    {
      // join or create, in one step; hold a share until cleanup
      std::lock_guard<std::mutex> g(state_->mu);
      if (state_->cs_set.count(identifier_)) {
        auto it = state_->cs_registry.find(lefts_[0]);
        if (it != state_->cs_registry.end()) sem_ = it->second;
      }
      if (!sem_) {
        sem_ = std::make_shared<CompositeSemaphore>(lefts_);
        state_->cs_set.insert(identifier_);
        for (auto& l : lefts_) state_->cs_registry[l] = sem_;
      }
      ++state_->users[sem_.get()];
    }
    try {
      status_ = sem_->acquire(requester, [&] { signal(ed); });
    } catch (...) {
      cleanup();
      throw;
    }
    return nullptr;
  }

  void finish(EventDispatch& ed, const Args& args) override {
    cleanup();
    if (status_.is_number_integer() && status_.get<int>() == CLEARED_STATUS) return;
    enqueue_on(ed, {Item(args.begin() + 2, args.end())});
  }

 private:
  static CSStatePtr cs_of(EventDispatch& ed) {
    auto s = ed.blackboard ? ed.blackboard->get<CSStatePtr>(VOLATILE_KEY) : std::nullopt;
    if (!s || !*s) throw std::logic_error("this dispatch has no CS (a CSBQCVED level)");
    return *s;
  }

  void signal(EventDispatch& ed) {
    if (signalled_.exchange(true)) return;
    if (state_) state_->registered(identifier_);
    if (auto* q = dynamic_cast<BlackboardQueueCVED*>(&ed)) q->notify();
  }

  /// Gives back this CSWait's share (once); the last user removes the registration.
  void cleanup() {
    if (cleaned_ || !sem_) return;
    cleaned_ = true;
    Handoff::at("cswait.cleanup");
    std::lock_guard<std::mutex> g(state_->mu);
    if (--state_->users[sem_.get()] > 0) return;  // a later CSWait still uses it
    state_->users.erase(sem_.get());
    auto it = state_->cs_registry.find(lefts_[0]);
    bool owned = it != state_->cs_registry.end() && it->second == sem_;
    for (auto& l : lefts_) {
      auto r = state_->cs_registry.find(l);
      if (r != state_->cs_registry.end() && r->second == sem_) state_->cs_registry.erase(r);
    }
    if (owned) state_->cs_set.erase(identifier_);
  }

  CSStatePtr state_;
  std::vector<std::string> lefts_;
  std::string identifier_;
  SemaphorePtr sem_;
  json status_;
  bool cleaned_ = false;
  std::atomic<bool> signalled_{false};

  friend class CSRelease;
};

/// Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`.
class CSRelease : public CommonEvent {
 public:
  using CommonEvent::CommonEvent;

  json dispatch(EventDispatch& ed, const Args& args) override {
    auto s = CSWait::cs_of(ed);
    if (args.size() != 3) throw std::invalid_argument("CSRelease: want 3 arguments, got " + std::to_string(args.size()));
    if (!args[0].is_string()) throw std::invalid_argument("CSRelease: lefts is not a string");
    const json& st = args[2];
    if (!st.is_number() || std::floor(st.get<double>()) != st.get<double>())
      throw std::invalid_argument("CSRelease: status " + st.dump() + " is not an integer");
    int status = static_cast<int>(st.get<double>());
    Handoff::at("semaphore.release");
    auto lefts = parse_lefts(args[0].get<std::string>()).first;
    std::vector<std::pair<std::string, SemaphorePtr>> sems;
    {
      std::lock_guard<std::mutex> g(s->mu);
      for (auto& l : lefts) {
        auto it = s->cs_registry.find(l);
        if (it != s->cs_registry.end()) sems.emplace_back(l, it->second);
      }
    }
    for (auto& [l, sem] : sems) sem->release_now(l, status);
    return nullptr;
  }

  void finish(EventDispatch&, const Args&) override {}
};

/// The CS level: the reference's `CSBQCVED(blackboard, name)`. Its
/// prior_cb is the CS gate. It registers CSWait and CSRelease on the
/// blackboard if they are absent.
class CSBQCVED : public BlackboardQueueCVED {
 public:
  CSBQCVED(Blackboard& bb, const std::string& name) : BlackboardQueueCVED(bb, name) {
    CSBQCVED::register_blackboard_assets(bb, name);
  }

  ~CSBQCVED() override { shutdown(); }

  void register_blackboard_assets(Blackboard& bb, const std::string& name) override {
    BlackboardQueueCVED::register_blackboard_assets(bb, name);
    volatile_of(bb);
    bb.get_or_set<EventTypePtr>("CSWait", [] { return event_type<CSWait>(); });
    bb.get_or_set<EventTypePtr>("CSRelease", [] { return event_type<CSRelease>(); });
  }

  /// The CS partition (the reference's `_dispatch_cs_waits`): takes this
  /// cycle's CSWaits out of the queue, rejects overlapping ones, and
  /// dispatches the rest on the threaded vehicle (the queue level's
  /// do_dispatch, never an override). Returns the accepted identifiers.
  virtual std::vector<std::string> dispatch_cs_waits(Blackboard& bb) {
    auto s = volatile_of(bb);
    auto waits = (*bb.get<QueuePtr>(queue_name))->take_if([](const Item& it) {
      return it.is_array() && !it.empty() && it[0] == "CSWait";
    });
    std::vector<std::pair<Item, std::string>> accepted;
    std::set<std::string> claimed, batch_ids;
    {
      std::lock_guard<std::mutex> g(s->mu);
      for (auto& it : waits) {
        if (it.size() < 2 || !it[1].is_string()) {
          internal_log("malformed CSWait " + it.dump());
          continue;
        }
        auto [lefts, id] = parse_lefts(it[1].get<std::string>());
        if (s->cs_set.count(id) || batch_ids.count(id)) {
          // exactly the same lefts: joins
        } else if (std::any_of(lefts.begin(), lefts.end(), [&](const std::string& l) {
                     return s->cs_registry.count(l) || claimed.count(l);
                   })) {
          internal_log("left overlap caught, rejecting CSWait " + id);
          continue;
        } else {
          claimed.insert(lefts.begin(), lefts.end());
          batch_ids.insert(id);
        }
        accepted.emplace_back(it, id);
      }
      for (auto& a : accepted) ++s->cs_pending[a.second];
    }
    std::vector<std::string> ids;
    for (auto& [it, id] : accepted) {
      if (!queue_do_dispatch(bb, it)) s->registered(id);  // never started: never registers
      ids.push_back(id);
    }
    return ids;
  }

  /// The CS gate: this cycle's CSWaits dispatch first, and the rest of
  /// the queue waits until every accepted one is waiting on its semaphore.
  bool prior_cb(Blackboard& bb) override {
    Handoff::at("gate");
    auto ids = dispatch_cs_waits(bb);
    Handoff::at("gate.wait");
    auto s = volatile_of(bb);
    for (;;) {
      auto seen = s->cs_cv.generation();
      if (!s->outstanding(ids)) break;
      s->cs_cv.wait(seen);
    }
    Handoff::at("gate.open");
    return true;
  }

  /// Releases waiting CSWaits with CLEARED_STATUS: all (key empty) or those on left key's semaphore.
  virtual void clear_cs_waits(Blackboard& bb, const std::string& key = "") {
    auto s = volatile_of(bb);
    std::set<SemaphorePtr> sems;
    {
      std::lock_guard<std::mutex> g(s->mu);
      for (auto& [left, sem] : s->cs_registry)
        if (key.empty() || left == key) sems.insert(sem);
    }
    for (auto& sem : sems) sem->release_all(CLEARED_STATUS);
  }

  /// The composite semaphore registered for left, if any.
  SemaphorePtr semaphore(const std::string& left) { return volatile_of(*blackboard)->semaphore(left); }
};

}  // namespace eventdispatch
