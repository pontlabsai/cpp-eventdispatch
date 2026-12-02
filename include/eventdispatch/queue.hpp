// The queue level (spec trunk.md#blackboardqueuecved).
#pragma once

#include <deque>
#include <set>

#include "core.hpp"

namespace eventdispatch {

/// Queue-level event ids cycle modulo this (spec queue.md#event-ids).
inline constexpr int MAX_EVENT_ID = 30000;

/// The list under `<name>_queue`: producers append items from any
/// thread, then notify `<name>_cv`.
class BlackboardQueue {
 public:
  void add(Item it) {
    std::lock_guard<std::mutex> g(mu_);
    items_.push_back(std::move(it));
  }

  /// Takes everything queued, in order.
  std::vector<Item> take_all() {
    std::lock_guard<std::mutex> g(mu_);
    std::vector<Item> out(std::make_move_iterator(items_.begin()), std::make_move_iterator(items_.end()));
    items_.clear();
    return out;
  }

  /// Takes the items pick chooses, in order; the rest stay queued.
  template <class F>
  std::vector<Item> take_if(F&& pick) {
    std::lock_guard<std::mutex> g(mu_);
    std::vector<Item> taken;
    std::deque<Item> rest;
    for (auto& it : items_) (pick(it) ? taken.push_back(std::move(it)) : rest.push_back(std::move(it)));
    items_.swap(rest);
    return taken;
  }

  std::size_t size() const {
    std::lock_guard<std::mutex> g(mu_);
    return items_.size();
  }

  bool empty() const { return size() == 0; }

 private:
  mutable std::mutex mu_;
  std::deque<Item> items_;
};

using QueuePtr = std::shared_ptr<BlackboardQueue>;
using ConditionPtr = std::shared_ptr<Condition>;

/// The queue level: the reference's `BlackboardQueueCVED(blackboard,
/// name)`. Producers append items to `<name>_queue` and notify
/// `<name>_cv` (or call enqueue); run drains the whole queue on each
/// wake. Hooks: idle, prior_cb (false closes the gate this cycle),
/// drain, do_dispatch, post_cb, after_drain.
class BlackboardQueueCVED : public EventDispatch {
 public:
  BlackboardQueueCVED(Blackboard& blackboard, const std::string& name) : EventDispatch(&blackboard, name + "_dispatch") {
    BlackboardQueueCVED::register_blackboard_assets(blackboard, name);
  }

  ~BlackboardQueueCVED() override { shutdown(); }

  /// Stops run, waits for it, then waits for live events. Every level's
  /// destructor calls it first, while its overrides are still alive; a
  /// branch that adds state should call it in its own destructor too.
  void shutdown() {
    stop();
    join();
    wait_live();
  }

  std::string name, hb_key, cv_name, queue_name;

  /// Creates (if absent) `<name>_hb`, `<name>_cv` and `<name>_queue`.
  /// Levels add their own (each level's constructor calls its own).
  virtual void register_blackboard_assets(Blackboard& bb, const std::string& name) {
    this->name = name;
    hb_key = name + "_hb";
    bb.get_or_set<bool>(hb_key, [] { return true; });
    cv_name = name + "_cv";
    bb.get_or_set<ConditionPtr>(cv_name, [] { return std::make_shared<Condition>(); });
    queue_name = name + "_queue";
    bb.get_or_set<QueuePtr>(queue_name, [] { return std::make_shared<BlackboardQueue>(); });
  }

  /// `<name>_queue`.
  QueuePtr queue() const { return *blackboard->get<QueuePtr>(queue_name); }
  /// `<name>_cv`.
  ConditionPtr cv() const { return *blackboard->get<ConditionPtr>(cv_name); }

  /// Ids cycle modulo MAX_EVENT_ID.
  int reserve_event_id() override {
    std::lock_guard<std::mutex> g(qid_mu_);
    int id = event_id_max_;
    event_id_max_ = (event_id_max_ + 1) % MAX_EVENT_ID;
    return id;
  }

  void release_event_id(int) override {}

  // -- hooks ----------------------------------------------------------

  /// True when there is no work, so run may wait.
  virtual bool idle(Blackboard& bb) { return (*bb.get<QueuePtr>(queue_name))->empty(); }

  /// Before each drain; returning false closes the gate for this cycle.
  virtual bool prior_cb(Blackboard&) { return true; }

  /// Takes every queued item, in order, and passes each to do_dispatch.
  virtual void drain(Blackboard& bb) {
    QueuePtr q = *bb.get<QueuePtr>(queue_name);
    for (;;) {
      auto batch = q->take_all();
      if (batch.empty()) return;
      for (auto& it : batch)
        if (!do_dispatch(bb, it)) internal_log("failed dispatching " + it.dump());
    }
  }

  /// Deserializes, constructs and dispatches one item; false (logged) on any failure.
  virtual bool do_dispatch(Blackboard& bb, const Item& item) { return queue_do_dispatch(bb, item); }

  /// After the drain, in the same cycle.
  virtual void post_cb(Blackboard&) {}

  /// Once per cycle, after the drain; gate_open is prior_cb's verdict.
  virtual void after_drain(Blackboard&, bool /*gate_open*/) {}

  // -- the drain loop ---------------------------------------------------

  /// The drain loop: wait while idle, then one cycle -- prior_cb, and if
  /// the gate is open drain and post_cb -- then after_drain. Returns once
  /// `<name>_hb` is false and there is no work left.
  virtual void run(Blackboard& bb, const std::string& /*prefix*/ = "") {
    ConditionPtr c = *bb.get<ConditionPtr>(cv_name);
    while (hb(bb)) {
      for (;;) {
        auto seen = c->generation();
        if (!(hb(bb) && idle(bb))) break;
        c->wait(seen);
      }
      if (idle(bb)) break;  // woken by the shutdown, with no work left
      bool gate_open = prior_cb(bb);
      if (gate_open) {
        drain(bb);
        post_cb(bb);
      }
      after_drain(bb, gate_open);
    }
  }

  // -- conveniences -------------------------------------------------------

  /// Appends items to `<name>_queue` and notifies `<name>_cv`. Safe from any thread.
  template <class... I>
  void enqueue(I&&... items) {
    QueuePtr q = queue();
    (q->add(Item(std::forward<I>(items))), ...);
    notify();
  }

  void enqueue_all(const std::vector<Item>& items) {
    if (items.empty()) return;
    QueuePtr q = queue();
    for (auto& it : items) q->add(it);
    notify();
  }

  /// Wakes run to look at idle and the gate again.
  void notify() { cv()->notify_all(); }

  std::size_t queue_length() const { return queue()->size(); }

  /// Runs run on a thread (once).
  void start() {
    std::lock_guard<std::mutex> g(start_mu_);
    if (runner_.joinable()) return;
    blackboard->set(hb_key, true);
    runner_ = std::thread([this] {
      try {
        run(*blackboard);
      } catch (const std::exception& e) {
        logger(Level::Error, ed_id + ": run failed: " + e.what());
      }
    });
  }

  /// Sets `<name>_hb` false and wakes run, which returns once idle.
  /// Events already dispatched are not interrupted.
  void stop() {
    blackboard->set(hb_key, false);
    notify();
  }

  /// Waits until the run started by start has returned.
  void join() {
    std::lock_guard<std::mutex> g(start_mu_);
    if (runner_.joinable() && runner_.get_id() != std::this_thread::get_id()) runner_.join();
  }

 protected:
  /// The queue level's do_dispatch, which no override replaces: levels call it to dispatch threaded.
  bool queue_do_dispatch(Blackboard& bb, const Item& item) {
    try {
      auto type = lookup(bb, item);
      Deserialized d = type->deserialize(*this, bb, Args(item.begin() + 1, item.end()));
      dispatch(type->make(d.event_id, d.blackboard), std::move(d.args));
      return true;
    } catch (const std::exception& e) {
      logger(Level::Warn, ed_id + ": failed dispatch " + item.dump() + ": " + e.what());
      return false;
    }
  }

  static EventTypePtr lookup(Blackboard& bb, const Item& item) {
    if (!item.is_array() || item.empty()) throw std::invalid_argument("empty item");
    if (!item[0].is_string()) throw std::invalid_argument("item name is not a string");
    auto type = bb.get<EventTypePtr>(item[0].get<std::string>());
    if (!type || !*type) throw std::invalid_argument("no event type registered as " + item[0].dump());
    return *type;
  }

 private:
  bool hb(Blackboard& bb) const { return bb.get<bool>(hb_key).value_or(false); }

  std::mutex qid_mu_;
  int event_id_max_ = 0;
  std::mutex start_mu_;
  std::thread runner_;
};

/// Appends items to ed's queue, when ed is a queue level or below: what
/// an event's finish calls to hand off to the next event.
inline void enqueue_on(EventDispatch& ed, const std::vector<Item>& items) {
  auto* q = dynamic_cast<BlackboardQueueCVED*>(&ed);
  if (!q) throw std::logic_error("this dispatch has no queue");
  q->enqueue_all(items);
}

}  // namespace eventdispatch
