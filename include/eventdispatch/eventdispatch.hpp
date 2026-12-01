// eventdispatch for C++17: the trunk of spec v0.3.3, header-only.
//
//   EventDispatch
//   └─ BlackboardQueueCVED
//      └─ CSBQCVED
//         ├─ SimClockCSBQCVED
//         │  └─ SimClockRecordingDispatch
//         └─ WallClockRecordingDispatch
//
// Each level is a class with virtual hooks, named as in the reference,
// python-eventdispatch. Subclass any level and override only the hooks
// you need.
#pragma once

#include "core.hpp"
#include "queue.hpp"
#include "cs.hpp"
#include "sim.hpp"
#include "recording.hpp"
