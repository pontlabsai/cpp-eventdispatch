# Changelog

## 0.3.3

First release. Implements eventdispatch spec 0.3.3: base (core, queue,
cs), sim and recording, on the trunk, with the reference's class names
and inheritance.

- Header-only C++17; depends on nlohmann/json (3.2+) and the standard
  library's threads. CMake target `eventdispatch::eventdispatch`.
- Levels: `EventDispatch` → `BlackboardQueueCVED` → `CSBQCVED` →
  `SimClockCSBQCVED` → `SimClockRecordingDispatch` (a
  `RecordingMixin<SimClockCSBQCVED>`), and `WallClockRecordingDispatch`
  (a `RecordingMixin<CSBQCVED>`). Every hook is virtual.
- Passes all 58 conformance scenarios of the claimed profiles (spec
  v0.3.3), including the trunk branches, under ThreadSanitizer and the
  stress mode.
