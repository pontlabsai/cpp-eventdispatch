cmake_minimum_required(VERSION 3.16)
project(eventdispatch VERSION 0.3.3 LANGUAGES CXX)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  set(_ed_top ON)
else()
  set(_ed_top OFF)
endif()
option(EVENTDISPATCH_BUILD_TESTS "Build the unit and conformance tests" ${_ed_top})

find_package(Threads REQUIRED)
find_package(nlohmann_json 3.2 QUIET)
if(NOT nlohmann_json_FOUND)
  include(FetchContent)
  FetchContent_Declare(json URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz)
  FetchContent_MakeAvailable(json)
endif()

# header-only
add_library(eventdispatch INTERFACE)
add_library(eventdispatch::eventdispatch ALIAS eventdispatch)
target_include_directories(eventdispatch INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:include>)
target_compile_features(eventdispatch INTERFACE cxx_std_17)
target_link_libraries(eventdispatch INTERFACE nlohmann_json::nlohmann_json Threads::Threads)

# install and export only against an installed nlohmann_json (a fetched
# one has no export set to depend on)
if(nlohmann_json_FOUND)
  include(GNUInstallDirs)
  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  install(TARGETS eventdispatch EXPORT eventdispatchTargets)
  install(EXPORT eventdispatchTargets NAMESPACE eventdispatch:: DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/eventdispatch)
  file(WRITE ${CMAKE_CURRENT_BINARY_DIR}/eventdispatchConfig.cmake
    "include(CMakeFindDependencyMacro)\nfind_dependency(Threads)\nfind_dependency(nlohmann_json)\ninclude(\"\${CMAKE_CURRENT_LIST_DIR}/eventdispatchTargets.cmake\")\n")
  install(FILES ${CMAKE_CURRENT_BINARY_DIR}/eventdispatchConfig.cmake DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/eventdispatch)
endif()

if(EVENTDISPATCH_BUILD_TESTS)
  enable_testing()
  foreach(t unit conformance example)
    add_executable(${t} tests/${t}.cpp)
    target_link_libraries(${t} PRIVATE eventdispatch)
    if(NOT MSVC)
      target_compile_options(${t} PRIVATE -Wall -Wextra -Wpedantic)
    endif()
  endforeach()
  add_test(NAME unit COMMAND unit)
  add_test(NAME example COMMAND example)
  add_test(NAME conformance COMMAND conformance --spec ${CMAKE_CURRENT_SOURCE_DIR}/spec)
endif()
