cmake_minimum_required(VERSION 3.20)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(pm-database
    VERSION 0.1.0
    DESCRIPTION "PolyMech portable database and sync-replica library (SQLite default backend)"
    LANGUAGES C CXX)
  set(PM_DATABASE_BACKEND_POSTGRES ON CACHE BOOL
    "Standalone package CLI may compile PgSyncStore when libpq is available" FORCE)
endif()

option(PM_DATABASE_BACKEND_SQLITE "Compile the default SQLite backend" ON)
option(PM_DATABASE_BACKEND_MEMORY "Compile the in-memory reference/test backend" ON)
# Desktop and Android clients keep local SQLite and sync over the HTTP server API.
# libpq / PgSyncStore belong to the standalone package CLI and a future in-process
# server agent backend. Subdirectory consumers default this OFF.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  set(_pm_database_postgres_default ON)
else()
  set(_pm_database_postgres_default OFF)
endif()
option(PM_DATABASE_BACKEND_POSTGRES
  "Compile PgSyncStore when libpq is available. Package CLI and server backends only."
  ${_pm_database_postgres_default})
set(PM_DATABASE_SQLITE_DIR "" CACHE PATH
  "Optional local directory containing sqlite3.c and sqlite3.h (skips FetchContent download)")

include(FetchContent)

if(NOT TARGET nlohmann_json::nlohmann_json)
  set(JSON_BuildTests OFF CACHE BOOL "" FORCE)
  FetchContent_Declare(
    nlohmann_json
    GIT_REPOSITORY https://github.com/nlohmann/json.git
    GIT_TAG v3.11.3
    GIT_SHALLOW TRUE)
  FetchContent_MakeAvailable(nlohmann_json)
endif()

if(PM_DATABASE_BACKEND_SQLITE)
  enable_language(C)
  if(PM_DATABASE_SQLITE_DIR AND EXISTS "${PM_DATABASE_SQLITE_DIR}/sqlite3.c")
    set(_PM_SQLITE_SRC_DIR "${PM_DATABASE_SQLITE_DIR}")
  elseif(ANDROID)
    # Android SDK CMake 3.22 rejects FetchContent URL downloads
    # ("At least one entry of URL is a path"). Download the zip ourselves.
    set(_PM_SQLITE_SRC_DIR "${CMAKE_CURRENT_BINARY_DIR}/sqlite-amalgamation-3510300")
    if(NOT EXISTS "${_PM_SQLITE_SRC_DIR}/sqlite3.c")
      set(_pm_sqlite_zip "${CMAKE_CURRENT_BINARY_DIR}/sqlite-amalgamation-3510300.zip")
      if(NOT EXISTS "${_pm_sqlite_zip}")
        file(DOWNLOAD
          "https://www.sqlite.org/2026/sqlite-amalgamation-3510300.zip"
          "${_pm_sqlite_zip}"
          SHOW_PROGRESS
          STATUS _pm_sqlite_dl)
        list(GET _pm_sqlite_dl 0 _pm_sqlite_code)
        if(NOT _pm_sqlite_code EQUAL 0)
          message(FATAL_ERROR "SQLite amalgamation download failed: ${_pm_sqlite_dl}")
        endif()
      endif()
      file(ARCHIVE_EXTRACT
        INPUT "${_pm_sqlite_zip}"
        DESTINATION "${CMAKE_CURRENT_BINARY_DIR}")
    endif()
    if(NOT EXISTS "${_PM_SQLITE_SRC_DIR}/sqlite3.c")
      message(FATAL_ERROR "SQLite amalgamation is missing sqlite3.c in ${_PM_SQLITE_SRC_DIR}")
    endif()
  else()
    FetchContent_Declare(
      pm_sqlite_amalgamation
      URL https://www.sqlite.org/2026/sqlite-amalgamation-3510300.zip
      DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
    FetchContent_MakeAvailable(pm_sqlite_amalgamation)
    set(_PM_SQLITE_SRC_DIR "${pm_sqlite_amalgamation_SOURCE_DIR}")
  endif()

  if(NOT TARGET pm-sqlite3)
    add_library(pm-sqlite3 STATIC "${_PM_SQLITE_SRC_DIR}/sqlite3.c")
    target_include_directories(pm-sqlite3 PUBLIC "${_PM_SQLITE_SRC_DIR}")
    target_compile_definitions(pm-sqlite3 PUBLIC
      SQLITE_THREADSAFE=1
      SQLITE_ENABLE_FTS5=1
      SQLITE_ENABLE_JSON1=1
      SQLITE_ENABLE_RTREE=1
      SQLITE_DEFAULT_FOREIGN_KEYS=1
      SQLITE_DEFAULT_WAL_SYNCHRONOUS=1
      SQLITE_TEMP_STORE=2
      SQLITE_USE_URI=1
      SQLITE_DQS=0
      SQLITE_OMIT_DEPRECATED=1)
    if(MSVC)
      target_compile_options(pm-sqlite3 PRIVATE /W0)
    else()
      target_compile_options(pm-sqlite3 PRIVATE -w)
      if(NOT WIN32 AND NOT ANDROID)
        target_link_libraries(pm-sqlite3 PUBLIC dl pthread)
      endif()
    endif()
  endif()
endif()

set(_PM_POSTGRES_FOUND OFF)
if(ANDROID AND PM_DATABASE_BACKEND_POSTGRES)
  message(STATUS "pm-database: Android client build -> PgSyncStore stays off")
endif()
if(PM_DATABASE_BACKEND_POSTGRES AND NOT ANDROID)
  if(WIN32 AND NOT DEFINED PostgreSQL_ROOT)
    foreach(_pg_ver 18 17 16 15)
      if(EXISTS "C:/Program Files/PostgreSQL/${_pg_ver}/include/libpq-fe.h")
        set(PostgreSQL_ROOT "C:/Program Files/PostgreSQL/${_pg_ver}")
        break()
      endif()
    endforeach()
  endif()
  find_package(PostgreSQL QUIET)
  if(PostgreSQL_FOUND)
    set(_PM_POSTGRES_FOUND ON)
    message(STATUS "pm-database: PostgreSQL libpq found (${PostgreSQL_VERSION_STRING}) -> enabling PgSyncStore")
  else()
    message(STATUS "pm-database: PostgreSQL libpq not found -> building without PgSyncStore")
  endif()
endif()

set(PM_DATABASE_LIB_SOURCES
  src/error.cpp
  src/codec.cpp
  src/store.cpp
  src/write_queue.cpp
  src/sync_driver.cpp)

if(PM_DATABASE_BACKEND_MEMORY)
  list(APPEND PM_DATABASE_LIB_SOURCES src/memory_backend.cpp)
endif()

if(PM_DATABASE_BACKEND_SQLITE)
  list(APPEND PM_DATABASE_LIB_SOURCES
    src/sqlite_engine.cpp
    src/sqlite_backend.cpp)
endif()

if(_PM_POSTGRES_FOUND)
  list(APPEND PM_DATABASE_LIB_SOURCES src/pg_sync_store.cpp)
endif()

add_library(pm-database-lib STATIC ${PM_DATABASE_LIB_SOURCES})
add_library(pm::database ALIAS pm-database-lib)
target_include_directories(pm-database-lib
  PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_compile_features(pm-database-lib PUBLIC cxx_std_20)
target_link_libraries(pm-database-lib PUBLIC nlohmann_json::nlohmann_json)

if(PM_DATABASE_BACKEND_SQLITE)
  target_compile_definitions(pm-database-lib PUBLIC PM_DATABASE_HAS_SQLITE=1)
  target_link_libraries(pm-database-lib PRIVATE pm-sqlite3)
else()
  target_compile_definitions(pm-database-lib PUBLIC PM_DATABASE_HAS_SQLITE=0)
endif()

if(PM_DATABASE_BACKEND_MEMORY)
  target_compile_definitions(pm-database-lib PUBLIC PM_DATABASE_HAS_MEMORY=1)
else()
  target_compile_definitions(pm-database-lib PUBLIC PM_DATABASE_HAS_MEMORY=0)
endif()

if(_PM_POSTGRES_FOUND)
  target_compile_definitions(pm-database-lib PUBLIC PM_DATABASE_HAS_POSTGRES=1)
  target_link_libraries(pm-database-lib PRIVATE PostgreSQL::PostgreSQL)
else()
  target_compile_definitions(pm-database-lib PUBLIC PM_DATABASE_HAS_POSTGRES=0)
endif()

if(NOT CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  if(TARGET pm-commons-lib)
    target_link_libraries(pm-database-lib PUBLIC pm-commons-lib)
  endif()
endif()

if(MSVC)
  target_compile_definitions(pm-database-lib PRIVATE
    _CRT_SECURE_NO_WARNINGS
    NOMINMAX)
  target_compile_options(pm-database-lib PRIVATE /W4 /utf-8 /EHsc)
else()
  target_compile_options(pm-database-lib PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  if(NOT TARGET CLI11::CLI11)
    set(CLI11_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(CLI11_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(
      cli11
      GIT_REPOSITORY https://github.com/CLIUtils/CLI11.git
      GIT_TAG v2.4.2
      GIT_SHALLOW TRUE)
    FetchContent_MakeAvailable(cli11)
  endif()

  add_executable(pm-database
    cli/main.cpp
    cli/selftest.cpp
    cli/bench.cpp
    cli/queue_bench.cpp
    cli/sync_http.cpp
    cli/pg_commands.cpp)
  target_link_libraries(pm-database PRIVATE
    pm-database-lib
    CLI11::CLI11
    nlohmann_json::nlohmann_json)
  if(WIN32)
    target_link_libraries(pm-database PRIVATE ws2_32)
  endif()
  target_compile_features(pm-database PRIVATE cxx_std_20)
  if(MSVC)
    target_compile_definitions(pm-database PRIVATE
      _CRT_SECURE_NO_WARNINGS
      NOMINMAX)
    target_compile_options(pm-database PRIVATE /W4 /utf-8 /EHsc)
  else()
    target_compile_options(pm-database PRIVATE -Wall -Wextra -Wpedantic)
  endif()
endif()
