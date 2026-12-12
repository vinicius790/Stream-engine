#ifndef STREAM_ENGINE_HPP
#define STREAM_ENGINE_HPP
#include "stream_engine.h"
#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>
namespace stream_engine {
enum class Aggregate : int { Count = SE_AGG_COUNT, Sum = SE_AGG_SUM, Min = SE_AGG_MIN, Max = SE_AGG_MAX, Avg = SE_AGG_AVG };
class Engine {
public:
  Engine(std::int64_t window_ms, Aggregate agg = Aggregate::Sum) : handle_(se_engine_new(window_ms, static_cast<int>(agg))) { if (!handle_) throw std::invalid_argument("invalid engine parameters: window_ms must be > 0 and aggregate must be Count..Avg"); }
  ~Engine() { if (handle_) se_engine_free(handle_); }
  Engine(const Engine&) = delete; Engine& operator=(const Engine&) = delete;
  Engine(Engine&& o) noexcept : handle_(std::exchange(o.handle_, nullptr)) {}
  Engine& operator=(Engine&& o) noexcept { if (this != &o) { if (handle_) se_engine_free(handle_); handle_ = std::exchange(o.handle_, nullptr); } return *this; }
  void ingest(const std::string& key, std::int64_t value, std::int64_t event_time_ms) { if (se_engine_ingest(handle_, key.c_str(), value, event_time_ms) != 0) throw std::runtime_error("ingest failed"); }
  std::int64_t advance_watermark(std::int64_t wm) { return se_engine_advance_watermark(handle_, wm); }
  std::int64_t close_all() { return se_engine_close_all(handle_); }
  std::string drain_json() { char* r = se_engine_drain_json(handle_); if (!r) return "[]"; std::string s(r); se_string_free(r); return s; }
  std::int64_t records_in() const { return se_engine_records_in(handle_); }
private:
  SeEngineHandle* handle_;
};
}
#endif
