#ifndef STREAM_ENGINE_H
#define STREAM_ENGINE_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct SeEngineHandle SeEngineHandle;
#define SE_AGG_COUNT 0
#define SE_AGG_SUM 1
#define SE_AGG_MIN 2
#define SE_AGG_MAX 3
#define SE_AGG_AVG 4
/* Códigos de agregação: SE_AGG_COUNT..SE_AGG_AVG (0..4). Qualquer outro valor é rejeitado.
 * se_engine_new: NULL se window_ms <= 0, agg_code inválido ou panic interno.
 * se_engine_ingest: 0 ok; -1 ponteiro nulo; -2 chave não UTF-8; -3 panic interno.
 * se_engine_advance_watermark / se_engine_close_all: nº de resultados pendentes; -1 nulo; -3 panic.
 * se_engine_records_in: contagem de registros; -1 nulo; -3 panic.
 * se_engine_drain_json: NULL se nulo ou panic; liberar com se_string_free.
 * Um handle não é thread-safe: use-o a partir de uma única thread por vez. */
SeEngineHandle* se_engine_new(int64_t window_ms, int agg_code);
void se_engine_free(SeEngineHandle* ptr);
int se_engine_ingest(SeEngineHandle* ptr, const char* key, int64_t value, int64_t event_time_ms);
int64_t se_engine_advance_watermark(SeEngineHandle* ptr, int64_t watermark_ms);
int64_t se_engine_close_all(SeEngineHandle* ptr);
char* se_engine_drain_json(SeEngineHandle* ptr);
int64_t se_engine_records_in(const SeEngineHandle* ptr);
void se_string_free(char* s);
#ifdef __cplusplus
}
#endif
#endif
