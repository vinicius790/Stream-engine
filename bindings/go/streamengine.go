package streamengine

/*
#cgo CFLAGS: -I${SRCDIR}/../../include
#cgo LDFLAGS: -L${SRCDIR}/../../target/release -lstream_engine -lpthread -ldl -lm
#include "stream_engine.h"
#include <stdlib.h>
*/
import "C"

import (
	"encoding/json"
	"errors"
	"runtime"
	"unsafe"
)

// Agg é o código de agregação (SE_AGG_*).
type Agg int

const (
	AggCount Agg = C.SE_AGG_COUNT
	AggSum   Agg = C.SE_AGG_SUM
	AggMin   Agg = C.SE_AGG_MIN
	AggMax   Agg = C.SE_AGG_MAX
	AggAvg   Agg = C.SE_AGG_AVG
)

var (
	ErrClosed      = errors.New("engine closed")
	ErrInvalidArgs = errors.New("invalid engine parameters: windowMs must be > 0 and agg must be AggCount..AggAvg")
	ErrInvalidUTF8 = errors.New("key is not valid UTF-8")
	ErrInternal    = errors.New("internal engine error (panic)")
)

// WindowResult é um resultado de janela emitido pelo motor.
type WindowResult struct {
	Key         string `json:"key"`
	WindowStart int64  `json:"window_start"`
	WindowEnd   int64  `json:"window_end"`
	Aggregate   int64  `json:"aggregate"`
}

// Engine é um handle do motor nativo. Não é seguro para uso concorrente.
type Engine struct{ ptr *C.SeEngineHandle }

// NewEngine cria um motor com janelas tumbling de windowMs e a agregação agg.
func NewEngine(windowMs int64, agg Agg) (*Engine, error) {
	if windowMs <= 0 || agg < AggCount || agg > AggAvg {
		return nil, ErrInvalidArgs
	}
	p := C.se_engine_new(C.int64_t(windowMs), C.int(agg))
	if p == nil {
		return nil, ErrInvalidArgs
	}
	e := &Engine{ptr: p}
	runtime.SetFinalizer(e, (*Engine).Close)
	return e, nil
}

// Close libera o handle nativo. É seguro chamar mais de uma vez.
func (e *Engine) Close() {
	if e.ptr != nil {
		C.se_engine_free(e.ptr)
		e.ptr = nil
	}
}

// Ingest envia um registro (chave, valor, timestamp de evento em ms).
func (e *Engine) Ingest(key string, value, eventTimeMs int64) error {
	if e.ptr == nil {
		return ErrClosed
	}
	ck := C.CString(key)
	defer C.free(unsafe.Pointer(ck))
	switch C.se_engine_ingest(e.ptr, ck, C.int64_t(value), C.int64_t(eventTimeMs)) {
	case 0:
		return nil
	case -2:
		return ErrInvalidUTF8
	case -3:
		return ErrInternal
	default:
		return ErrClosed
	}
}

// AdvanceWatermark dispara as janelas até o watermark e devolve o nº de resultados pendentes.
func (e *Engine) AdvanceWatermark(watermarkMs int64) (int64, error) {
	if e.ptr == nil {
		return 0, ErrClosed
	}
	n := int64(C.se_engine_advance_watermark(e.ptr, C.int64_t(watermarkMs)))
	if n < 0 {
		return 0, ErrInternal
	}
	return n, nil
}

// CloseAll emite todas as janelas abertas e devolve o nº de resultados pendentes.
func (e *Engine) CloseAll() (int64, error) {
	if e.ptr == nil {
		return 0, ErrClosed
	}
	n := int64(C.se_engine_close_all(e.ptr))
	if n < 0 {
		return 0, ErrInternal
	}
	return n, nil
}

// RecordsIn devolve quantos registros foram aceitos.
func (e *Engine) RecordsIn() (int64, error) {
	if e.ptr == nil {
		return 0, ErrClosed
	}
	n := int64(C.se_engine_records_in(e.ptr))
	if n < 0 {
		return 0, ErrInternal
	}
	return n, nil
}

// Drain remove e devolve os resultados pendentes.
func (e *Engine) Drain() ([]WindowResult, error) {
	if e.ptr == nil {
		return nil, ErrClosed
	}
	raw := C.se_engine_drain_json(e.ptr)
	if raw == nil {
		return nil, ErrInternal
	}
	defer C.se_string_free(raw)
	var out []WindowResult
	if err := json.Unmarshal([]byte(C.GoString(raw)), &out); err != nil {
		return nil, err
	}
	return out, nil
}
