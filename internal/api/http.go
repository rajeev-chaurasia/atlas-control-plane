package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/rajeev-chaurasia/atlas-control-plane/internal/spec"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/store"
	"github.com/rajeev-chaurasia/atlas-control-plane/internal/telemetry"
)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/jobs", timed("submit", s.httpSubmit))
	mux.Handle("GET /v1/jobs/{id}", timed("get", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Get(r.Context(), bearer(r), r.PathValue("id"))
		reply(w, http.StatusOK, v, err)
	}))
	mux.Handle("DELETE /v1/jobs/{id}", timed("cancel", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Cancel(r.Context(), bearer(r), r.PathValue("id"))
		reply(w, http.StatusOK, v, err)
	}))
	return mux
}

func bearer(r *http.Request) string {
	tok, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return tok
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

func timed(route string, h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: 200}
		h(sw, r)
		telemetry.APIRequests.WithLabelValues(route, strconv.Itoa(sw.code)).Observe(time.Since(start).Seconds())
	})
}

type errorBody struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func reply(w http.ResponseWriter, ok int, v JobView, err error) {
	var sh *ShedError
	switch {
	case err == nil:
		writeJSON(w, ok, v)
	case errors.As(err, &sh):
		w.Header().Set("Retry-After", strconv.Itoa(int(sh.Retry.Seconds()+0.999)))
		writeJSON(w, http.StatusTooManyRequests, errorBody{sh.Reason})
	case errors.Is(err, ErrUnauthenticated):
		writeJSON(w, http.StatusUnauthorized, errorBody{err.Error()})
	case errors.Is(err, ErrNotFound):
		writeJSON(w, http.StatusNotFound, errorBody{err.Error()})
	case errors.Is(err, spec.ErrInvalid):
		writeJSON(w, http.StatusBadRequest, errorBody{err.Error()})
	case errors.Is(err, store.ErrConflict), errors.Is(err, ErrMoved):
		writeJSON(w, http.StatusConflict, errorBody{err.Error()})
	default:
		writeJSON(w, http.StatusServiceUnavailable, errorBody{ErrUnavailable.Error()})
	}
}

func (s *Server) httpSubmit(w http.ResponseWriter, r *http.Request) {
	var sp spec.Spec
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&sp); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{"malformed spec: " + err.Error()})
		return
	}
	v, err := s.Submit(r.Context(), bearer(r), sp)
	code := http.StatusCreated
	if v.Idempotent {
		code = http.StatusOK
	}
	reply(w, code, v, err)
}
