package http

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
)

const maxRequestBodyBytes int64 = 1 << 20

type Server struct {
	service           *app.Service
	streamDirectStats func() any
	partitions        func() map[int]*app.Service // with the log, each partition has its own books
	health            func() (status, detail string)
}

func NewServer(service *app.Service) *Server {
	return &Server{service: service, health: func() (string, string) { return "ok", "" }}
}

// Recovering is the status while the books are being rebuilt from the log. They are not shown until that is done.
const Recovering = "recovering"

// ReadOrdersFromLog tells the server that the engine gets its orders from the log. The server then takes none itself:
// the engine rebuilds its books from the log, and an order that came in beside it would be forgotten.
// partitions gives each partition's books, and health "ok", or any other status and the details.
func (s *Server) ReadOrdersFromLog(stats func() any, partitions func() map[int]*app.Service, health func() (status, detail string)) {
	s.streamDirectStats = stats
	s.partitions = partitions
	s.health = health
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/internal/stream-direct/stats", s.handleStreamDirectStats)
	mux.HandleFunc("/internal/books/", s.handleBookInternal)
	if s.streamDirectStats == nil {
		mux.HandleFunc("/orders/submit", s.handleSubmitOrder)
		mux.HandleFunc("/orders/cancel", s.handleCancelOrder)
		mux.HandleFunc("/orders/modify", s.handleModifyOrder)
	}
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	status, detail := s.health()
	if status != "ok" {
		writeNotReady(w, status, detail)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"service": "matching-engine",
		"status":  "ok",
	})
}

func writeNotReady(w http.ResponseWriter, status, detail string) {
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{
		"service": "matching-engine",
		"status":  status,
		"detail":  detail,
	})
}

func (s *Server) handleStreamDirectStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.streamDirectStats == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"enabled":    false,
			"partitions": []any{},
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled":    true,
		"partitions": s.streamDirectStats(),
	})
}

func (s *Server) handleBookInternal(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if status, detail := s.health(); status == Recovering {
		writeNotReady(w, status, detail)
		return
	}
	relativePath := strings.TrimPrefix(r.URL.Path, "/internal/books/")
	if relativePath == r.URL.Path {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "book path must be /internal/books/{instrumentId}/stats or /internal/books/{instrumentId}/snapshot",
		})
		return
	}
	switch {
	case strings.HasSuffix(relativePath, "/stats"):
		instrumentID := strings.TrimSuffix(relativePath, "/stats")
		if instrumentID == "" || strings.Contains(instrumentID, "/") {
			writeJSON(w, http.StatusNotFound, map[string]string{
				"error": "book stats path must be /internal/books/{instrumentId}/stats",
			})
			return
		}
		if holder := s.holder(w, r, instrumentID); holder != nil {
			writeJSON(w, http.StatusOK, holder.BookStats(instrumentID))
		}
	case strings.HasSuffix(relativePath, "/snapshot"):
		instrumentID := strings.TrimSuffix(relativePath, "/snapshot")
		if instrumentID == "" || strings.Contains(instrumentID, "/") {
			writeJSON(w, http.StatusNotFound, map[string]string{
				"error": "book snapshot path must be /internal/books/{instrumentId}/snapshot",
			})
			return
		}
		holder := s.holder(w, r, instrumentID)
		if holder == nil {
			return
		}
		snapshot, ok := holder.SnapshotForInstrument(instrumentID)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{
				"error": "book not found",
			})
			return
		}
		writeJSON(w, http.StatusOK, snapshot)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "book path must be /internal/books/{instrumentId}/stats or /internal/books/{instrumentId}/snapshot",
		})
	}
}

// holder gives the service with the instrument's books. With the log, several partitions can have one, each for other
// runs or sessions. Then the request has to name the partition; if it does not, this answers it and gives nil.
func (s *Server) holder(w http.ResponseWriter, r *http.Request, instrumentID string) *app.Service {
	if s.partitions == nil {
		return s.service
	}
	named, found, holder := r.URL.Query().Get("partition"), []int{}, s.service
	for partition, service := range s.partitions() {
		if (named == "" || named == strconv.Itoa(partition)) && service.HasBook(instrumentID) {
			found, holder = append(found, partition), service
		}
	}
	if len(found) > 1 {
		slices.Sort(found)
		writeJSON(w, http.StatusConflict, map[string]any{
			"error":      "several partitions have books of this instrument; name one with ?partition=",
			"partitions": found,
		})
		return nil
	}
	return holder
}

func (s *Server) handleSubmitOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	defer r.Body.Close()

	var cmd domain.SubmitOrder
	if !decodeJSONBody(w, r, &cmd) {
		return
	}

	result := s.service.SubmitOrder(cmd)
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleCancelOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	defer r.Body.Close()

	var cmd domain.CancelOrder
	if !decodeJSONBody(w, r, &cmd) {
		return
	}

	result := s.service.CancelOrder(cmd)
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleModifyOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	defer r.Body.Close()

	var cmd domain.ModifyOrder
	if !decodeJSONBody(w, r, &cmd) {
		return
	}

	result := s.service.ModifyOrder(cmd)
	writeJSON(w, http.StatusOK, result)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{
				"error": "request body too large",
			})
			return false
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid json payload",
		})
		return false
	}

	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid json payload",
		})
		return false
	}

	return true
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
