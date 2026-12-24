package api

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/observability"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

func (h handler) deadLetters(_ http.ResponseWriter, r *http.Request) (int, any) {
	o, p := pageOptions(r, "")
	if p != nil {
		return reject(p)
	}
	start := time.Now()
	jobs, more, err := h.store.DeadLetters(r.Context(), o.Limit, o.Offset)
	metrics := observability.From(r.Context())
	metrics.DB("deadletters", start, err)
	if err != nil {
		return reject(failure(err))
	}
	return http.StatusOK, jobPage(jobs, o, more)
}

func (h handler) deadLetter(_ http.ResponseWriter, r *http.Request) (int, any) {
	id := r.PathValue("id")
	if !postgres.ValidID(id) || r.URL.RawQuery != "" {
		return reject(invalid("expected a job UUID without query parameters"))
	}
	start := time.Now()
	j, err := h.store.DeadLetter(r.Context(), id)
	metrics := observability.From(r.Context())
	metrics.DB("deadletter", start, err)
	if err != nil {
		return reject(failure(err))
	}
	return http.StatusOK, detail(j)
}

func replayBody(w http.ResponseWriter, r *http.Request) *problem {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	var large *http.MaxBytesError
	if errors.As(err, &large) {
		return &problem{413, "payload_too_large", "replay body exceeds 1 KiB"}
	}
	if err != nil {
		return invalid("cannot read replay body")
	}
	if len(body) == 0 {
		return nil
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if len(r.Header.Values("Content-Type")) != 1 || err != nil || media != "application/json" {
		return &problem{415, "unsupported_media_type", "Content-Type must be application/json"}
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil || obj == nil || len(obj) != 0 {
		return invalid("expected an empty body or empty JSON object")
	}
	return nil
}

func (h handler) replay(w http.ResponseWriter, r *http.Request) (int, any) {
	source := r.PathValue("id")
	if !postgres.ValidID(source) || r.URL.RawQuery != "" {
		return reject(invalid("expected a job UUID without query parameters"))
	}
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !job.ValidIdempotencyKey(keys[0]) {
		return reject(invalid("provide one nonblank Idempotency-Key of at most 256 bytes without commas or controls"))
	}
	if p := replayBody(w, r); p != nil {
		return reject(p)
	}
	start := time.Now()
	j, created, err := h.store.Replay(r.Context(), source, keys[0])
	metrics := observability.From(r.Context())
	metrics.DB("replay", start, err)
	if metrics != nil {
		if outcome := creationOutcome(created, err); outcome != "" {
			metrics.Replays.WithLabelValues(outcome).Inc()
		}
	}
	duration := time.Since(start)
	if err != nil {
		p := failure(err)
		if errors.Is(err, postgres.ErrIdempotency) {
			p.Message = "replay key already used for another source job"
		}
		h.logger.Warn("replay failed", "source_job_id", source, "category", p.Code, "duration", duration)
		return reject(p)
	}
	h.logger.Info("job replay", "source_job_id", source, "replayed_job_id", j.ID, "created", created, "duration", duration)
	if created {
		w.Header().Set("Location", "/api/v1/jobs/"+j.ID)
		if h.publish != nil {
			h.publish(r.Context())
		}
		return http.StatusCreated, detail(j)
	}
	return http.StatusOK, detail(j)
}
