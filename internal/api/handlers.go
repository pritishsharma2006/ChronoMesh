package api

import (
	"net/http"

	"github.com/pritishsharma2006/ChronoMesh/internal/job"
	"github.com/pritishsharma2006/ChronoMesh/internal/postgres"
)

func (h handler) submit(w http.ResponseWriter, r *http.Request) (int, any) {
	if r.URL.RawQuery != "" {
		return reject(invalid("submission does not accept query parameters"))
	}
	in, p := submission(w, r, h.timeout)
	if p != nil {
		return reject(p)
	}
	j, created, err := h.store.Submit(r.Context(), in)
	if err != nil {
		return reject(failure(err))
	}
	if created {
		if j.Status == job.Pending && h.publish != nil {
			h.publish(r.Context())
		}
		w.Header().Set("Location", "/api/v1/jobs/"+j.ID)
		return http.StatusCreated, detail(j)
	}
	return http.StatusOK, detail(j)
}

func (h handler) get(_ http.ResponseWriter, r *http.Request) (int, any) {
	id := r.PathValue("id")
	if !postgres.ValidID(id) {
		return reject(invalid("expected a job UUID"))
	}
	if r.URL.RawQuery != "" {
		return reject(invalid("job retrieval does not accept query parameters"))
	}
	j, err := h.store.Get(r.Context(), id)
	if err != nil {
		return reject(failure(err))
	}
	return http.StatusOK, detail(j)
}

func (h handler) cancel(_ http.ResponseWriter, r *http.Request) (int, any) {
	id := r.PathValue("id")
	if !postgres.ValidID(id) {
		return reject(invalid("expected a job UUID"))
	}
	if r.URL.RawQuery != "" {
		return reject(invalid("cancellation does not accept query parameters"))
	}
	j, err := h.store.Cancel(r.Context(), id)
	if err != nil {
		return reject(failure(err))
	}
	return http.StatusOK, detail(j)
}

func (h handler) list(_ http.ResponseWriter, r *http.Request) (int, any) {
	o, p := pageOptions(r, "status")
	if p != nil {
		return reject(p)
	}
	jobs, more, err := h.store.Summaries(r.Context(), o.ListOptions)
	if err != nil {
		return reject(failure(err))
	}
	return http.StatusOK, jobPage(jobs, o, more)
}

func jobPage(jobs []postgres.Summary, o pageQuery, more bool) jobList {
	out := jobList{Jobs: make([]summary, len(jobs)), pagination: pagination{o.Limit, o.Offset, more}}
	for i, j := range jobs {
		out.Jobs[i] = brief(j)
	}
	return out
}

func (h handler) attempts(_ http.ResponseWriter, r *http.Request) (int, any) {
	id := r.PathValue("id")
	if !postgres.ValidID(id) {
		return reject(invalid("expected a job UUID"))
	}
	o, p := pageOptions(r, "")
	if p != nil {
		return reject(p)
	}
	page, err := h.store.Attempts(r.Context(), id, o.Limit, o.Offset)
	if err != nil {
		return reject(failure(err))
	}
	out := attemptList{Attempts: make([]attemptResponse, len(page.Attempts)), pagination: pagination{o.Limit, o.Offset, page.HasMore}}
	for i, a := range page.Attempts {
		out.Attempts[i] = history(a)
	}
	return http.StatusOK, out
}
