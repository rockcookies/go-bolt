package handler

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/monitor"
	"github.com/rockcookies/go-bolt/server"
)

const basePath = "/camellia/delayQueue"

// Handler provides HTTP endpoints for the delay queue API.
type Handler struct {
	server      *server.Server
	longPolling *server.LongPollingExecutor
	monitor     *monitor.Monitor
}

// NewHandler creates a new HTTP handler.
func NewHandler(srv *server.Server, lp *server.LongPollingExecutor, mon *monitor.Monitor) *Handler {
	return &Handler{
		server:      srv,
		longPolling: lp,
		monitor:     mon,
	}
}

// Register registers all delay queue routes on the given ServeMux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST "+basePath+"/sendMsg", h.handleSendMsg)
	mux.HandleFunc("POST "+basePath+"/pullMsg", h.handlePullMsg)
	mux.HandleFunc("POST "+basePath+"/longPollingMsg", h.handleLongPollingMsg)
	mux.HandleFunc("POST "+basePath+"/ackMsg", h.handleAckMsg)
	mux.HandleFunc("POST "+basePath+"/deleteMsg", h.handleDeleteMsg)
	mux.HandleFunc("POST "+basePath+"/getMsg", h.handleGetMsg)
	mux.HandleFunc("GET "+basePath+"/getMonitorData", h.handleGetMonitorData)
	mux.HandleFunc("GET "+basePath+"/getTopicInfo", h.handleGetTopicInfo)
	mux.HandleFunc("GET "+basePath+"/getTopicInfoList", h.handleGetTopicInfoList)
}

func (h *Handler) handleSendMsg(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, &model.SendResponse{Code: model.CodeParamWrong, Msg: "invalid form"})
		return
	}

	req := &model.SendRequest{
		Topic:       r.FormValue("topic"),
		MsgID:       r.FormValue("msgId"),
		Msg:         r.FormValue("msg"),
		DelayMillis: parseInt64(r.FormValue("delayMillis"), 0),
		TTLMillis:   parseInt64(r.FormValue("ttlMillis"), -1),
		MaxRetry:    int(parseInt64(r.FormValue("maxRetry"), -1)),
	}

	resp := h.server.SendMsg(r.Context(), req)
	writeJSON(w, resp)
}

func (h *Handler) handlePullMsg(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, &model.PullResponse{Code: model.CodeParamWrong, Msg: "invalid form"})
		return
	}

	req := &model.PullRequest{
		Topic:            r.FormValue("topic"),
		AckTimeoutMillis: parseInt64(r.FormValue("ackTimeoutMillis"), 0),
		Batch:            int(parseInt64(r.FormValue("batch"), 1)),
	}

	resp := h.server.PullMsg(r.Context(), req)
	writeJSON(w, resp)
}

func (h *Handler) handleLongPollingMsg(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, &model.PullResponse{Code: model.CodeParamWrong, Msg: "invalid form"})
		return
	}

	req := &model.PullRequest{
		Topic:            r.FormValue("topic"),
		AckTimeoutMillis: parseInt64(r.FormValue("ackTimeoutMillis"), 0),
		Batch:            int(parseInt64(r.FormValue("batch"), 1)),
	}
	timeoutMs := parseInt64(r.FormValue("longPollingTimeoutMillis"), 0)

	resp := h.longPolling.LongPollingMsg(r.Context(), req, timeoutMs)
	writeJSON(w, resp)
}

func (h *Handler) handleAckMsg(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, &model.AckResponse{Code: model.CodeParamWrong, Msg: "invalid form"})
		return
	}

	req := &model.AckRequest{
		Topic: r.FormValue("topic"),
		MsgID: r.FormValue("msgId"),
		Ack:   r.FormValue("ack") == "true",
	}

	resp := h.server.AckMsg(r.Context(), req)
	writeJSON(w, resp)
}

func (h *Handler) handleDeleteMsg(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, &model.DeleteResponse{Code: model.CodeParamWrong, Msg: "invalid form"})
		return
	}

	req := &model.DeleteRequest{
		Topic:      r.FormValue("topic"),
		MsgID:      r.FormValue("msgId"),
		HardDelete: r.FormValue("hardDelete") == "true",
	}

	resp := h.server.DeleteMsg(r.Context(), req)
	writeJSON(w, resp)
}

func (h *Handler) handleGetMsg(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSON(w, &model.GetResponse{Code: model.CodeParamWrong, Msg: "invalid form"})
		return
	}

	req := &model.GetRequest{
		Topic: r.FormValue("topic"),
		MsgID: r.FormValue("msgId"),
	}

	resp := h.server.GetMsg(r.Context(), req)
	writeJSON(w, resp)
}

func (h *Handler) handleGetMonitorData(w http.ResponseWriter, _ *http.Request) {
	data := h.monitor.GetMonitorData()
	writeJSON(w, map[string]any{
		"code": model.CodeSuccess,
		"data": data,
	})
}

func (h *Handler) handleGetTopicInfo(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		writeJSON(w, map[string]any{
			"code": model.CodeParamWrong,
			"msg":  "topic is required",
		})
		return
	}

	info := h.monitor.GetTopicInfo(topic)
	writeJSON(w, map[string]any{
		"code": model.CodeSuccess,
		"data": info,
	})
}

func (h *Handler) handleGetTopicInfoList(w http.ResponseWriter, _ *http.Request) {
	infos := h.monitor.GetTopicInfoList()
	writeJSON(w, map[string]any{
		"code": model.CodeSuccess,
		"data": infos,
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(v) //nolint:errcheck
}

func parseInt64(s string, defaultVal int64) int64 {
	if s == "" {
		return defaultVal
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return defaultVal
	}
	return v
}
