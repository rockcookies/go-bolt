package handler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rockcookies/go-bolt/handler"
	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/server"
	"github.com/rockcookies/go-bolt/testutil"
)

type HandlerSuite struct {
	suite.Suite
	env    *testutil.Env
	mux    *http.ServeMux
	server *httptest.Server
	lp     *server.LongPollingExecutor
}

func TestHandlerSuite(t *testing.T) {
	suite.Run(t, new(HandlerSuite))
}

func (s *HandlerSuite) SetupTest() {
	s.env = testutil.SetupTestServer(s.T())
	ctx := context.Background()
	s.env.Server.Start(nil, ctx)
	s.lp = server.NewLongPollingExecutor(s.env.Server)
	s.lp.Start(nil, ctx)

	s.mux = http.NewServeMux()
	h := handler.NewHandler(s.env.Server, s.lp, s.env.Monitor)
	h.Register(s.mux)
	s.server = httptest.NewServer(s.mux)
	s.T().Cleanup(func() {
		s.server.Close()
		s.lp.Shutdown()
		s.env.Server.Shutdown()
	})
}

func (s *HandlerSuite) postForm(path string, data url.Values) *http.Response {
	resp, err := http.Post(s.server.URL+path, "application/x-www-form-urlencoded",
		strings.NewReader(data.Encode()))
	require.NoError(s.T(), err)
	return resp
}

func (s *HandlerSuite) get(path string) *http.Response {
	resp, err := http.Get(s.server.URL + path)
	require.NoError(s.T(), err)
	return resp
}

func (s *HandlerSuite) decodeJSON(resp *http.Response, v any) {
	defer resp.Body.Close()
	err := json.NewDecoder(resp.Body).Decode(v)
	require.NoError(s.T(), err)
}

func (s *HandlerSuite) TestHandler_SendMsg() {
	resp := s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result model.SendResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeSuccess, result.Code)
	assert.NotNil(s.T(), result.DelayMsg)
	assert.Equal(s.T(), "hello", result.DelayMsg.Msg)
}

func (s *HandlerSuite) TestHandler_PullMsg() {
	// Send first.
	s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})

	resp := s.postForm("/camellia/delayQueue/pullMsg", url.Values{
		"topic": {"topic1"},
		"batch": {"1"},
	})
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result model.PullResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeSuccess, result.Code)
	assert.Len(s.T(), result.DelayMsgList, 1)
}

func (s *HandlerSuite) TestHandler_AckMsg() {
	// Send and pull.
	s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msgId":       {"msg1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})
	s.postForm("/camellia/delayQueue/pullMsg", url.Values{
		"topic": {"topic1"},
		"batch": {"1"},
	})

	resp := s.postForm("/camellia/delayQueue/ackMsg", url.Values{
		"topic": {"topic1"},
		"msgId": {"msg1"},
		"ack":   {"true"},
	})
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result model.AckResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeSuccess, result.Code)
}

func (s *HandlerSuite) TestHandler_DeleteMsg() {
	s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msgId":       {"msg1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})

	resp := s.postForm("/camellia/delayQueue/deleteMsg", url.Values{
		"topic": {"topic1"},
		"msgId": {"msg1"},
	})
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result model.DeleteResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeSuccess, result.Code)
}

func (s *HandlerSuite) TestHandler_GetMsg() {
	s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msgId":       {"msg1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})

	resp := s.postForm("/camellia/delayQueue/getMsg", url.Values{
		"topic": {"topic1"},
		"msgId": {"msg1"},
	})
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result model.GetResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeSuccess, result.Code)
	assert.Equal(s.T(), "hello", result.DelayMsg.Msg)
}

func (s *HandlerSuite) TestHandler_GetMsg_NotFound() {
	resp := s.postForm("/camellia/delayQueue/getMsg", url.Values{
		"topic": {"topic1"},
		"msgId": {"nonexistent"},
	})

	var result model.GetResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeNotExists, result.Code)
}

func (s *HandlerSuite) TestHandler_SendMsg_BadRequest() {
	resp := s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic": {""},
		"msg":   {""},
	})

	var result model.SendResponse
	s.decodeJSON(resp, &result)
	assert.Equal(s.T(), model.CodeParamWrong, result.Code)
}

func (s *HandlerSuite) TestHandler_GetMonitorData() {
	resp := s.get("/camellia/delayQueue/getMonitorData")
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result map[string]any
	s.decodeJSON(resp, &result)
	code, ok := result["code"].(float64)
	assert.True(s.T(), ok)
	assert.Equal(s.T(), float64(model.CodeSuccess), code)
}

func (s *HandlerSuite) TestHandler_GetTopicInfo() {
	// Send a message to register the topic in the monitor.
	s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})

	resp := s.get("/camellia/delayQueue/getTopicInfo?topic=topic1")
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result map[string]any
	s.decodeJSON(resp, &result)
	code, ok := result["code"].(float64)
	assert.True(s.T(), ok)
	assert.Equal(s.T(), float64(model.CodeSuccess), code)
}

func (s *HandlerSuite) TestHandler_GetTopicInfoList() {
	s.postForm("/camellia/delayQueue/sendMsg", url.Values{
		"topic":       {"topic1"},
		"msg":         {"hello"},
		"delayMillis": {"0"},
	})

	resp := s.get("/camellia/delayQueue/getTopicInfoList")
	assert.Equal(s.T(), http.StatusOK, resp.StatusCode)

	var result map[string]any
	s.decodeJSON(resp, &result)
	code, ok := result["code"].(float64)
	assert.True(s.T(), ok)
	assert.Equal(s.T(), float64(model.CodeSuccess), code)
}

func (s *HandlerSuite) TestHandler_ContentType() {
	resp := s.get("/camellia/delayQueue/getMonitorData")
	assert.Contains(s.T(), resp.Header.Get("Content-Type"), "application/json")
	resp.Body.Close()
}
