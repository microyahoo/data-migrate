package feishu

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

type testCard struct {
	Header struct {
		Template string `json:"template"`
		Title    struct {
			Content string `json:"content"`
		} `json:"title"`
	} `json:"header"`
	Elements []struct {
		Tag    string `json:"tag"`
		Fields []struct {
			Text struct {
				Content string `json:"content"`
			} `json:"text"`
		} `json:"fields"`
		Text struct {
			Content string `json:"content"`
		} `json:"text"`
		Actions []struct {
			URL string `json:"url"`
		} `json:"actions"`
	} `json:"elements"`
}

func (c testCard) fieldTexts() []string {
	var out []string
	for _, el := range c.Elements {
		for _, f := range el.Fields {
			out = append(out, f.Text.Content)
		}
	}
	return out
}

func TestTaskCardCompletedIncludesTotals(t *testing.T) {
	task := &model.Task{ID: "t", Name: "同步_数据", Status: model.TaskStatusCompleted,
		SourceFS: "src:bucket/a", DestinationFS: "dst:bucket/b", Owner: "alice", OwnerDisplayName: "Alice",
		FilesDone: 1234567, BytesDone: 5 << 30, AvgSpeed: 120 << 20}
	raw, _ := json.Marshal(taskCard(task, ""))
	var card testCard
	if err := json.Unmarshal(raw, &card); err != nil {
		t.Fatal(err)
	}
	if card.Header.Template != "green" || card.Header.Title.Content != "数据流动任务已完成" {
		t.Errorf("header = %+v", card.Header)
	}
	want := []string{
		"**任务名称**\n同步&#95;数据",
		"**状态**\n已完成",
		"**源端**\nsrc:bucket/a",
		"**目标端**\ndst:bucket/b",
		"**创建人**\nAlice",
		"**总文件数**\n1,234,567",
		"**总容量**\n5.00 GiB",
		"**平均速度**\n120.0 MiB/s",
	}
	got := card.fieldTexts()
	if len(got) != len(want) {
		t.Fatalf("fields = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("field %d = %q, want %q", i, got[i], want[i])
		}
	}
	if len(card.Elements) != 1 {
		t.Errorf("no link button expected without publicURL, got %d elements", len(card.Elements))
	}
}

func TestTaskCardRunningOmitsTotalsAndEmptyDestination(t *testing.T) {
	task := &model.Task{ID: "t", Name: "n", Status: model.TaskStatusRunning, SourceFS: "src:b",
		OwnerEmail: "bob@example.com", FilesDone: 3}
	raw, _ := json.Marshal(taskCard(task, ""))
	var card testCard
	json.Unmarshal(raw, &card)
	if card.Header.Template != "blue" {
		t.Errorf("template = %q", card.Header.Template)
	}
	got := card.fieldTexts()
	want := []string{"**任务名称**\nn", "**状态**\n开始运行", "**源端**\nsrc:b", "**创建人**\n<at email=bob@example.com></at>"}
	if len(got) != len(want) {
		t.Fatalf("fields = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("field %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestNotifyTaskSendsInteractiveCard(t *testing.T) {
	var tokenCalls atomic.Int32
	var gotAuth, gotReceiveID, gotMsgType string
	var gotCard testCard
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			tokenCalls.Add(1)
			var body map[string]string
			json.NewDecoder(r.Body).Decode(&body)
			if body["app_id"] != "cli_x" || body["app_secret"] != "secret" {
				t.Errorf("unexpected credentials: %v", body)
			}
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "t-1", "expire": 7200})
		case "/open-apis/im/v1/messages":
			if r.URL.Query().Get("receive_id_type") != "email" {
				t.Errorf("receive_id_type = %q", r.URL.Query().Get("receive_id_type"))
			}
			gotAuth = r.Header.Get("Authorization")
			var body struct {
				ReceiveID string `json:"receive_id"`
				MsgType   string `json:"msg_type"`
				Content   string `json:"content"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			gotReceiveID = body.ReceiveID
			gotMsgType = body.MsgType
			gotCard = testCard{}
			if err := json.Unmarshal([]byte(body.Content), &gotCard); err != nil {
				t.Errorf("decode card: %v", err)
			}
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "msg": "success"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New("cli_x", "secret", srv.URL)
	task := &model.Task{ID: "task 1", Name: "同步数据集", Status: model.TaskStatusFailed, LastError: "disk full", OwnerEmail: "alice@example.com"}
	if err := c.NotifyTask(context.Background(), task, "https://dataflux.example.com"); err != nil {
		t.Fatalf("notify: %v", err)
	}
	if gotAuth != "Bearer t-1" {
		t.Errorf("authorization = %q", gotAuth)
	}
	if gotReceiveID != "alice@example.com" {
		t.Errorf("receive_id = %q", gotReceiveID)
	}
	if gotMsgType != "interactive" {
		t.Errorf("msg_type = %q", gotMsgType)
	}
	if gotCard.Header.Template != "red" || gotCard.Header.Title.Content != "数据流动任务失败" {
		t.Errorf("header = %+v", gotCard.Header)
	}
	if n := len(gotCard.Elements); n != 3 {
		t.Fatalf("elements = %d, want fields, failure reason and button", n)
	}
	if got := gotCard.Elements[1].Text.Content; got != "**失败原因**\ndisk full" {
		t.Errorf("failure reason = %q", got)
	}
	if got := gotCard.Elements[2].Actions[0].URL; got != "https://dataflux.example.com/#/task/task%201" {
		t.Errorf("button url = %q", got)
	}

	// A second send inside the token lifetime must reuse the cached token.
	task.Status = model.TaskStatusCompleted
	task.LastError = ""
	if err := c.NotifyTask(context.Background(), task, ""); err != nil {
		t.Fatalf("second notify: %v", err)
	}
	if tokenCalls.Load() != 1 {
		t.Errorf("token endpoint called %d times, want 1", tokenCalls.Load())
	}
}

func TestNotifyTaskReportsAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
			json.NewEncoder(w).Encode(map[string]any{"code": 10014, "msg": "app secret invalid"})
			return
		}
		t.Errorf("message endpoint must not be called")
	}))
	defer srv.Close()

	c := New("cli_x", "bad", srv.URL)
	err := c.NotifyTask(context.Background(), &model.Task{OwnerEmail: "a@b.c"}, "")
	if err == nil {
		t.Fatal("expected an error")
	}
}

func TestNotifyTaskRejectsNonOKHTTPStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		io.WriteString(w, "boom")
	}))
	defer srv.Close()

	c := New("cli_x", "secret", srv.URL)
	if err := c.NotifyTask(context.Background(), &model.Task{OwnerEmail: "a@b.c"}, ""); err == nil {
		t.Fatal("expected an error")
	}
}

func TestTokenRefreshesAfterExpiry(t *testing.T) {
	var tokenCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			tokenCalls.Add(1)
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "t", "expire": 1})
		default:
			json.NewEncoder(w).Encode(map[string]any{"code": 0})
		}
	}))
	defer srv.Close()

	c := New("cli_x", "secret", srv.URL)
	task := &model.Task{OwnerEmail: "a@b.c", Status: model.TaskStatusRunning}
	if err := c.NotifyTask(context.Background(), task, ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)
	if err := c.NotifyTask(context.Background(), task, ""); err != nil {
		t.Fatal(err)
	}
	if tokenCalls.Load() != 2 {
		t.Errorf("token endpoint called %d times, want 2", tokenCalls.Load())
	}
}
