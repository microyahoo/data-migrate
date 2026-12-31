// Package feishu sends task notifications through a Feishu custom app.
//
// Messages are addressed by the recipient's email (receive_id_type=email), so
// the creator's IAM email must be the address of their Feishu account. The
// tenant access token is cached until shortly before it expires.
package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
)

const (
	defaultBaseURL = "https://open.feishu.cn"
	httpTimeout    = 5 * time.Second
	maxBodyBytes   = 1 << 20
	// Refresh the token this long before Feishu says it expires, so a request
	// never races the expiry.
	tokenExpiryMargin = 2 * time.Minute
)

// Client talks to the Feishu open platform on behalf of one custom app.
type Client struct {
	appID     string
	appSecret string
	baseURL   string
	http      *http.Client

	mu        sync.Mutex
	token     string
	tokenUtil time.Time
}

// New returns a client for the given app. baseURL may be empty, in which case
// the public Feishu host is used.
func New(appID, appSecret, baseURL string) *Client {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = defaultBaseURL
	}
	return &Client{
		appID:     appID,
		appSecret: appSecret,
		baseURL:   strings.TrimRight(baseURL, "/"),
		http:      &http.Client{Timeout: httpTimeout},
	}
}

// NotifyTask sends the creator an interactive card about a task status
// transition. task.OwnerEmail must be set; the link button is omitted when
// publicURL is empty.
func (c *Client) NotifyTask(ctx context.Context, task *model.Task, publicURL string) error {
	token, err := c.tenantAccessToken(ctx)
	if err != nil {
		return err
	}
	card, err := json.Marshal(taskCard(task, publicURL))
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]string{
		"receive_id": task.OwnerEmail,
		"msg_type":   "interactive",
		"content":    string(card),
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/open-apis/im/v1/messages?receive_id_type=email", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	return c.do(req, nil)
}

// taskCard builds a card 1.0 message: a coloured header with the status, the
// task basics as two-column fields, run totals once completed, the failure
// reason when failed, and a button linking to the task page.
func taskCard(task *model.Task, publicURL string) map[string]any {
	fields := []map[string]any{
		cardField("任务名称", task.Name),
		cardField("状态", statusText(task.Status)),
		cardField("源端", task.SourceFS),
	}
	if task.DestinationFS != "" {
		fields = append(fields, cardField("目标端", task.DestinationFS))
	}
	fields = append(fields, creatorField(task))
	if task.Status == model.TaskStatusCompleted {
		fields = append(fields,
			cardField("总文件数", formatCount(task.FilesDone)),
			cardField("总容量", formatBytes(task.BytesDone)),
			cardField("平均速度", formatSpeed(task.AvgSpeed)),
		)
	}
	elements := []map[string]any{{"tag": "div", "fields": fields}}
	if task.Status == model.TaskStatusFailed && task.LastError != "" {
		elements = append(elements, map[string]any{
			"tag":  "div",
			"text": larkMD("**失败原因**\n" + escapeMD(task.LastError)),
		})
	}
	if publicURL != "" {
		elements = append(elements, map[string]any{
			"tag": "action",
			"actions": []map[string]any{{
				"tag":  "button",
				"text": map[string]string{"tag": "plain_text", "content": "查看任务"},
				"type": "primary",
				"url":  observability.TaskMetricURL(publicURL, task.ID),
			}},
		})
	}
	return map[string]any{
		"config": map[string]any{"wide_screen_mode": true},
		"header": map[string]any{
			"template": headerTemplate(task.Status),
			"title":    map[string]string{"tag": "plain_text", "content": "数据流动任务" + statusText(task.Status)},
		},
		"elements": elements,
	}
}

func cardField(label, value string) map[string]any {
	if value == "" {
		value = "—"
	}
	return map[string]any{
		"is_short": true,
		"text":     larkMD("**" + label + "**\n" + escapeMD(value)),
	}
}

func larkMD(content string) map[string]string {
	return map[string]string{"tag": "lark_md", "content": content}
}

// mdEscaper neutralises lark_md syntax in user-supplied values such as task
// names and error messages, so they render literally.
var mdEscaper = strings.NewReplacer(
	"&", "&amp;", "<", "&lt;", ">", "&gt;",
	"*", "&#42;", "~", "&#126;", "_", "&#95;", "`", "&#96;",
	"[", "&#91;", "]", "&#93;", "(", "&#40;", ")", "&#41;",
)

func escapeMD(s string) string { return mdEscaper.Replace(s) }

// creatorField @-mentions the creator by email so Feishu renders their real
// account name; it falls back to the stored name when the email cannot be
// embedded safely in the tag.
func creatorField(task *model.Task) map[string]any {
	email := strings.TrimSpace(task.OwnerEmail)
	if email == "" || strings.ContainsAny(email, "<>\"' \t\r\n") {
		return cardField("创建人", creator(task))
	}
	return map[string]any{
		"is_short": true,
		"text":     larkMD("**创建人**\n<at email=" + email + "></at>"),
	}
}

func creator(task *model.Task) string {
	for _, v := range []string{task.OwnerDisplayName, task.Owner, task.OwnerEmail} {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func headerTemplate(status model.TaskStatus) string {
	switch status {
	case model.TaskStatusRunning:
		return "blue"
	case model.TaskStatusCompleted:
		return "green"
	case model.TaskStatusFailed:
		return "red"
	default:
		return "grey"
	}
}

// formatCount, formatBytes and formatSpeed mirror fmtCount, fmtBytes and
// fmtSpeed in web/src/lib/format.ts so the card matches the UI.
func formatCount(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var b strings.Builder
	for i, r := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(r)
	}
	if neg {
		return "-" + b.String()
	}
	return b.String()
}

func formatBytes(n int64) string {
	v := float64(n)
	switch {
	case n <= 0:
		return "—"
	case v < 1<<10:
		return fmt.Sprintf("%d B", n)
	case v < 1<<20:
		return fmt.Sprintf("%.1f KiB", v/(1<<10))
	case v < 1<<30:
		return fmt.Sprintf("%.1f MiB", v/(1<<20))
	case v < 1<<40:
		return fmt.Sprintf("%.2f GiB", v/(1<<30))
	case v < 1<<50:
		return fmt.Sprintf("%.2f TiB", v/(1<<40))
	default:
		return fmt.Sprintf("%.2f PiB", v/(1<<50))
	}
}

func formatSpeed(bps float64) string {
	switch {
	case bps < 1:
		return "—"
	case bps < 1<<10:
		return fmt.Sprintf("%.0f B/s", bps)
	case bps < 1<<20:
		return fmt.Sprintf("%.1f KiB/s", bps/(1<<10))
	case bps < 1<<30:
		return fmt.Sprintf("%.1f MiB/s", bps/(1<<20))
	case bps < 1<<40:
		return fmt.Sprintf("%.2f GiB/s", bps/(1<<30))
	default:
		return fmt.Sprintf("%.2f TiB/s", bps/(1<<40))
	}
}

func statusText(status model.TaskStatus) string {
	switch status {
	case model.TaskStatusRunning:
		return "开始运行"
	case model.TaskStatusCompleted:
		return "已完成"
	case model.TaskStatusFailed:
		return "失败"
	case model.TaskStatusCanceled:
		return "已取消"
	default:
		return "状态变更为 " + string(status)
	}
}

// tenantAccessToken returns a cached token, refreshing it when it is close to
// expiry. The refresh happens under the lock so concurrent sends share one
// token request.
func (c *Client) tenantAccessToken(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && time.Now().Before(c.tokenUtil) {
		return c.token, nil
	}
	body, _ := json.Marshal(map[string]string{"app_id": c.appID, "app_secret": c.appSecret})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/open-apis/auth/v3/tenant_access_token/internal", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	var resp struct {
		Token  string `json:"tenant_access_token"`
		Expire int    `json:"expire"`
		Code   int    `json:"code"`
		Msg    string `json:"msg"`
	}
	if err := c.do(req, &resp); err != nil {
		return "", err
	}
	if resp.Code != 0 {
		return "", fmt.Errorf("feishu token request failed: code %d: %s", resp.Code, resp.Msg)
	}
	if resp.Token == "" {
		return "", fmt.Errorf("feishu token request returned an empty token")
	}
	c.token = resp.Token
	ttl := time.Duration(resp.Expire) * time.Second
	if ttl > tokenExpiryMargin {
		ttl -= tokenExpiryMargin
	}
	c.tokenUtil = time.Now().Add(ttl)
	return c.token, nil
}

// apiResponse is the envelope shared by Feishu open platform endpoints.
type apiResponse struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
}

// do executes req and, when dest is non-nil, decodes the body into it. A
// non-zero Feishu error code is returned as an error.
func (c *Client) do(req *http.Request, dest any) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("feishu request %s: %w", req.URL.Path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return fmt.Errorf("feishu response read: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("feishu request %s: HTTP %d: %s", req.URL.Path, resp.StatusCode, truncate(raw))
	}
	if dest == nil {
		var envelope apiResponse
		if err := json.Unmarshal(raw, &envelope); err != nil {
			return fmt.Errorf("feishu response decode: %w", err)
		}
		if envelope.Code != 0 {
			return fmt.Errorf("feishu request %s failed: code %d: %s", req.URL.Path, envelope.Code, envelope.Msg)
		}
		return nil
	}
	if err := json.Unmarshal(raw, dest); err != nil {
		return fmt.Errorf("feishu response decode: %w", err)
	}
	return nil
}

func truncate(b []byte) string {
	if len(b) > 512 {
		b = b[:512]
	}
	return string(b)
}
