// 本文件提供 CLI 调用 HTTP API 的通用辅助函数。
package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// httpClient 是 CLI 使用的 HTTP 客户端（5 秒超时）。
var httpClient = &http.Client{Timeout: 5 * time.Second}

// apiError 是服务端返回的错误体。
type apiError struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
}

// callAPI 发送 JSON 请求并把成功响应解析到 out。
//
// 管理接口通过 X-Admin-Key 认证；失败时解析 {"code","msg"} 并返回错误。
func callAPI(method, baseURL, path, adminKey string, body any, out any) error {
	endpoint := baseURL + path
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, endpoint, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if adminKey != "" {
		req.Header.Set("X-Admin-Key", adminKey)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("请求 %s 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var e apiError
		if err := json.Unmarshal(raw, &e); err == nil && e.Msg != "" {
			return fmt.Errorf("请求失败 code=%d msg=%s", e.Code, e.Msg)
		}
		return fmt.Errorf("请求失败 http=%d body=%s", resp.StatusCode, string(raw))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("解析响应失败: %w", err)
		}
	}
	return nil
}

// escapePath 转义路径参数。
func escapePath(value string) string {
	return url.PathEscape(value)
}
