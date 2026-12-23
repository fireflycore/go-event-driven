// Package dbtext 处理写入 PostgreSQL 文本列的本地诊断信息。
package dbtext

import "strings"

// maxErrorBytes 限制 Outbox 和隔离记录中单条错误摘要的字节数。
const maxErrorBytes = 2048

// ErrorSummary 保留完整的 UTF-8 字符，避免截断的多字节字符或 NUL 使错误记录写入失败。
func ErrorSummary(message string) string {
	prefix := message[:min(len(message), maxErrorBytes)]
	return strings.ReplaceAll(strings.ToValidUTF8(prefix, ""), "\x00", "?")
}
