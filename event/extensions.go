package event

import (
	"fmt"
	"strings"
)

const (
	defaultMaxExtensionCount = 16
	defaultMaxExtensionValue = 256
)

// forbiddenExtensionKeys 永远拒绝被复制进持久 Envelope 的在线鉴权头。
var forbiddenExtensionKeys = map[string]struct{}{
	"authorization":            {},
	"proxy-authorization":      {},
	"cookie":                   {},
	"set-cookie":               {},
	"x-api-key":                {},
	"x-firefly-authz-sign":     {},
	"x-firefly-user-authority": {},
	"x-firefly-session":        {},
}

// forbiddenExtensionSubstrings 防止变体命名的在线凭证、短期签名或密钥泄漏到持久化事件。
var forbiddenExtensionSubstrings = []string{
	"token",
	"secret",
	"password",
	"passwd",
	"private_key",
	"private-key",
	"authz-sign",
	"authz_sign",
	"credential",
	"session",
	"signature",
	"bearer",
	"jwt",
}

// ExtensionPolicy 定义扩展元数据的严格白名单与敏感词硬拦截策略。
// 默认零值策略不放行任何扩展键（必须显式配置白名单）。
type ExtensionPolicy struct {
	allowedKeys map[string]struct{}
	maxCount    int
	maxValueLen int
}

// NewExtensionPolicy 构造基于显式白名单的扩展元数据校验策略。
// 若白名单中包含非法键名或敏感键名，将直接返回错误。
func NewExtensionPolicy(allowedKeys ...string) (*ExtensionPolicy, error) {
	allowed := make(map[string]struct{}, len(allowedKeys))
	for _, rawKey := range allowedKeys {
		if err := validateExtensionKeyFormat(rawKey); err != nil {
			return nil, err
		}
		if err := rejectSensitiveExtensionKey(rawKey); err != nil {
			return nil, err
		}
		allowed[rawKey] = struct{}{}
	}
	return &ExtensionPolicy{
		allowedKeys: allowed,
		maxCount:    defaultMaxExtensionCount,
		maxValueLen: defaultMaxExtensionValue,
	}, nil
}

// SanitizeAndValidate 校验扩展键值对是否满足白名单、安全黑名单与长度约束，并返回防御性拷贝。
func (p *ExtensionPolicy) SanitizeAndValidate(in map[string]string) (map[string]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	maxCount := defaultMaxExtensionCount
	maxValueLen := defaultMaxExtensionValue
	var allowed map[string]struct{}
	if p != nil {
		allowed = p.allowedKeys
		if p.maxCount > 0 {
			maxCount = p.maxCount
		}
		if p.maxValueLen > 0 {
			maxValueLen = p.maxValueLen
		}
	}
	if len(in) > maxCount {
		return nil, fmt.Errorf("%w: extension count %d exceeds max %d", ErrInvalidExtension, len(in), maxCount)
	}

	out := make(map[string]string, len(in))
	for k, v := range in {
		if err := validateExtensionKeyFormat(k); err != nil {
			return nil, err
		}
		if err := rejectSensitiveExtensionKey(k); err != nil {
			return nil, err
		}
		if _, ok := allowed[k]; !ok {
			return nil, fmt.Errorf("%w: %q", ErrExtensionNotAllowed, k)
		}
		if err := validateExtensionValue(k, v, maxValueLen); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, nil
}

// ValidateEnvelopeExtensions 对已存在或反序列化得到的 Envelope 扩展字段执行基础格式与敏感头硬拦截检查。
func ValidateEnvelopeExtensions(in map[string]string) error {
	if len(in) == 0 {
		return nil
	}
	if len(in) > defaultMaxExtensionCount {
		return fmt.Errorf("%w: extension count %d exceeds max %d", ErrInvalidExtension, len(in), defaultMaxExtensionCount)
	}
	for k, v := range in {
		if err := validateExtensionKeyFormat(k); err != nil {
			return err
		}
		if err := rejectSensitiveExtensionKey(k); err != nil {
			return err
		}
		if err := validateExtensionValue(k, v, defaultMaxExtensionValue); err != nil {
			return err
		}
	}
	return nil
}

func validateExtensionKeyFormat(key string) error {
	if key == "" || len(key) > 64 {
		return fmt.Errorf("%w: key %q length must be 1..64", ErrInvalidExtension, key)
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isLower && !isDigit {
				return fmt.Errorf("%w: key %q must start with [a-z0-9]", ErrInvalidExtension, key)
			}
			continue
		}
		if !isLower && !isDigit && c != '_' && c != '-' && c != '.' {
			return fmt.Errorf("%w: key %q contains disallowed char %q", ErrInvalidExtension, key, c)
		}
	}
	return nil
}

func rejectSensitiveExtensionKey(key string) error {
	lower := strings.ToLower(key)
	if _, forbidden := forbiddenExtensionKeys[lower]; forbidden {
		return fmt.Errorf("%w: %q", ErrSensitiveExtensionRejected, key)
	}
	for _, sub := range forbiddenExtensionSubstrings {
		if strings.Contains(lower, sub) {
			return fmt.Errorf("%w: %q matches protected keyword %q", ErrSensitiveExtensionRejected, key, sub)
		}
	}
	return nil
}

func validateExtensionValue(key, value string, maxLen int) error {
	if len(value) > maxLen {
		return fmt.Errorf("%w: extension %q value exceeds %d bytes", ErrInvalidExtension, key, maxLen)
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 || value[i] == 0x7f {
			return fmt.Errorf("%w: extension %q value contains control char", ErrInvalidExtension, key)
		}
	}
	return nil
}
