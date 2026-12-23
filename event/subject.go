package event

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	// SubjectPrefix 为固定七槽位 Subject 的第一槽位常量。
	SubjectPrefix = "evt"

	// GlobalScopeToken 为全局事实在 Subject 第七槽位使用的保留标记。
	// 合法租户 Id 禁止以下划线开头或使用 global/_global，从而在语法上与全局保留标记显式隔离。
	GlobalScopeToken = "_global"
)

// ScopeKind 表示事件事实归属作用域类型。
type ScopeKind uint8

const (
	// ScopeUnspecified 表示未显式声明作用域；构建事件时必须直接拒绝，严禁静默降级为 global。
	ScopeUnspecified ScopeKind = iota
	// ScopeTenant 表示租户作用域事实，必须携带合法 tenant_id。
	ScopeTenant
	// ScopeGlobal 表示全局作用域事实，必须由调用方显式声明。
	ScopeGlobal
)

// Scope 表示显式声明的事件事实作用域。
type Scope struct {
	// kind 区分显式的全局和租户作用域，零值表示未指定。
	kind ScopeKind
	// tenantId 只在租户作用域内参与主题路由。
	tenantId string
}

// TenantScope 构造租户作用域。tenantId 将在校验阶段接受白名单与保留词检查。
func TenantScope(tenantId string) Scope {
	return Scope{
		kind:     ScopeTenant,
		tenantId: tenantId,
	}
}

// GlobalScope 显式构造全局事实作用域。
func GlobalScope() Scope {
	return Scope{
		kind: ScopeGlobal,
	}
}

// Kind 返回作用域类型。
func (s Scope) Kind() ScopeKind { return s.kind }

// TenantId 返回租户 Id（全局作用域返回空字符串）。
func (s Scope) TenantId() string {
	if s.kind != ScopeTenant {
		return ""
	}
	return s.tenantId
}

// IsGlobal 返回是否为显式全局作用域。
func (s Scope) IsGlobal() bool { return s.kind == ScopeGlobal }

// Validate 校验作用域已显式声明且租户标识合法。
func (s Scope) Validate() error {
	switch s.kind {
	case ScopeUnspecified:
		return ErrScopeRequired
	case ScopeGlobal:
		return nil
	case ScopeTenant:
		return ValidateTenantId(s.tenantId)
	default:
		return fmt.Errorf("%w: unknown scope kind %d", ErrScopeRequired, s.kind)
	}
}

// SubjectToken 返回写入 Subject 第七槽位的确定 token。
func (s Scope) SubjectToken() (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	if s.kind == ScopeGlobal {
		return GlobalScopeToken, nil
	}
	return s.tenantId, nil
}

// SubjectParts 对应 evt.<env>.<product>.<service>.v<major>.<event>.<tenant_id_or_global>。
type SubjectParts struct {
	// Env 为部署环境，限定投递和订阅的范围。
	Env string
	// EventType 为完整的产品、服务、主版本和事件名，例如 lhdht.app.v1.authorization_changed。
	EventType string
	// Scope 指定租户或全局作用域，生成主题的最后一段。
	Scope Scope
}

// parseEventType 统一校验发布声明与入站主题，并返回载荷版本。
func parseEventType(eventType string) (string, error) {
	parts := strings.Split(eventType, ".")
	if len(parts) != 4 {
		return "", fmt.Errorf("%w: expected product.service.vN.event, got %q", ErrInvalidSubject, eventType)
	}
	for i, name := range []string{"product", "service", "version", "event_name"} {
		if err := ValidateRouteSlot(name, parts[i]); err != nil {
			return "", err
		}
	}
	version := parts[2]
	if len(version) < 2 || version[0] != 'v' || version[1] == '0' {
		return "", fmt.Errorf("%w: expected a positive version without leading zeros, got %q", ErrInvalidSubject, version)
	}
	if _, err := strconv.ParseUint(version[1:], 10, 32); err != nil {
		return "", fmt.Errorf("%w: invalid version %q", ErrInvalidSubject, version)
	}
	return version, nil
}

// BuildSubject 以完整事件契约路由，发布实例身份仅随信封传递。
func BuildSubject(parts SubjectParts) (string, error) {
	subject, _, err := buildSubject(parts)
	return subject, err
}

func buildSubject(parts SubjectParts) (subject, version string, err error) {
	if err := ValidateRouteSlot("env", parts.Env); err != nil {
		return "", "", err
	}
	version, err = parseEventType(parts.EventType)
	if err != nil {
		return "", "", err
	}
	scope, err := parts.Scope.SubjectToken()
	if err != nil {
		return "", "", err
	}
	return SubjectPrefix + "." + parts.Env + "." + parts.EventType + "." + scope, version, nil
}

// ParseSubject 校验主题并提取与注册表直接匹配的事件类型。
func ParseSubject(raw string) (SubjectParts, error) {
	tokens := strings.Split(raw, ".")
	if len(tokens) != 7 || tokens[0] != SubjectPrefix {
		return SubjectParts{}, fmt.Errorf("%w: invalid event subject %q", ErrInvalidSubject, raw)
	}
	if err := ValidateRouteSlot("env", tokens[1]); err != nil {
		return SubjectParts{}, err
	}
	eventType := strings.Join(tokens[2:6], ".")
	if _, err := parseEventType(eventType); err != nil {
		return SubjectParts{}, err
	}
	scope := GlobalScope()
	if tokens[6] != GlobalScopeToken {
		scope = TenantScope(tokens[6])
		if err := scope.Validate(); err != nil {
			return SubjectParts{}, fmt.Errorf("%w: %v", ErrInvalidSubject, err)
		}
	}
	return SubjectParts{Env: tokens[1], EventType: eventType, Scope: scope}, nil
}

// ValidateRouteSlot 校验环境、身份与契约槽位。
// 仅允许小写字母或数字开头，后续仅允许小写字母、数字、下划线和短横线，长度 1~64。
func ValidateRouteSlot(slotName, value string) error {
	if value == "" {
		return fmt.Errorf("%w: %s is required", ErrInvalidSubject, slotName)
	}
	if len(value) > 64 {
		return fmt.Errorf("%w: %s exceeds 64 chars", ErrInvalidSubject, slotName)
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isLower && !isDigit {
				return fmt.Errorf("%w: %s must start with [a-z0-9], got %q", ErrInvalidSubject, slotName, value)
			}
			continue
		}
		if !isLower && !isDigit && c != '_' && c != '-' {
			return fmt.Errorf("%w: %s contains disallowed character %q in %q", ErrInvalidSubject, slotName, c, value)
		}
	}
	return nil
}

// ValidateTenantId 校验租户 Id 合法性。
// 拒绝空值、点号、通配符、空白、以下划线开头以及保留词 global / _global。
func ValidateTenantId(tenantId string) error {
	if tenantId == "" {
		return fmt.Errorf("%w: empty tenant_id", ErrInvalidTenantId)
	}
	if len(tenantId) > 128 {
		return fmt.Errorf("%w: tenant_id exceeds 128 chars", ErrInvalidTenantId)
	}
	lower := strings.ToLower(tenantId)
	if lower == GlobalScopeToken || lower == "global" {
		return fmt.Errorf("%w: %q is reserved for global scope", ErrInvalidTenantId, tenantId)
	}
	for i := 0; i < len(tenantId); i++ {
		c := tenantId[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 {
			if !isAlphaNum {
				return fmt.Errorf("%w: tenant_id must start with [A-Za-z0-9], got %q", ErrInvalidTenantId, tenantId)
			}
			continue
		}
		if !isAlphaNum && c != '_' && c != '-' {
			return fmt.Errorf("%w: tenant_id contains disallowed character %q in %q", ErrInvalidTenantId, c, tenantId)
		}
	}
	return nil
}
