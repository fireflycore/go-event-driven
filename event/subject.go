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
	// 合法租户 ID 禁止以下划线开头或使用 global/_global，从而在语法上与全局保留标记显式隔离。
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
	kind     ScopeKind
	tenantID string
}

// TenantScope 构造租户作用域。tenantID 将在校验阶段接受白名单与保留词检查。
func TenantScope(tenantID string) Scope {
	return Scope{
		kind:     ScopeTenant,
		tenantID: tenantID,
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

// TenantID 返回租户 ID（全局作用域返回空字符串）。
func (s Scope) TenantID() string {
	if s.kind != ScopeTenant {
		return ""
	}
	return s.tenantID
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
		return ValidateTenantID(s.tenantID)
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
	return s.tenantID, nil
}

// SubjectParts 表示固定七槽位 Subject 的结构化组成部分：
// evt.<env>.<provider_app_id>.<domain>.<event_name>.<v1>.<tenant_id_or_global>
type SubjectParts struct {
	Env           string
	ProviderAppID string
	Domain        string
	EventName     string
	MajorVersion  uint32
	Scope         Scope
}

// BuildSubject 校验全部七个槽位并生成确定 NATS Subject。
func BuildSubject(parts SubjectParts) (string, error) {
	if err := ValidateRouteSlot("env", parts.Env); err != nil {
		return "", err
	}
	if err := ValidateRouteSlot("provider_app_id", parts.ProviderAppID); err != nil {
		return "", err
	}
	if err := ValidateRouteSlot("domain", parts.Domain); err != nil {
		return "", err
	}
	if err := ValidateRouteSlot("event_name", parts.EventName); err != nil {
		return "", err
	}
	if parts.MajorVersion == 0 {
		return "", fmt.Errorf("%w: major_version must be >= 1", ErrInvalidSubject)
	}
	scopeToken, err := parts.Scope.SubjectToken()
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%s.%s.%s.%s.%s.v%d.%s",
		SubjectPrefix,
		parts.Env,
		parts.ProviderAppID,
		parts.Domain,
		parts.EventName,
		parts.MajorVersion,
		scopeToken,
	), nil
}

// ParseSubject 解析并严格校验固定七槽位 Subject。
func ParseSubject(raw string) (SubjectParts, error) {
	if raw == "" {
		return SubjectParts{}, fmt.Errorf("%w: empty subject", ErrInvalidSubject)
	}
	if containsForbiddenSubjectChars(raw) {
		return SubjectParts{}, fmt.Errorf("%w: forbidden wildcard or whitespace in %q", ErrInvalidSubject, raw)
	}

	tokens := strings.Split(raw, ".")
	if len(tokens) != 7 {
		return SubjectParts{}, fmt.Errorf("%w: expected 7 slots, got %d in %q", ErrInvalidSubject, len(tokens), raw)
	}
	if tokens[0] != SubjectPrefix {
		return SubjectParts{}, fmt.Errorf("%w: slot 1 must be %q, got %q", ErrInvalidSubject, SubjectPrefix, tokens[0])
	}
	if err := ValidateRouteSlot("env", tokens[1]); err != nil {
		return SubjectParts{}, err
	}
	if err := ValidateRouteSlot("provider_app_id", tokens[2]); err != nil {
		return SubjectParts{}, err
	}
	if err := ValidateRouteSlot("domain", tokens[3]); err != nil {
		return SubjectParts{}, err
	}
	if err := ValidateRouteSlot("event_name", tokens[4]); err != nil {
		return SubjectParts{}, err
	}
	majorVersion, err := parseVersionSlot(tokens[5])
	if err != nil {
		return SubjectParts{}, err
	}

	var scope Scope
	if tokens[6] == GlobalScopeToken {
		scope = GlobalScope()
	} else {
		if err := ValidateTenantID(tokens[6]); err != nil {
			return SubjectParts{}, fmt.Errorf("%w: %v", ErrInvalidSubject, err)
		}
		scope = TenantScope(tokens[6])
	}

	return SubjectParts{
		Env:           tokens[1],
		ProviderAppID: tokens[2],
		Domain:        tokens[3],
		EventName:     tokens[4],
		MajorVersion:  majorVersion,
		Scope:         scope,
	}, nil
}

// ValidateRouteSlot 校验 env / provider_app_id / domain / event_name 槽位。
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

// ValidateTenantID 校验租户 ID 合法性。
// 拒绝空值、点号、通配符、空白、以下划线开头以及保留词 global / _global。
func ValidateTenantID(tenantID string) error {
	if tenantID == "" {
		return fmt.Errorf("%w: empty tenant_id", ErrInvalidTenantID)
	}
	if len(tenantID) > 128 {
		return fmt.Errorf("%w: tenant_id exceeds 128 chars", ErrInvalidTenantID)
	}
	lower := strings.ToLower(tenantID)
	if lower == GlobalScopeToken || lower == "global" {
		return fmt.Errorf("%w: %q is reserved for global scope", ErrInvalidTenantID, tenantID)
	}
	for i := 0; i < len(tenantID); i++ {
		c := tenantID[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 {
			if !isAlphaNum {
				return fmt.Errorf("%w: tenant_id must start with [A-Za-z0-9], got %q", ErrInvalidTenantID, tenantID)
			}
			continue
		}
		if !isAlphaNum && c != '_' && c != '-' {
			return fmt.Errorf("%w: tenant_id contains disallowed character %q in %q", ErrInvalidTenantID, c, tenantID)
		}
	}
	return nil
}

func parseVersionSlot(slot string) (uint32, error) {
	if len(slot) < 2 || slot[0] != 'v' {
		return 0, fmt.Errorf("%w: invalid version slot %q", ErrInvalidSubject, slot)
	}
	digits := slot[1:]
	if digits[0] == '0' {
		return 0, fmt.Errorf("%w: version slot cannot have leading zero %q", ErrInvalidSubject, slot)
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, fmt.Errorf("%w: invalid version slot %q", ErrInvalidSubject, slot)
		}
	}
	v, err := strconv.ParseUint(digits, 10, 32)
	if err != nil || v == 0 {
		return 0, fmt.Errorf("%w: invalid version slot %q", ErrInvalidSubject, slot)
	}
	return uint32(v), nil
}

func containsForbiddenSubjectChars(raw string) bool {
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c == '*' || c == '>' || c <= ' ' || c == 0x7f {
			return true
		}
	}
	return false
}
