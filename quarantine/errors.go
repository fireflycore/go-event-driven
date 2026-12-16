package quarantine

import "errors"

var (
	// ErrNilSQLDB 表示缺少核销失败记录所需的业务事务句柄。
	ErrNilSQLDB = errors.New("quarantine: nil database")

	// ErrInvalidInput 表示隔离记录、失败预算或受控恢复命令参数不合法。
	ErrInvalidInput = errors.New("quarantine: invalid input")

	// ErrNotFound 表示未找到目标隔离记录。
	ErrNotFound = errors.New("quarantine: record not found")

	// ErrPayloadDigestMismatch 表示相同 (consumer_scope, recovery_key) 携带了不同载荷摘要，拒绝静默覆盖。
	ErrPayloadDigestMismatch = errors.New("quarantine: payload digest mismatch for existing recovery_key")

	// ErrCommandConflict 表示幂等键对应的命令参数不一致，或写回时命令与隔离记录不匹配。
	ErrCommandConflict = errors.New("quarantine: conflicting command_idempotency_key reuse")

	// ErrCommandCASConflict 表示受控恢复命令的预期状态或 claim_token 与当前记录不匹配。
	ErrCommandCASConflict = errors.New("quarantine: command CAS precondition failed")

	// ErrNilStore 表示创建 Worker 时未提供有效的恢复存储接口。
	ErrNilStore = errors.New("quarantine: nil recovery store")

	// ErrNilReplayer 表示创建 Worker 时未提供重驱执行器。
	ErrNilReplayer = errors.New("quarantine: nil replayer")

	// ErrInvalidConfig 表示 Worker 配置非法（例如重驱超时不小于租约时长）。
	ErrInvalidConfig = errors.New("quarantine: invalid worker config")
)
