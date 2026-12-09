package saga

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/fireflycore/go-event-driven/event"
)

// UnknownPolicy 定义步骤在多次查证/重传后仍为 UNKNOWN 时的处置策略。
type UnknownPolicy string

const (
	// UnknownPolicyCompensate 适用于具备参与方本地仲裁的步骤：
	// 触发全局补偿并向该节点发送 COMPENSATE；仅在该节点确认 COMPENSATED/CANCELLED 后才结束补偿，否则进入 MANUAL_REQUIRED。
	UnknownPolicyCompensate UnknownPolicy = "COMPENSATE_VIA_ARBITRATION"

	// UnknownPolicyManual 适用于无参与方仲裁的第三方步骤：
	// 出现不可收口的 UNKNOWN 时直接转入 MANUAL_REQUIRED，不做盲目自动补偿。
	UnknownPolicyManual UnknownPolicy = "MANUAL_REQUIRED"
)

// StepOutput 描述正向步骤（本地或参与方）提交的业务结果与所有权元数据。
type StepOutput struct {
	Ownership       OwnershipResult
	ResourceVersion uint64
	Payload         []byte
	// Rejected 以返回值表达确定业务拒绝；等价于返回 Reject 错误。
	// 后续本地步骤及参与方由受控子作用域隔离嵌套 InTx 状态，初始本地步骤拒绝则回滚整笔发起事务。
	Rejected      bool
	RejectCode    string
	RejectMessage string
}

// Rejected 构造确定业务拒绝返回值，触发 SAVEPOINT 回滚并原子持久化 REJECTED 与失败回传。
func Rejected(code, message string) StepOutput {
	code = strings.TrimSpace(code)
	if code == "" {
		code = "BUSINESS_REJECTED"
	}
	return StepOutput{
		Rejected:      true,
		RejectCode:    code,
		RejectMessage: strings.TrimSpace(message),
	}
}

// InputBuildContext 提供给步骤输入构造器，用于从 Saga 初始输入和已提交前置节点结果组装当前节点载荷。
type InputBuildContext struct {
	SagaID          string
	OperationID     string
	WorkflowName    string
	WorkflowVersion int
	StepName        string
	StepID          string
	Scope           event.Scope
	SagaInput       []byte
	CompletedSteps  map[string]StepState
}

// InputBuilderFunc 根据流程输入和前置节点结果确定性地构造当前节点载荷。
// 若未配置，默认透传 Saga 初始输入。
type InputBuilderFunc func(ctx InputBuildContext) ([]byte, error)

// LocalStepRequest 是编排器调用本地步骤正向执行方法时的输入。
type LocalStepRequest struct {
	SagaID          string
	OperationID     string
	WorkflowName    string
	WorkflowVersion int
	StepName        string
	StepID          string
	Scope           event.Scope
	RequestDigest   string
	Payload         []byte // 规范化后的 JSON 输入；空输入为 null，非 JSON 字节编码为 base64 JSON 字符串。
	CompletedSteps  map[string]StepState
}

// LocalCompensateRequest 是编排器调用本地步骤补偿方法时的输入，携带正向已提交结果与所有权元数据。
type LocalCompensateRequest struct {
	SagaID          string
	OperationID     string
	WorkflowName    string
	WorkflowVersion int
	StepName        string
	StepID          string
	Scope           event.Scope
	RequestDigest   string
	OriginalPayload []byte
	Ownership       OwnershipResult
	ResourceVersion uint64
	ForwardResult   []byte
	Attempt         int
}

// LocalExecuteFunc 在编排器本地事务上下文中执行本地正向步骤。
type LocalExecuteFunc func(txCtx context.Context, req LocalStepRequest) (StepOutput, error)

// LocalCompensateFunc 在编排器本地事务上下文中撤销本地步骤本次操作产生的业务效果。
type LocalCompensateFunc func(txCtx context.Context, req LocalCompensateRequest) error

// StepSpec 描述 DAG 中的一个必要参与节点。
type StepSpec struct {
	// Name 为流程内唯一节点名（例如 "A"、"B"、"C"、"D"）。
	Name string
	// StepID 为参与方仲裁使用的稳定步骤键；为空时默认与 Name 一致。
	StepID string
	// Kind 区分发起方本地步骤（LOCAL）与远端消息参与步骤（REMOTE）；未显式填写时根据 LocalExecute 自动推导。
	Kind StepKind
	// DependsOn 声明全部必要前置节点名；仅当所有前置节点均 APPLIED 时才会触发本节点。
	DependsOn []string

	// 远端参与方绑定字段（StepKindRemote 必填）。
	Participant         string
	ExpectedSourceAppID string // RPC 必填；消息兼容路径仍允许由订阅绑定限制可信来源。
	// Transport 显式选择 MESSAGE 或 RPC；旧远端步骤未填时按兼容规则默认为 MESSAGE。
	Transport StepTransport
	// RPCBinding 为 TransportRPC 使用的逻辑客户端绑定键（在组合根绑定具体 RPCInvoker，不序列化地址/凭据）。
	RPCBinding string
	// CommandEventType / ReplyEventType 仅用于 TransportMessage，RPC 步骤无需且不得填写。
	CommandEventType string
	ReplyEventType   string

	// 超时与重试策略（零值回落到 OrchestratorConfig 默认值）。
	Timeout               time.Duration
	MaxForwardAttempts    int
	MaxCompensateAttempts int
	// ProbeOnlyOnTimeout 为 true 时，正向超时优先发送 PROBE 查证而非重发 FORWARD。
	ProbeOnlyOnTimeout bool
	// UnknownPolicy 决定超限 UNKNOWN 时是经参与方仲裁补偿（默认）还是直接转人工处理。
	UnknownPolicy UnknownPolicy

	// BuildInput 可选：根据 Saga 输入和已提交前置节点结果构造本步骤输入字节。
	BuildInput InputBuilderFunc

	// 本地步骤执行与补偿回调（StepKindLocal 必填）。
	LocalExecute    LocalExecuteFunc
	LocalCompensate LocalCompensateFunc
}

func (s StepSpec) normalized() StepSpec {
	out := s
	out.Name = strings.TrimSpace(out.Name)
	out.StepID = strings.TrimSpace(out.StepID)
	if out.StepID == "" {
		out.StepID = out.Name
	}
	out.Participant = strings.TrimSpace(out.Participant)
	out.ExpectedSourceAppID = strings.TrimSpace(out.ExpectedSourceAppID)
	out.RPCBinding = strings.TrimSpace(out.RPCBinding)
	out.CommandEventType = strings.TrimSpace(out.CommandEventType)
	out.ReplyEventType = strings.TrimSpace(out.ReplyEventType)
	if out.Kind == "" {
		if out.LocalExecute != nil {
			out.Kind = StepKindLocal
		} else {
			out.Kind = StepKindRemote
		}
	}
	if out.Kind == StepKindRemote && out.Transport == "" {
		out.Transport = TransportMessage
	}
	if out.UnknownPolicy == "" {
		out.UnknownPolicy = UnknownPolicyCompensate
	}
	if len(out.DependsOn) > 0 {
		deps := make([]string, len(out.DependsOn))
		for i, dep := range out.DependsOn {
			deps[i] = strings.TrimSpace(dep)
		}
		out.DependsOn = deps
	}
	return out
}

// Workflow 定义一个版本化的消息驱动 Saga 流程 DAG。
type Workflow struct {
	Name               string
	Version            int
	StateSchemaVersion int
	ScopePolicy        event.ScopePolicy
	Steps              []StepSpec
}

type workflowKey struct {
	name    string
	version int
}

type compiledWorkflow struct {
	spec       Workflow
	order      []string
	byName     map[string]StepSpec
	dependents map[string][]string
}

// Validate 校验流程定义完整性、版本、依赖引用及 DAG 无环性。
func (w Workflow) Validate() error {
	_, err := compileWorkflow(w)
	return err
}

func compileWorkflow(w Workflow) (*compiledWorkflow, error) {
	w.Name = strings.TrimSpace(w.Name)
	if w.Name == "" || strings.ContainsAny(w.Name, " \t\r\n") {
		return nil, fmt.Errorf("%w: workflow name is required without whitespace", ErrInvalidWorkflow)
	}
	if w.Version <= 0 {
		return nil, fmt.Errorf("%w: workflow %q version must be > 0", ErrInvalidWorkflow, w.Name)
	}
	if w.StateSchemaVersion == 0 {
		w.StateSchemaVersion = 1
	}
	if w.StateSchemaVersion < 0 {
		return nil, fmt.Errorf("%w: workflow %q state_schema_version must be > 0", ErrInvalidWorkflow, w.Name)
	}
	if w.ScopePolicy == event.ScopePolicyUnspecified {
		w.ScopePolicy = event.ScopePolicyTenantOnly
	}
	switch w.ScopePolicy {
	case event.ScopePolicyTenantOnly, event.ScopePolicyGlobalOnly, event.ScopePolicyAny:
	default:
		return nil, fmt.Errorf("%w: workflow %q has invalid scope_policy", ErrInvalidWorkflow, w.Name)
	}
	if len(w.Steps) == 0 {
		return nil, fmt.Errorf("%w: workflow %q requires at least one step", ErrInvalidWorkflow, w.Name)
	}

	byName := make(map[string]StepSpec, len(w.Steps))
	seenStepID := make(map[string]string, len(w.Steps))
	normalizedSteps := make([]StepSpec, 0, len(w.Steps))

	for _, raw := range w.Steps {
		step := raw.normalized()
		if step.Name == "" || strings.ContainsAny(step.Name, " \t\r\n:") {
			return nil, fmt.Errorf("%w: invalid step name %q", ErrInvalidStep, step.Name)
		}
		if step.StepID == "" || strings.ContainsAny(step.StepID, " \t\r\n") {
			return nil, fmt.Errorf("%w: invalid step_id %q for step %q", ErrInvalidStep, step.StepID, step.Name)
		}
		if _, dup := byName[step.Name]; dup {
			return nil, fmt.Errorf("%w: duplicate step name %q in workflow %q", ErrInvalidStep, step.Name, w.Name)
		}
		if prev, dup := seenStepID[step.StepID]; dup {
			return nil, fmt.Errorf("%w: duplicate step_id %q used by %q and %q", ErrInvalidStep, step.StepID, prev, step.Name)
		}
		seenStepID[step.StepID] = step.Name

		switch step.UnknownPolicy {
		case UnknownPolicyCompensate, UnknownPolicyManual:
		default:
			return nil, fmt.Errorf("%w: step %q has invalid unknown_policy %q", ErrInvalidStep, step.Name, step.UnknownPolicy)
		}
		if step.Timeout < 0 || step.MaxForwardAttempts < 0 || step.MaxCompensateAttempts < 0 {
			return nil, fmt.Errorf("%w: step %q timeout and attempt limits cannot be negative", ErrInvalidStep, step.Name)
		}

		switch step.Kind {
		case StepKindLocal:
			if step.Transport != "" || step.RPCBinding != "" {
				return nil, fmt.Errorf("%w: local step %q must not specify remote transport or rpc_binding", ErrInvalidStep, step.Name)
			}
			if step.LocalExecute == nil {
				return nil, fmt.Errorf("%w: local step %q requires LocalExecute", ErrInvalidStep, step.Name)
			}
			if step.LocalCompensate == nil {
				return nil, fmt.Errorf("%w: local step %q requires LocalCompensate", ErrInvalidStep, step.Name)
			}
		case StepKindRemote:
			if step.Participant == "" {
				return nil, fmt.Errorf("%w: remote step %q requires Participant", ErrInvalidStep, step.Name)
			}
			if err := step.Transport.Validate(); err != nil {
				return nil, fmt.Errorf("%w: step %q: %v", ErrInvalidStep, step.Name, err)
			}
			switch step.Transport {
			case TransportMessage:
				if step.CommandEventType == "" || step.ReplyEventType == "" {
					return nil, fmt.Errorf("%w: remote MESSAGE step %q requires CommandEventType and ReplyEventType", ErrInvalidStep, step.Name)
				}
				if step.RPCBinding != "" {
					return nil, fmt.Errorf("%w: remote MESSAGE step %q must not set RPCBinding", ErrInvalidStep, step.Name)
				}
			case TransportRPC:
				if step.ExpectedSourceAppID == "" {
					return nil, fmt.Errorf("%w: remote RPC step %q requires ExpectedSourceAppID", ErrInvalidStep, step.Name)
				}
				if err := validateRPCBindingName(step.RPCBinding); err != nil {
					return nil, fmt.Errorf("%w: remote RPC step %q: %v", ErrInvalidStep, step.Name, err)
				}
				if step.CommandEventType != "" || step.ReplyEventType != "" {
					return nil, fmt.Errorf("%w: remote RPC step %q must not set CommandEventType or ReplyEventType", ErrInvalidStep, step.Name)
				}
			}
			if step.ExpectedSourceAppID != "" {
				if err := event.ValidateRouteSlot("expected_source_app_id", step.ExpectedSourceAppID); err != nil {
					return nil, fmt.Errorf("%w: step %q: %v", ErrInvalidStep, step.Name, err)
				}
			}
		default:
			return nil, fmt.Errorf("%w: step %q has unsupported kind %q", ErrInvalidStep, step.Name, step.Kind)
		}

		byName[step.Name] = step
		normalizedSteps = append(normalizedSteps, step)
	}

	// 校验前置依赖并构建反向依赖邻接表 + 拓扑序（检测环）。
	inDegree := make(map[string]int, len(normalizedSteps))
	dependents := make(map[string][]string, len(normalizedSteps))
	for _, step := range normalizedSteps {
		inDegree[step.Name] = 0
	}
	for _, step := range normalizedSteps {
		seenDep := make(map[string]struct{}, len(step.DependsOn))
		for _, dep := range step.DependsOn {
			if dep == step.Name {
				return nil, fmt.Errorf("%w: step %q cannot depend on itself", ErrCyclicWorkflow, step.Name)
			}
			if _, ok := byName[dep]; !ok {
				return nil, fmt.Errorf("%w: step %q depends on unknown step %q", ErrInvalidWorkflow, step.Name, dep)
			}
			if _, dup := seenDep[dep]; dup {
				return nil, fmt.Errorf("%w: step %q lists duplicate dependency %q", ErrInvalidWorkflow, step.Name, dep)
			}
			seenDep[dep] = struct{}{}
			inDegree[step.Name]++
			dependents[dep] = append(dependents[dep], step.Name)
		}
	}

	var queue []string
	for _, step := range normalizedSteps {
		if inDegree[step.Name] == 0 {
			queue = append(queue, step.Name)
		}
	}
	order := make([]string, 0, len(normalizedSteps))
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		order = append(order, curr)
		nextList := append([]string(nil), dependents[curr]...)
		sort.Strings(nextList)
		for _, next := range nextList {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if len(order) != len(normalizedSteps) {
		return nil, fmt.Errorf("%w: workflow %q v%d has cyclic dependencies", ErrCyclicWorkflow, w.Name, w.Version)
	}

	w.Steps = make([]StepSpec, 0, len(order))
	for _, name := range order {
		w.Steps = append(w.Steps, byName[name])
	}

	return &compiledWorkflow{
		spec:       w,
		order:      order,
		byName:     byName,
		dependents: dependents,
	}, nil
}

func (cw *compiledWorkflow) allowsScope(scope event.Scope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	switch cw.spec.ScopePolicy {
	case event.ScopePolicyTenantOnly:
		if scope.IsGlobal() {
			return fmt.Errorf("%w: workflow %q forbids global scope", event.ErrScopeRequired, cw.spec.Name)
		}
	case event.ScopePolicyGlobalOnly:
		if !scope.IsGlobal() {
			return fmt.Errorf("%w: workflow %q requires global scope", event.ErrScopeRequired, cw.spec.Name)
		}
	case event.ScopePolicyAny:
		return nil
	}
	return nil
}
