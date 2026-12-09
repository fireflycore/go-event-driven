//go:build integration

package adapter_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/adapter"
	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/migrations"
	"github.com/fireflycore/go-event-driven/natsjs"
	"github.com/fireflycore/go-event-driven/outbox"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/go-micro/app"
	"github.com/fireflycore/go-micro/service"
	"github.com/fireflycore/gormx/tx"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type adapterTestPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPool *x509.CertPool
}

func newAdapterTestPKI(t *testing.T) *adapterTestPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "firefly-adapter-rpc-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return &adapterTestPKI{caCert: caCert, caKey: caKey, caPool: pool}
}

func (p *adapterTestPKI) issue(t *testing.T, cn string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der, p.caCert.Raw},
		PrivateKey:  key,
		Leaf:        leaf,
	}
}

type adapterRPCWireReq struct {
	Command saga.CommandMessage `json:"command"`
}

type adapterRPCWireResp struct {
	Reply *saga.ReplyMessage `json:"reply,omitempty"`
	Error string             `json:"error,omitempty"`
}

func startServiceContextRPCSagaServer(
	t *testing.T,
	pki *adapterTestPKI,
	serviceAppID string,
	participant *saga.Participant,
	beforeHandle func(ctx context.Context, cmd saga.CommandMessage),
) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/rpc", func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "missing client cert", http.StatusUnauthorized)
			return
		}
		callerAppID := r.TLS.PeerCertificates[0].Subject.CommonName
		var req adapterRPCWireReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if beforeHandle != nil {
			beforeHandle(r.Context(), req.Command)
		}
		// 通过 go-micro service.Context 注入经传输层认证的调用方身份与本服务标识。
		sc := &service.Context{
			ServiceAppId: serviceAppID,
			InvokeAppId:  callerAppID,
		}
		if req.Command.TenantID != "" {
			sc.UserContext = &service.UserContext{TenantId: req.Command.TenantID}
		}
		svcCtx := service.WithContext(r.Context(), sc)
		reply, err := adapter.HandleRPCParticipantFromServiceContext(svcCtx, participant, serviceAppID, req.Command)
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(adapterRPCWireResp{Error: err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(adapterRPCWireResp{Reply: &reply})
	})

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pki.issue(t, serviceAppID)},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.caPool,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	})
	return "https://" + ln.Addr().String() + "/rpc"
}

func newAdapterMTLSInvoker(t *testing.T, pki *adapterTestPKI, clientAppID, endpoint string) saga.RPCInvoker {
	t.Helper()
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{pki.issue(t, clientAppID)},
			RootCAs:      pki.caPool,
		},
	}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: tr}

	base := saga.RPCInvokerFunc(func(ctx context.Context, inv saga.Invocation) (saga.InvocationResult, error) {
		raw, err := json.Marshal(adapterRPCWireReq{Command: inv.Command})
		if err != nil {
			return saga.InvocationResult{}, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
		if err != nil {
			return saga.InvocationResult{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := hc.Do(req)
		if err != nil {
			return saga.InvocationResult{}, err
		}
		defer resp.Body.Close()

		var wire adapterRPCWireResp
		if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
			return saga.InvocationResult{}, err
		}
		if resp.StatusCode >= 400 || wire.Reply == nil {
			return saga.InvocationResult{}, fmt.Errorf("rpc error status=%d: %s", resp.StatusCode, wire.Error)
		}
		peerCN := ""
		if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
			peerCN = resp.TLS.PeerCertificates[0].Subject.CommonName
		}
		return saga.InvocationResult{
			VerifiedPeerAppID: peerCN,
			Reply:             *wire.Reply,
		}, nil
	})
	wrapped, err := adapter.WrapRPCInvoker(base)
	if err != nil {
		t.Fatal(err)
	}
	return wrapped
}

func runApplicationAsync(t *testing.T, application *adapter.Application) (stop func()) {
	t.Helper()
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- application.Run(runCtx)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !application.Ready() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("application did not become ready in time: %+v", application.Status())
		}
		time.Sleep(20 * time.Millisecond)
	}
	var once sync.Once
	stopFn := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("application Run returned error on stop: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("application Run did not stop in time")
			}
		})
	}
	t.Cleanup(stopFn)
	return stopFn
}

// TestApplicationPureRPCIndependentOfNATSAndServiceContextBridge 验证：
// 1. 纯 RPC Application（Enabled=false, Transactions.Enabled=true，无 URL/CertDir/Outbox）绝不触发 NATS 连接；
// 2. 参与方经 HandleRPCParticipantFromServiceContext + 真实 mTLS 独立运行并提交本地事务后返回；
// 3. 前台 Wait 取消不中断后台完成，可通过 GetByOperationID 查回终态；
// 4. 在途 RPC 期间 Stop 后重启新 Application 实例自动恢复且参与方只执行一次。
func TestApplicationPureRPCIndependentOfNATSAndServiceContextBridge(t *testing.T) {
	// 注入严格探针：任何尝试连接 NATS 的调用都会立即让测试失败。
	adapter.SetNATSConnectForTest(t, func(natsjs.ClientConfig) (*nats.Conn, jetstream.JetStream, error) {
		t.Fatalf("pure RPC Application MUST NOT connect to NATS")
		return nil, nil, errors.New("nats forbidden in pure rpc test")
	})

	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	dbOrch, sqlOrch, _ := openBridgeTestSchema(t, pgPrimary)
	dbPart, sqlPart, _ := openBridgeTestSchema(t, pgSecondary)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := migrations.Apply(ctx, sqlOrch); err != nil {
		t.Fatal(err)
	}
	if _, err := migrations.Apply(ctx, sqlPart); err != nil {
		t.Fatal(err)
	}
	for _, sdb := range []*tx.Manager{} {
		_ = sdb
	}
	if _, err := sqlOrch.ExecContext(ctx, `CREATE TABLE pure_rpc_orders (op_id text PRIMARY KEY, state text NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlPart.ExecContext(ctx, `CREATE TABLE pure_rpc_stock (op_id text PRIMARY KEY, state text NOT NULL)`); err != nil {
		t.Fatal(err)
	}

	mgrOrch, err := tx.NewManager(dbOrch)
	if err != nil {
		t.Fatal(err)
	}
	mgrPart, err := tx.NewManager(dbPart)
	if err != nil {
		t.Fatal(err)
	}

	const (
		orchAppID  = "order_rpc_app"
		partAppID  = "stock_rpc_app"
		partScope  = "stock.rpc_participant"
		rpcBinding = "rpc.stock.reserve"
		wfName     = "order.reserve_pure_rpc"
	)

	var partExecByOp sync.Map
	recordPartExec := func(opID string) int32 {
		v, _ := partExecByOp.LoadOrStore(opID, &atomic.Int32{})
		return v.(*atomic.Int32).Add(1)
	}
	getPartExec := func(opID string) int32 {
		if v, ok := partExecByOp.Load(opID); ok {
			return v.(*atomic.Int32).Load()
		}
		return 0
	}

	// 1. 构造纯 RPC 参与方 Application（不提供 NATS 配置）
	partCatalog, err := adapter.NewCatalog(
		adapter.RegisterRPCParticipant(partScope, saga.RPCParticipantStep{
			WorkflowName:    wfName,
			WorkflowVersion: 1,
			StepName:        "reserve_stock",
			Participant:     partAppID,
			AllowedCallers:  []string{orchAppID},
			Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
				recordPartExec(req.OperationID)
				txDB, err := mgrPart.TxDB(txCtx)
				if err != nil {
					return saga.StepOutput{}, err
				}
				if err := txDB.Exec(`INSERT INTO pure_rpc_stock(op_id, state) VALUES (?, 'RESERVED')`, req.OperationID).Error; err != nil {
					return saga.StepOutput{}, err
				}
				return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
			},
			Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
				txDB, err := mgrPart.TxDB(txCtx)
				if err != nil {
					return err
				}
				return txDB.Exec(`DELETE FROM pure_rpc_stock WHERE op_id = ?`, req.OperationID).Error
			},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	partApp, err := adapter.NewApplication(adapter.ApplicationConfig{
		Enabled:      false,
		Transactions: &adapter.TransactionConfig{Enabled: true},
	}, &app.Config{Id: partAppID, Env: "it_rpc"}, mgrPart, partCatalog, nil)
	if err != nil {
		t.Fatalf("new pure RPC participant application: %v", err)
	}
	stopPart := runApplicationAsync(t, partApp)
	defer stopPart()

	if !partApp.Status().Enabled {
		t.Fatalf("pure RPC participant application status should report Enabled=true")
	}

	// 控制特定操作的延迟/挂起，用于测试前台取消和停机重启恢复。
	var slowOpID atomic.Value
	slowOpID.Store("")
	var restartOpID atomic.Value
	restartOpID.Store("")
	restartEntered := make(chan struct{}, 1)
	restartRelease := make(chan struct{})
	var restartOnce atomic.Bool

	pki := newAdapterTestPKI(t)
	endpoint := startServiceContextRPCSagaServer(t, pki, partAppID, partApp.SagaParticipant(partScope), func(rCtx context.Context, cmd saga.CommandMessage) {
		if cmd.Phase == saga.PhaseForward && cmd.OperationID == slowOpID.Load().(string) {
			select {
			case <-time.After(300 * time.Millisecond):
			case <-rCtx.Done():
			}
		}
		if cmd.Phase == saga.PhaseForward && cmd.OperationID == restartOpID.Load().(string) && restartOnce.CompareAndSwap(false, true) {
			restartEntered <- struct{}{}
			select {
			case <-restartRelease:
			case <-rCtx.Done():
			}
		}
	})

	invoker := newAdapterMTLSInvoker(t, pki, orchAppID, endpoint)

	buildOrchApp := func() *adapter.Application {
		cat, err := adapter.NewCatalog(
			adapter.RegisterRPCWorkflow(saga.Workflow{
				Name:    wfName,
				Version: 1,
				Steps: []saga.StepSpec{
					{
						Name: "create_order",
						Kind: saga.StepKindLocal,
						LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
							txDB, err := mgrOrch.TxDB(txCtx)
							if err != nil {
								return saga.StepOutput{}, err
							}
							return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1},
								txDB.Exec(`INSERT INTO pure_rpc_orders(op_id, state) VALUES (?, 'CREATED')`, req.OperationID).Error
						},
						LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
							txDB, err := mgrOrch.TxDB(txCtx)
							if err != nil {
								return err
							}
							return txDB.Exec(`DELETE FROM pure_rpc_orders WHERE op_id = ?`, req.OperationID).Error
						},
					},
					{
						Name:                "reserve_stock",
						Kind:                saga.StepKindRemote,
						Transport:           saga.TransportRPC,
						DependsOn:           []string{"create_order"},
						Participant:         partAppID,
						ExpectedSourceAppID: partAppID,
						RPCBinding:          rpcBinding,
					},
				},
			}),
			adapter.BindRPCInvoker(rpcBinding, invoker),
		)
		if err != nil {
			t.Fatal(err)
		}
		application, err := adapter.NewApplication(adapter.ApplicationConfig{
			Enabled:      false,
			Transactions: &adapter.TransactionConfig{Enabled: true},
			Saga: &adapter.SagaConfig{
				RecoveryPollInterval: 40 * time.Millisecond,
				LeaseDuration:        400 * time.Millisecond,
				DefaultStepTimeout:   3 * time.Second,
				RetryBackoff:         80 * time.Millisecond,
				WaitPollInterval:     30 * time.Millisecond,
			},
		}, &app.Config{Id: orchAppID, Env: "it_rpc"}, mgrOrch, cat, nil)
		if err != nil {
			t.Fatalf("new pure RPC orchestrator application: %v", err)
		}
		return application
	}

	orchApp1 := buildOrchApp()
	stopOrch1 := runApplicationAsync(t, orchApp1)

	// 场景 A：纯 RPC 正常完成
	opOK := "op-app-ok-" + uuid.NewString()
	instOK, err := orchApp1.Saga().StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    wfName,
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opOK,
		OperationID:     opOK,
		Scope:           event.TenantScope("t-rpc"),
		Input:           []byte(`{"qty":2}`),
	})
	if err != nil || instOK.Status != saga.StatusSucceeded {
		t.Fatalf("pure RPC StartAndWait failed: err=%v status=%s", err, instOK.Status)
	}

	// 场景 B：发起已提交，但前台 Wait 超时取消，后台继续完成，随后 GetByOperationID 查回 SUCCEEDED
	opCancel := "op-app-cancel-" + uuid.NewString()
	slowOpID.Store(opCancel)
	startedCancel, err := orchApp1.Saga().Start(ctx, saga.StartRequest{
		WorkflowName:    wfName,
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opCancel,
		OperationID:     opCancel,
		Scope:           event.TenantScope("t-rpc"),
		Input:           []byte(`{"qty":3}`),
	})
	if err != nil {
		t.Fatalf("start cancel scenario failed: %v", err)
	}
	shortCtx, shortCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	_, waitErr := orchApp1.Saga().Wait(shortCtx, startedCancel.ID)
	shortCancel()
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("expected foreground deadline exceeded, got %v", waitErr)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, err := orchApp1.Saga().GetByOperationID(ctx, opCancel)
		if err == nil && got.Status == saga.StatusSucceeded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("background pure RPC saga did not finish after foreground cancel: err=%v got=%+v", err, got)
		}
		time.Sleep(40 * time.Millisecond)
	}

	// 场景 C：在途 RPC 期间 Stop(orchApp1) 并拉起 orchApp2 恢复完成，参与方只执行一次
	opRestart := "op-app-restart-" + uuid.NewString()
	restartOpID.Store(opRestart)
	instRestart, err := orchApp1.Saga().Start(ctx, saga.StartRequest{
		WorkflowName:    wfName,
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opRestart,
		OperationID:     opRestart,
		Scope:           event.TenantScope("t-rpc"),
		Input:           []byte(`{"qty":4}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-restartEntered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for in-flight RPC before Stop")
	}
	// 停掉 orchApp1（优雅关闭取消在途 RPC），随后释放服务端并启动 orchApp2 接管恢复。
	stopOrch1()
	close(restartRelease)
	time.Sleep(450 * time.Millisecond) // 等待租约过期

	orchApp2 := buildOrchApp()
	stopOrch2 := runApplicationAsync(t, orchApp2)
	defer stopOrch2()

	gotRestart, err := orchApp2.Saga().Wait(ctx, instRestart.ID)
	if err != nil || gotRestart.Status != saga.StatusSucceeded {
		t.Fatalf("restart recovery failed: err=%v status=%s lastErr=%s", err, gotRestart.Status, gotRestart.LastError)
	}
	if getPartExec(opRestart) != 1 {
		t.Fatalf("expected participant executed strictly once across Stop/restart, got %d", getPartExec(opRestart))
	}
}

// TestApplicationHybridRPCSagaAndOrdinaryEventPostgresAndNATS 验证同一 Application 内：
// 普通 SNAPSHOT 事件（远端 PG + NATS）与 RPC Saga（远端双 PG + mTLS）共用一套生命周期、指标与健康检查且互不干扰。
func TestApplicationHybridRPCSagaAndOrdinaryEventPostgresAndNATS(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	natsCfg := eventtest.LoadNATS(t, "publisher", "consumer")
	certDir := os.Getenv("FIREFLY_IT_NATS_CERT_DIR")
	if certDir == "" {
		t.Fatal("FIREFLY_IT_NATS_CERT_DIR is required")
	}

	dbMain, sqlMain, _ := openBridgeTestSchema(t, pgPrimary)
	dbPart, sqlPart, _ := openBridgeTestSchema(t, pgSecondary)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := migrations.Apply(ctx, sqlMain); err != nil {
		t.Fatal(err)
	}
	if _, err := migrations.Apply(ctx, sqlPart); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlMain.ExecContext(ctx, `CREATE TABLE hybrid_projection (id text PRIMARY KEY, version bigint NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlPart.ExecContext(ctx, `CREATE TABLE hybrid_rpc_item (op_id text PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}

	mgrMain, err := tx.NewManager(dbMain)
	if err != nil {
		t.Fatal(err)
	}
	mgrPart, err := tx.NewManager(dbPart)
	if err != nil {
		t.Fatal(err)
	}

	const (
		partAppID  = "hybrid_rpc_part"
		partScope  = "hybrid.rpc_part"
		rpcBinding = "rpc.hybrid.step"
		wfName     = "hybrid.rpc_with_events"
	)

	// 纯 RPC 参与方（不依赖 NATS）
	part, err := saga.NewStepParticipant(mgrPart, partScope)
	if err != nil {
		t.Fatal(err)
	}
	if err := part.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    wfName,
		WorkflowVersion: 1,
		StepName:        "remote_rpc",
		Participant:     partAppID,
		AllowedCallers:  []string{natsCfg.ProviderAppID},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			txDB, err := mgrPart.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1},
				txDB.Exec(`INSERT INTO hybrid_rpc_item(op_id) VALUES (?)`, req.OperationID).Error
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
			txDB, err := mgrPart.TxDB(txCtx)
			if err != nil {
				return err
			}
			return txDB.Exec(`DELETE FROM hybrid_rpc_item WHERE op_id = ?`, req.OperationID).Error
		},
	}); err != nil {
		t.Fatal(err)
	}

	pki := newAdapterTestPKI(t)
	endpoint := startServiceContextRPCSagaServer(t, pki, partAppID, part, nil)
	invoker := newAdapterMTLSInvoker(t, pki, natsCfg.ProviderAppID, endpoint)

	noteDesc := event.EventDescriptor{
		EventType:     "example.hybrid.note_updated.v1",
		MajorVersion:  1,
		Domain:        "hybrid",
		EventName:     "note_updated",
		Semantics:     event.SemanticsSnapshot,
		ScopePolicy:   event.ScopePolicyTenantOnly,
		AggregateType: "note",
	}

	targetNoteID := uuid.NewString()
	var noteHandled atomic.Int32
	noteHandler := func(txCtx context.Context, env *event.Envelope) error {
		if env.AggregateID != targetNoteID {
			return nil
		}
		txDB, err := mgrMain.TxDB(txCtx)
		if err != nil {
			return err
		}
		if err := txDB.Exec(`INSERT INTO hybrid_projection(id, version) VALUES (?, ?)`, env.AggregateID, env.AggregateVersion).Error; err != nil {
			return err
		}
		return mgrMain.RegisterAfterCommit(txCtx, func(context.Context) {
			noteHandled.Add(1)
		})
	}

	cat, err := adapter.NewCatalog(
		adapter.Publish(noteDesc),
		adapter.Subscribe("projections", "hybrid.note_projection", noteDesc, noteHandler),
		adapter.RegisterRPCWorkflow(saga.Workflow{
			Name:    wfName,
			Version: 1,
			Steps: []saga.StepSpec{
				{
					Name: "local_step",
					Kind: saga.StepKindLocal,
					LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
						return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
					},
					LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
				},
				{
					Name:                "remote_rpc",
					Kind:                saga.StepKindRemote,
					Transport:           saga.TransportRPC,
					DependsOn:           []string{"local_step"},
					Participant:         partAppID,
					ExpectedSourceAppID: partAppID,
					RPCBinding:          rpcBinding,
				},
			},
		}),
		adapter.BindRPCInvoker(rpcBinding, invoker),
	)
	if err != nil {
		t.Fatal(err)
	}

	hybridApp, err := adapter.NewApplication(adapter.ApplicationConfig{
		Enabled:      true,
		URL:          natsCfg.Publisher.URL,
		CertDir:      certDir,
		Transactions: &adapter.TransactionConfig{Enabled: true},
		Publisher:    &adapter.PublishConfig{Stream: natsCfg.Stream},
		Subscriptions: map[string]adapter.SubscriptionConfig{
			"projections": {
				Stream:   natsCfg.Stream,
				Consumer: natsCfg.Consumer,
				Sources:  map[string][]string{noteDesc.EventType: {natsCfg.ProviderAppID}},
			},
		},
		Saga: &adapter.SagaConfig{
			RecoveryPollInterval: 40 * time.Millisecond,
			DefaultStepTimeout:   3 * time.Second,
			WaitPollInterval:     30 * time.Millisecond,
		},
	}, &app.Config{Id: natsCfg.ProviderAppID, Env: natsCfg.Env}, mgrMain, cat, nil)
	if err != nil {
		t.Fatalf("new hybrid application: %v", err)
	}
	stopHybrid := runApplicationAsync(t, hybridApp)
	defer stopHybrid()

	// 1. 发布普通 SNAPSHOT 事件
	if err := mgrMain.InTx(ctx, func(txCtx context.Context) error {
		return hybridApp.Append(txCtx, noteDesc.EventType, []byte(`{"title":"hello"}`),
			outbox.WithTenant("t-hybrid"),
			outbox.WithAggregate("note", targetNoteID, 1),
		)
	}); err != nil {
		t.Fatalf("append ordinary event: %v", err)
	}

	// 2. 同时发起 RPC Saga
	opID := "op-hybrid-" + uuid.NewString()
	inst, err := hybridApp.Saga().StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    wfName,
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opID,
		OperationID:     opID,
		Scope:           event.TenantScope("t-hybrid"),
		Input:           []byte(`{"op":"hybrid"}`),
	})
	if err != nil || inst.Status != saga.StatusSucceeded {
		t.Fatalf("hybrid RPC saga failed: err=%v status=%s", err, inst.Status)
	}

	// 3. 等待普通事件投影落库
	deadline := time.Now().Add(15 * time.Second)
	for noteHandled.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("ordinary event was not delivered in hybrid application")
		}
		time.Sleep(50 * time.Millisecond)
	}

	var projCount int64
	if err := dbMain.Raw(`SELECT COUNT(*) FROM hybrid_projection WHERE id = ?`, targetNoteID).Scan(&projCount).Error; err != nil || projCount != 1 {
		t.Fatalf("expected projection row committed, err=%v count=%d", err, projCount)
	}
	var rpcCount int64
	if err := dbPart.Raw(`SELECT COUNT(*) FROM hybrid_rpc_item WHERE op_id = ?`, opID).Scan(&rpcCount).Error; err != nil || rpcCount != 1 {
		t.Fatalf("expected rpc participant row committed, err=%v count=%d", err, rpcCount)
	}
}
