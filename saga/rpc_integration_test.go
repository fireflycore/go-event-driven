//go:build integration

package saga_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/inbox"
	"github.com/fireflycore/go-event-driven/internal/testutil/eventtest"
	"github.com/fireflycore/go-event-driven/saga"
	"github.com/fireflycore/gormx/tx"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

const (
	rpcAppOrch   = "orch_app"
	rpcAppB      = "svc_b"
	rpcAppC      = "svc_c"
	rpcAppD      = "svc_d"
	rpcAppRogue  = "rogue_app"
	rpcBindingB  = "rpc.svc_b.step_b"
	rpcBindingC  = "rpc.svc_c.step_c"
	rpcBindingD  = "rpc.svc_d.step_d"
	rpcTenantID  = "tenant-rpc-it"
	rpcScopeRoot = "default"
)

// ephemeralPKI 在测试进程内签发临时 mTLS 证书，用于真实 TCP+TLS 对端身份核验。
type ephemeralPKI struct {
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPool *x509.CertPool
}

func newEphemeralPKI(t *testing.T) *ephemeralPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "firefly-rpc-it-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	return &ephemeralPKI{caCert: caCert, caKey: caKey, caPool: pool}
}

func (p *ephemeralPKI) issueCert(t *testing.T, commonName string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key for %s: %v", commonName, err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatalf("generate serial: %v", err)
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    now,
		NotAfter:     now.Add(2 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatalf("sign cert for %s: %v", commonName, err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse leaf cert: %v", err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der, p.caCert.Raw},
		PrivateKey:  key,
		Leaf:        leaf,
	}
}

type rpcWireRequest struct {
	Command saga.CommandMessage `json:"command"`
}

type rpcWireResponse struct {
	Reply *saga.ReplyMessage `json:"reply,omitempty"`
	Error string             `json:"error,omitempty"`
}

type rpcServerHook func(ctx context.Context, cmd saga.CommandMessage, w http.ResponseWriter, r *http.Request, next func() (saga.ReplyMessage, error)) (handled bool)

// mTLSParticipantServer 在真实 loopback TCP + mTLS 上暴露 saga.Participant.HandleRPC。
type mTLSParticipantServer struct {
	url         string
	serverAppID string
	server      *http.Server

	mu   sync.Mutex
	hook rpcServerHook
}

func startMTLSParticipantServer(t *testing.T, pki *ephemeralPKI, serverAppID string, participant *saga.Participant) *mTLSParticipantServer {
	t.Helper()
	srv := &mTLSParticipantServer{serverAppID: serverAppID}
	serverCert := pki.issueCert(t, serverAppID)

	mux := http.NewServeMux()
	mux.HandleFunc("/saga/rpc", func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "missing client mTLS certificate", http.StatusUnauthorized)
			return
		}
		callerAppID := r.TLS.PeerCertificates[0].Subject.CommonName
		var req rpcWireRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
			return
		}
		next := func() (saga.ReplyMessage, error) {
			return participant.HandleRPC(r.Context(), saga.RPCRequest{
				AuthenticatedCallerAppID: callerAppID,
				AuthenticatedTenantID:    req.Command.TenantID,
				Command:                  req.Command,
			})
		}

		srv.mu.Lock()
		hook := srv.hook
		srv.mu.Unlock()
		if hook != nil {
			if hook(r.Context(), req.Command, w, r, next) {
				return
			}
		}

		reply, err := next()
		if err != nil {
			status := http.StatusInternalServerError
			switch {
			case errors.Is(err, saga.ErrUntrustedCaller):
				status = http.StatusForbidden
			case errors.Is(err, saga.ErrRequestDigestMismatch), errors.Is(err, saga.ErrInvalidProtocol):
				status = http.StatusBadRequest
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(rpcWireResponse{Error: err.Error()})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rpcWireResponse{Reply: &reply})
	})

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pki.caPool,
	})
	if err != nil {
		t.Fatalf("listen mTLS server %s: %v", serverAppID, err)
	}
	srv.url = "https://" + ln.Addr().String() + "/saga/rpc"
	srv.server = &http.Server{Handler: mux}
	go func() {
		_ = srv.server.Serve(ln)
	}()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.server.Shutdown(shutdownCtx)
	})
	return srv
}

func (s *mTLSParticipantServer) SetHook(hook rpcServerHook) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hook = hook
}

// newMTLSInvoker 基于真实 mTLS HTTP 客户端构造 saga.RPCInvoker，并从对端证书 CN 注入 VerifiedPeerAppID。
func newMTLSInvoker(t *testing.T, pki *ephemeralPKI, clientAppID, targetURL string) saga.RPCInvoker {
	t.Helper()
	clientCert := pki.issueCert(t, clientAppID)
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{clientCert},
			RootCAs:      pki.caPool,
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}

	return saga.RPCInvokerFunc(func(ctx context.Context, inv saga.Invocation) (saga.InvocationResult, error) {
		body, err := json.Marshal(rpcWireRequest{Command: inv.Command})
		if err != nil {
			return saga.InvocationResult{}, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
		if err != nil {
			return saga.InvocationResult{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return saga.InvocationResult{}, err
		}
		defer resp.Body.Close()

		var wire rpcWireResponse
		if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
			return saga.InvocationResult{}, fmt.Errorf("decode rpc response (status %d): %w", resp.StatusCode, err)
		}
		if resp.StatusCode >= 400 {
			return saga.InvocationResult{}, fmt.Errorf("rpc status %d: %s", resp.StatusCode, wire.Error)
		}
		if wire.Reply == nil {
			return saga.InvocationResult{}, errors.New("rpc server returned empty reply")
		}
		verifiedPeer := ""
		if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
			verifiedPeer = resp.TLS.PeerCertificates[0].Subject.CommonName
		}
		return saga.InvocationResult{
			VerifiedPeerAppID: verifiedPeer,
			Reply:             *wire.Reply,
		}, nil
	})
}

func startRPCRecoveryWorker(t *testing.T, orch *saga.Orchestrator, pollInterval time.Duration) func() {
	t.Helper()
	worker, err := saga.NewRecoveryWorker(orch, saga.RecoveryWorkerConfig{
		PollInterval: pollInterval,
		StepTimeout:  10 * time.Second,
	})
	if err != nil {
		t.Fatalf("new recovery worker: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = worker.Run(ctx)
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
	t.Cleanup(stop)
	return stop
}

func mustCountResource(t *testing.T, db *gorm.DB, resourceID string) int64 {
	t.Helper()
	var n int64
	if err := db.Raw(`SELECT COUNT(*) FROM demo_resource WHERE resource_id = ?`, resourceID).Scan(&n).Error; err != nil {
		t.Fatalf("count demo_resource %s: %v", resourceID, err)
	}
	return n
}

func mustResourceState(t *testing.T, db *gorm.DB, resourceID string) (ownerOp string, version int64, state string) {
	t.Helper()
	row := db.Raw(`SELECT owner_op, version, state FROM demo_resource WHERE resource_id = ?`, resourceID).Row()
	if err := row.Scan(&ownerOp, &version, &state); err != nil {
		t.Fatalf("scan demo_resource %s: %v", resourceID, err)
	}
	return ownerOp, version, state
}

func newTestRPCOrchestrator(t *testing.T, mgr *tx.Manager, cfg saga.OrchestratorConfig, opts ...saga.OrchestratorOption) *saga.Orchestrator {
	t.Helper()
	orch, err := saga.NewStepOrchestrator(mgr, cfg, opts...)
	if err != nil {
		t.Fatalf("new step orchestrator: %v", err)
	}
	return orch
}

func newTestRPCParticipant(t *testing.T, mgr *tx.Manager, scope string) *saga.Participant {
	t.Helper()
	p, err := saga.NewStepParticipant(mgr, scope)
	if err != nil {
		t.Fatalf("new rpc participant %s: %v", scope, err)
	}
	return p
}

// TestSagaRPCTwoNodeSuccessRejectAndActiveTxGuard 覆盖：
// 1. A -> B 双库真实 mTLS RPC 成功闭环；
// 2. B 先写业务表再 Reject -> Savepoint 回滚 B 写入、可靠回传拒绝、A 补偿成功；
// 3. HandleRPC 在已有活跃 DB 事务内被调用时返回 inbox.ErrActiveTransaction。
func TestSagaRPCTwoNodeSuccessRejectAndActiveTxGuard(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	dbA, _, mgrA := openIsolatedSchema(t, pgPrimary, "rpc2a")
	dbB, _, mgrB := openIsolatedSchema(t, pgSecondary, "rpc2b")

	pki := newEphemeralPKI(t)
	partB := newTestRPCParticipant(t, mgrB, rpcAppB+".scope")

	type stepBReq struct {
		ResourceID string `json:"resource_id"`
		Reject     bool   `json:"reject"`
	}

	if err := partB.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    "wf_rpc_two",
		WorkflowVersion: 1,
		StepName:        "step_b",
		Participant:     rpcAppB,
		AllowedCallers:  []string{rpcAppOrch},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			var in stepBReq
			if err := json.Unmarshal(req.Payload, &in); err != nil {
				return saga.StepOutput{}, err
			}
			txDB, err := mgrB.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			// 先写入业务表，验证 Rejected 返回值通过 Savepoint 撤销业务写入，同时保留步骤 REJECTED 事实。
			if err := txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, in.ResourceID, req.OperationID).Error; err != nil {
				return saga.StepOutput{}, err
			}
			if in.Reject {
				return saga.Rejected("BIZ_REJECTED", "quota exceeded"), nil
			}
			return saga.StepOutput{
				Ownership:       saga.OwnershipCreated,
				ResourceVersion: 1,
				Payload:         []byte(`{"created":true}`),
			}, nil
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
			var in stepBReq
			if err := json.Unmarshal(req.OriginalPayload, &in); err != nil {
				return err
			}
			txDB, err := mgrB.TxDB(txCtx)
			if err != nil {
				return err
			}
			return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, in.ResourceID, req.OperationID).Error
		},
	}); err != nil {
		t.Fatalf("register rpc step_b: %v", err)
	}

	// 验证 HandleRPC 拒绝运行在外层数据库事务内。
	if err := mgrB.InTx(context.Background(), func(txCtx context.Context) error {
		scope := event.TenantScope(rpcTenantID)
		_, err := partB.HandleRPC(txCtx, saga.RPCRequest{
			AuthenticatedCallerAppID: rpcAppOrch,
			Command: saga.CommandMessage{
				ProtocolVersion:   saga.ProtocolVersionV1,
				SagaID:            uuid.NewString(),
				OperationID:       "op-active-tx",
				WorkflowName:      "wf_rpc_two",
				WorkflowVersion:   1,
				StepName:          "step_b",
				StepID:            "step_b",
				Participant:       rpcAppB,
				OrchestratorAppID: rpcAppOrch,
				Phase:             saga.PhaseForward,
				Attempt:           1,
				TenantID:          rpcTenantID,
				RequestDigest:     saga.ComputeStepDigest("wf_rpc_two", 1, "step_b", scope, []byte(`{}`)),
				Payload:           []byte(`{}`),
			},
		})
		if !errors.Is(err, inbox.ErrActiveTransaction) {
			t.Fatalf("expected inbox.ErrActiveTransaction, got %v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("InTx guard check failed: %v", err)
	}

	srvB := startMTLSParticipantServer(t, pki, rpcAppB, partB)
	invB := newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)

	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 3 * time.Second
	cfg.RetryBackoff = 100 * time.Millisecond
	cfg.WaitPollInterval = 40 * time.Millisecond
	orch := newTestRPCOrchestrator(t, mgrA, cfg, saga.WithRPCInvoker(rpcBindingB, invB))

	var aCompCalls atomic.Int32
	wf := saga.Workflow{
		Name:    "wf_rpc_two",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "step_a",
				Kind: saga.StepKindLocal,
				LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
					var in stepBReq
					if err := json.Unmarshal(req.Payload, &in); err != nil {
						return saga.StepOutput{}, err
					}
					txDB, err := mgrA.TxDB(txCtx)
					if err != nil {
						return saga.StepOutput{}, err
					}
					if err := txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, in.ResourceID, req.OperationID).Error; err != nil {
						return saga.StepOutput{}, err
					}
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
					aCompCalls.Add(1)
					var in stepBReq
					if err := json.Unmarshal(req.OriginalPayload, &in); err != nil {
						return err
					}
					txDB, err := mgrA.TxDB(txCtx)
					if err != nil {
						return err
					}
					return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, in.ResourceID, req.OperationID).Error
				},
			},
			{
				Name:                "step_b",
				Kind:                saga.StepKindRemote,
				Transport:           saga.TransportRPC,
				DependsOn:           []string{"step_a"},
				Participant:         rpcAppB,
				ExpectedSourceAppID: rpcAppB,
				RPCBinding:          rpcBindingB,
			},
		},
	}
	if err := orch.RegisterWorkflow(wf); err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	stopWorker := startRPCRecoveryWorker(t, orch, 40*time.Millisecond)
	defer stopWorker()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 场景 1：A -> B 成功
	resOK := "res-ok-" + uuid.NewString()
	okPayload, _ := json.Marshal(stepBReq{ResourceID: resOK, Reject: false})
	inst, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_two",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-ok-" + uuid.NewString(),
		OperationID:     "op-ok-" + uuid.NewString(),
		Scope:           event.TenantScope(rpcTenantID),
		Input:           okPayload,
	})
	if err != nil {
		t.Fatalf("StartAndWait ok failed: %v", err)
	}
	if inst.Status != saga.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED, got %s (%s)", inst.Status, inst.LastError)
	}
	if mustCountResource(t, dbA, resOK) != 1 || mustCountResource(t, dbB, resOK) != 1 {
		t.Fatalf("expected resource committed on both DBs")
	}

	// 场景 2：B 写入后 Reject -> Savepoint 回滚 B，A 被补偿
	resRej := "res-rej-" + uuid.NewString()
	rejPayload, _ := json.Marshal(stepBReq{ResourceID: resRej, Reject: true})
	instRej, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_two",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-rej-" + uuid.NewString(),
		OperationID:     "op-rej-" + uuid.NewString(),
		Scope:           event.TenantScope(rpcTenantID),
		Input:           rejPayload,
	})
	if err != nil {
		t.Fatalf("StartAndWait reject failed: %v", err)
	}
	if instRej.Status != saga.StatusCompensated {
		t.Fatalf("expected COMPENSATED, got %s (%s)", instRej.Status, instRej.LastError)
	}
	if mustCountResource(t, dbB, resRej) != 0 {
		t.Fatalf("expected B write rolled back by Savepoint on Reject")
	}
	if mustCountResource(t, dbA, resRej) != 0 || aCompCalls.Load() != 1 {
		t.Fatalf("expected A compensated cleanly, count=%d compCalls=%d", mustCountResource(t, dbA, resRej), aCompCalls.Load())
	}
}

// TestSagaRPCFourNodeReverseCompensationAndRestart 覆盖 A -> B -> C -> D 末步失败、逆序补偿 C -> B -> A，
// 并在 C 补偿完成后模拟编排器崩溃重启，确保新实例接管并完成 B、A 补偿且 C 不重复补偿。
func TestSagaRPCFourNodeReverseCompensationAndRestart(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	dbA, _, mgrA := openIsolatedSchema(t, pgPrimary, "rpc4a")
	dbRemote, _, mgrRemote := openIsolatedSchema(t, pgSecondary, "rpc4r")

	pki := newEphemeralPKI(t)
	partB := newTestRPCParticipant(t, mgrRemote, rpcAppB+".scope")
	partC := newTestRPCParticipant(t, mgrRemote, rpcAppC+".scope")
	partD := newTestRPCParticipant(t, mgrRemote, rpcAppD+".scope")

	var orderMu sync.Mutex
	var compOrder []string
	recordComp := func(name string) {
		orderMu.Lock()
		defer orderMu.Unlock()
		compOrder = append(compOrder, name)
	}
	var cCompCount atomic.Int32
	cCompDone := make(chan struct{}, 1)

	mkStep := func(name, appID string, reject bool, onComp func()) saga.RPCParticipantStep {
		return saga.RPCParticipantStep{
			WorkflowName:    "wf_rpc_four",
			WorkflowVersion: 1,
			StepName:        name,
			Participant:     appID,
			AllowedCallers:  []string{rpcAppOrch},
			Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
				if reject {
					return saga.Rejected("STEP_D_REJECT", "denied at D"), nil
				}
				txDB, err := mgrRemote.TxDB(txCtx)
				if err != nil {
					return saga.StepOutput{}, err
				}
				if err := txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, name+"-"+req.OperationID, req.OperationID).Error; err != nil {
					return saga.StepOutput{}, err
				}
				return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
			},
			Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
				recordComp(name)
				if onComp != nil {
					onComp()
				}
				txDB, err := mgrRemote.TxDB(txCtx)
				if err != nil {
					return err
				}
				return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, name+"-"+req.OperationID, req.OperationID).Error
			},
		}
	}

	if err := partB.RegisterRPCStep(mkStep("step_b", rpcAppB, false, nil)); err != nil {
		t.Fatal(err)
	}
	if err := partC.RegisterRPCStep(mkStep("step_c", rpcAppC, false, func() {
		cCompCount.Add(1)
	})); err != nil {
		t.Fatal(err)
	}
	if err := partD.RegisterRPCStep(mkStep("step_d", rpcAppD, true, nil)); err != nil {
		t.Fatal(err)
	}

	srvB := startMTLSParticipantServer(t, pki, rpcAppB, partB)
	srvC := startMTLSParticipantServer(t, pki, rpcAppC, partC)
	srvD := startMTLSParticipantServer(t, pki, rpcAppD, partD)

	// 在 step_b 收到补偿时阻塞一下，以便我们在 C 补偿落盘后停掉编排器 1 模拟崩溃重启。
	bBlockRelease := make(chan struct{})
	var bBlockedOnce atomic.Bool
	srvB.SetHook(func(ctx context.Context, cmd saga.CommandMessage, w http.ResponseWriter, r *http.Request, next func() (saga.ReplyMessage, error)) bool {
		if cmd.Phase == saga.PhaseCompensate && bBlockedOnce.CompareAndSwap(false, true) {
			select {
			case cCompDone <- struct{}{}:
			default:
			}
			select {
			case <-bBlockRelease:
			case <-ctx.Done():
				return true
			}
		}
		return false
	})

	invB := newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)
	invC := newMTLSInvoker(t, pki, rpcAppOrch, srvC.url)
	invD := newMTLSInvoker(t, pki, rpcAppOrch, srvD.url)

	buildWf := func() saga.Workflow {
		return saga.Workflow{
			Name:    "wf_rpc_four",
			Version: 1,
			Steps: []saga.StepSpec{
				{
					Name: "step_a",
					Kind: saga.StepKindLocal,
					LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
						txDB, err := mgrA.TxDB(txCtx)
						if err != nil {
							return saga.StepOutput{}, err
						}
						return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, "step_a-"+req.OperationID, req.OperationID).Error
					},
					LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
						recordComp("step_a")
						txDB, err := mgrA.TxDB(txCtx)
						if err != nil {
							return err
						}
						return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, "step_a-"+req.OperationID, req.OperationID).Error
					},
				},
				{Name: "step_b", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_a"}, Participant: rpcAppB, ExpectedSourceAppID: rpcAppB, RPCBinding: rpcBindingB},
				{Name: "step_c", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_b"}, Participant: rpcAppC, ExpectedSourceAppID: rpcAppC, RPCBinding: rpcBindingC},
				{Name: "step_d", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_c"}, Participant: rpcAppD, ExpectedSourceAppID: rpcAppD, RPCBinding: rpcBindingD},
			},
		}
	}

	makeOrch := func() *saga.Orchestrator {
		cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
		cfg.LeaseDuration = 600 * time.Millisecond
		cfg.DefaultStepTimeout = 3 * time.Second
		cfg.RetryBackoff = 80 * time.Millisecond
		cfg.WaitPollInterval = 40 * time.Millisecond
		o := newTestRPCOrchestrator(t, mgrA, cfg,
			saga.WithRPCInvoker(rpcBindingB, invB),
			saga.WithRPCInvoker(rpcBindingC, invC),
			saga.WithRPCInvoker(rpcBindingD, invD),
		)
		if err := o.RegisterWorkflow(buildWf()); err != nil {
			t.Fatal(err)
		}
		return o
	}

	orch1 := makeOrch()
	stop1 := startRPCRecoveryWorker(t, orch1, 40*time.Millisecond)

	opID := "op-four-" + uuid.NewString()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	inst, err := orch1.Start(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_four",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-four-" + opID,
		OperationID:     opID,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           []byte(`{"x":1}`),
	})
	if err != nil {
		t.Fatalf("start four-node saga: %v", err)
	}

	// 等待 C 补偿完毕并进入 B 补偿时停掉 orch1（模拟编排器崩溃）。
	select {
	case <-cCompDone:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for step_c compensation before restart")
	}
	stop1()
	close(bBlockRelease)

	// 启动全新编排器实例 orch2 接管剩余补偿（B -> A）。
	orch2 := makeOrch()
	stop2 := startRPCRecoveryWorker(t, orch2, 40*time.Millisecond)
	defer stop2()

	finalInst, err := orch2.Wait(ctx, inst.ID)
	if err != nil {
		t.Fatalf("orch2 wait: %v", err)
	}
	if finalInst.Status != saga.StatusCompensated {
		t.Fatalf("expected COMPENSATED after restart, got %s (%s)", finalInst.Status, finalInst.LastError)
	}
	if cCompCount.Load() != 1 {
		t.Fatalf("expected step_c compensated exactly once, got %d", cCompCount.Load())
	}
	orderMu.Lock()
	gotOrder := append([]string(nil), compOrder...)
	orderMu.Unlock()
	if strings.Join(gotOrder, "->") != "step_c->step_b->step_a" {
		t.Fatalf("expected reverse compensation order step_c->step_b->step_a, got %v", gotOrder)
	}
	if mustCountResource(t, dbA, "step_a-"+opID) != 0 ||
		mustCountResource(t, dbRemote, "step_b-"+opID) != 0 ||
		mustCountResource(t, dbRemote, "step_c-"+opID) != 0 {
		t.Fatalf("expected all resources compensated after four-node rollback")
	}
}

// TestSagaRPCParallelBranchExecutionAndFailures 覆盖 A -> (B || C) -> D：
// 1. 真实并发屏障证明 B 与 C 同时在途执行，且 D 正常汇聚成功；
// 2. B 拒绝而 C 慢返回成功 -> D 永不启动，C 与 A 正确补偿；
// 3. B 拒绝而 C 提交后断连（UNKNOWN） -> 查证/取消收口并补偿 C 与 A，D 永不启动；
// 4. D 拒绝 -> 并行补偿 B 与 C 后再补偿 A。
func TestSagaRPCParallelBranchExecutionAndFailures(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	dbA, _, mgrA := openIsolatedSchema(t, pgPrimary, "rpcpa")
	dbR, _, mgrR := openIsolatedSchema(t, pgSecondary, "rpcpr")

	pki := newEphemeralPKI(t)
	partB := newTestRPCParticipant(t, mgrR, rpcAppB+".scope")
	partC := newTestRPCParticipant(t, mgrR, rpcAppC+".scope")
	partD := newTestRPCParticipant(t, mgrR, rpcAppD+".scope")

	type parReq struct {
		Mode string `json:"mode"` // "ok" | "b_reject_c_slow" | "b_reject_c_drop" | "d_reject"
	}

	bArrived := make(chan struct{})
	cArrived := make(chan struct{})
	var dExecCount atomic.Int32
	var bCompCount atomic.Int32
	var cCompCount atomic.Int32
	var aCompCount atomic.Int32
	var dropCOnce atomic.Bool

	registerBranch := func(part *saga.Participant, name, appID string) {
		if err := part.RegisterRPCStep(saga.RPCParticipantStep{
			WorkflowName:    "wf_rpc_parallel",
			WorkflowVersion: 1,
			StepName:        name,
			Participant:     appID,
			AllowedCallers:  []string{rpcAppOrch},
			Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
				var in parReq
				if err := json.Unmarshal(req.Payload, &in); err != nil {
					return saga.StepOutput{}, err
				}
				if name == "step_b" && (in.Mode == "b_reject_c_slow" || in.Mode == "b_reject_c_drop") {
					return saga.Rejected("B_DENIED", "branch b denied"), nil
				}
				if name == "step_d" {
					dExecCount.Add(1)
					if in.Mode == "d_reject" {
						return saga.Rejected("D_DENIED", "leaf d denied"), nil
					}
				}
				txDB, err := mgrR.TxDB(txCtx)
				if err != nil {
					return saga.StepOutput{}, err
				}
				if err := txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, name+"-"+req.OperationID, req.OperationID).Error; err != nil {
					return saga.StepOutput{}, err
				}
				return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
			},
			Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
				if name == "step_b" {
					bCompCount.Add(1)
				}
				if name == "step_c" {
					cCompCount.Add(1)
				}
				txDB, err := mgrR.TxDB(txCtx)
				if err != nil {
					return err
				}
				return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, name+"-"+req.OperationID, req.OperationID).Error
			},
		}); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}

	registerBranch(partB, "step_b", rpcAppB)
	registerBranch(partC, "step_c", rpcAppC)
	registerBranch(partD, "step_d", rpcAppD)

	srvB := startMTLSParticipantServer(t, pki, rpcAppB, partB)
	srvC := startMTLSParticipantServer(t, pki, rpcAppC, partC)
	srvD := startMTLSParticipantServer(t, pki, rpcAppD, partD)

	srvB.SetHook(func(ctx context.Context, cmd saga.CommandMessage, w http.ResponseWriter, r *http.Request, next func() (saga.ReplyMessage, error)) bool {
		if cmd.Phase != saga.PhaseForward {
			return false
		}
		var in parReq
		_ = json.Unmarshal(cmd.Payload, &in)
		if in.Mode == "ok" {
			close(bArrived)
			select {
			case <-cArrived:
			case <-ctx.Done():
				return true
			}
		}
		return false
	})

	srvC.SetHook(func(ctx context.Context, cmd saga.CommandMessage, w http.ResponseWriter, r *http.Request, next func() (saga.ReplyMessage, error)) bool {
		if cmd.Phase != saga.PhaseForward {
			return false
		}
		var in parReq
		_ = json.Unmarshal(cmd.Payload, &in)
		switch in.Mode {
		case "ok":
			close(cArrived)
			select {
			case <-bArrived:
			case <-ctx.Done():
				return true
			}
		case "b_reject_c_slow":
			select {
			case <-time.After(250 * time.Millisecond):
			case <-ctx.Done():
				return true
			}
		case "b_reject_c_drop":
			if dropCOnce.CompareAndSwap(false, true) {
				// 先让参与方提交本地事务，随后直接断开 TCP 连接制造 UNKNOWN。
				if _, err := next(); err != nil {
					t.Errorf("step_c commit before drop failed: %v", err)
				}
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return true
					}
				}
			}
		}
		return false
	})

	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 3 * time.Second
	cfg.RetryBackoff = 80 * time.Millisecond
	cfg.WaitPollInterval = 40 * time.Millisecond
	cfg.MaxRPCConcurrency = 4
	orch := newTestRPCOrchestrator(t, mgrA, cfg,
		saga.WithRPCInvoker(rpcBindingB, newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)),
		saga.WithRPCInvoker(rpcBindingC, newMTLSInvoker(t, pki, rpcAppOrch, srvC.url)),
		saga.WithRPCInvoker(rpcBindingD, newMTLSInvoker(t, pki, rpcAppOrch, srvD.url)),
	)

	if err := orch.RegisterWorkflow(saga.Workflow{
		Name:    "wf_rpc_parallel",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "step_a",
				Kind: saga.StepKindLocal,
				LocalExecute: func(txCtx context.Context, req saga.LocalStepRequest) (saga.StepOutput, error) {
					txDB, err := mgrA.TxDB(txCtx)
					if err != nil {
						return saga.StepOutput{}, err
					}
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, "step_a-"+req.OperationID, req.OperationID).Error
				},
				LocalCompensate: func(txCtx context.Context, req saga.LocalCompensateRequest) error {
					aCompCount.Add(1)
					txDB, err := mgrA.TxDB(txCtx)
					if err != nil {
						return err
					}
					return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, "step_a-"+req.OperationID, req.OperationID).Error
				},
			},
			{Name: "step_b", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_a"}, Participant: rpcAppB, ExpectedSourceAppID: rpcAppB, RPCBinding: rpcBindingB},
			{Name: "step_c", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_a"}, Participant: rpcAppC, ExpectedSourceAppID: rpcAppC, RPCBinding: rpcBindingC},
			{Name: "step_d", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_b", "step_c"}, Participant: rpcAppD, ExpectedSourceAppID: rpcAppD, RPCBinding: rpcBindingD},
		},
	}); err != nil {
		t.Fatal(err)
	}

	stop := startRPCRecoveryWorker(t, orch, 40*time.Millisecond)
	defer stop()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 子场景 1：真实并发屏障（若 B、C 不是并发调用则会超时死锁）
	opOK := "op-par-ok-" + uuid.NewString()
	pOK, _ := json.Marshal(parReq{Mode: "ok"})
	instOK, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_parallel",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opOK,
		OperationID:     opOK,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           pOK,
	})
	if err != nil || instOK.Status != saga.StatusSucceeded {
		t.Fatalf("parallel ok failed: err=%v status=%s lastErr=%s", err, instOK.Status, instOK.LastError)
	}
	if dExecCount.Load() != 1 {
		t.Fatalf("expected step_d executed once, got %d", dExecCount.Load())
	}

	// 子场景 2：B 拒绝，C 慢返回成功 -> D 不启动，C 和 A 补偿
	dBefore := dExecCount.Load()
	opSlow := "op-par-slow-" + uuid.NewString()
	pSlow, _ := json.Marshal(parReq{Mode: "b_reject_c_slow"})
	instSlow, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_parallel",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opSlow,
		OperationID:     opSlow,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           pSlow,
	})
	if err != nil || instSlow.Status != saga.StatusCompensated {
		t.Fatalf("parallel b_reject_c_slow failed: err=%v status=%s lastErr=%s", err, instSlow.Status, instSlow.LastError)
	}
	if dExecCount.Load() != dBefore {
		t.Fatalf("step_d must NOT run when branch B rejected")
	}
	if mustCountResource(t, dbA, "step_a-"+opSlow) != 0 || mustCountResource(t, dbR, "step_c-"+opSlow) != 0 {
		t.Fatalf("expected step_c and step_a compensated")
	}

	// 子场景 3：B 拒绝，C 提交后断连（UNKNOWN）-> 查证/取消收口，C 与 A 补偿，D 不启动
	opDrop := "op-par-drop-" + uuid.NewString()
	pDrop, _ := json.Marshal(parReq{Mode: "b_reject_c_drop"})
	instDrop, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_parallel",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opDrop,
		OperationID:     opDrop,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           pDrop,
	})
	if err != nil || instDrop.Status != saga.StatusCompensated {
		t.Fatalf("parallel b_reject_c_drop failed: err=%v status=%s lastErr=%s", err, instDrop.Status, instDrop.LastError)
	}
	if dExecCount.Load() != dBefore {
		t.Fatalf("step_d must NOT run on b_reject_c_drop")
	}
	if mustCountResource(t, dbA, "step_a-"+opDrop) != 0 || mustCountResource(t, dbR, "step_c-"+opDrop) != 0 {
		t.Fatalf("expected step_c and step_a compensated after C dropped reply")
	}

	// 子场景 4：D 拒绝 -> 并行补偿 B、C 后补偿 A
	bCompBefore := bCompCount.Load()
	cCompBefore := cCompCount.Load()
	aCompBefore := aCompCount.Load()
	opDRej := "op-par-drej-" + uuid.NewString()
	pDRej, _ := json.Marshal(parReq{Mode: "d_reject"})
	instDRej, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_parallel",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opDRej,
		OperationID:     opDRej,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           pDRej,
	})
	if err != nil || instDRej.Status != saga.StatusCompensated {
		t.Fatalf("parallel d_reject failed: err=%v status=%s lastErr=%s", err, instDRej.Status, instDRej.LastError)
	}
	if bCompCount.Load() != bCompBefore+1 || cCompCount.Load() != cCompBefore+1 || aCompCount.Load() != aCompBefore+1 {
		t.Fatalf("expected B, C, A all compensated once on D reject")
	}
	if mustCountResource(t, dbA, "step_a-"+opDRej) != 0 ||
		mustCountResource(t, dbR, "step_b-"+opDRej) != 0 ||
		mustCountResource(t, dbR, "step_c-"+opDRej) != 0 {
		t.Fatalf("expected all resources cleaned up on D reject")
	}
}

// TestSagaRPCCrashPointsAndProbeIdempotency 覆盖 3 类关键崩溃点：
// 1. 发起/准备后尚未调用 RPC 即崩溃 -> 新编排器恢复并完成；
// 2. 参与方提交后响应断连（UNKNOWN） -> PROBE 查证命中已保存成功结果，绝不重复执行（execCount == 1）；
// 3. 编排器收到 RPC 响应后、事务 B 提交前崩溃 -> 租约过期后新编排器通过 PROBE 接管，execCount 仍为 1 且继续推进下游 step_c。
func TestSagaRPCCrashPointsAndProbeIdempotency(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	_, _, mgrA := openIsolatedSchema(t, pgPrimary, "rpccr_a")
	dbR, _, mgrR := openIsolatedSchema(t, pgSecondary, "rpccr_r")

	pki := newEphemeralPKI(t)
	partB := newTestRPCParticipant(t, mgrR, rpcAppB+".scope")
	partC := newTestRPCParticipant(t, mgrR, rpcAppC+".scope")

	var bExecByOp sync.Map // map[opID]*atomic.Int32
	incExec := func(opID string) int32 {
		v, _ := bExecByOp.LoadOrStore(opID, &atomic.Int32{})
		return v.(*atomic.Int32).Add(1)
	}
	getExec := func(opID string) int32 {
		if v, ok := bExecByOp.Load(opID); ok {
			return v.(*atomic.Int32).Load()
		}
		return 0
	}

	if err := partB.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    "wf_rpc_crash",
		WorkflowVersion: 1,
		StepName:        "step_b",
		Participant:     rpcAppB,
		AllowedCallers:  []string{rpcAppOrch},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			incExec(req.OperationID)
			txDB, err := mgrR.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			if err := txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, "b-"+req.OperationID, req.OperationID).Error; err != nil {
				return saga.StepOutput{}, err
			}
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"ok":true}`)}, nil
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
	if err := partC.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    "wf_rpc_crash",
		WorkflowVersion: 1,
		StepName:        "step_c",
		Participant:     rpcAppC,
		AllowedCallers:  []string{rpcAppOrch},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			txDB, err := mgrR.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			if err := txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, "c-"+req.OperationID, req.OperationID).Error; err != nil {
				return saga.StepOutput{}, err
			}
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	srvB := startMTLSParticipantServer(t, pki, rpcAppB, partB)
	srvC := startMTLSParticipantServer(t, pki, rpcAppC, partC)

	var probeSeen atomic.Int32
	dropOpID := "op-drop-reply-" + uuid.NewString()
	var droppedOnce atomic.Bool
	srvB.SetHook(func(ctx context.Context, cmd saga.CommandMessage, w http.ResponseWriter, r *http.Request, next func() (saga.ReplyMessage, error)) bool {
		if cmd.Phase == saga.PhaseProbe {
			probeSeen.Add(1)
			return false
		}
		if cmd.OperationID == dropOpID && cmd.Phase == saga.PhaseForward && droppedOnce.CompareAndSwap(false, true) {
			if _, err := next(); err != nil {
				t.Errorf("participant commit before drop failed: %v", err)
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return true
				}
			}
		}
		return false
	})

	makeOrch := func() *saga.Orchestrator {
		cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
		cfg.LeaseDuration = 350 * time.Millisecond
		cfg.DefaultStepTimeout = 3 * time.Second
		cfg.RetryBackoff = 80 * time.Millisecond
		cfg.WaitPollInterval = 40 * time.Millisecond
		o := newTestRPCOrchestrator(t, mgrA, cfg,
			saga.WithRPCInvoker(rpcBindingB, newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)),
			saga.WithRPCInvoker(rpcBindingC, newMTLSInvoker(t, pki, rpcAppOrch, srvC.url)),
		)
		if err := o.RegisterWorkflow(saga.Workflow{
			Name:    "wf_rpc_crash",
			Version: 1,
			Steps: []saga.StepSpec{
				{
					Name: "step_a",
					Kind: saga.StepKindLocal,
					LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
						return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
					},
					LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
				},
				{Name: "step_b", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_a"}, Participant: rpcAppB, ExpectedSourceAppID: rpcAppB, RPCBinding: rpcBindingB, ProbeOnlyOnTimeout: true},
				{Name: "step_c", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_b"}, Participant: rpcAppC, ExpectedSourceAppID: rpcAppC, RPCBinding: rpcBindingC},
			},
		}); err != nil {
			t.Fatal(err)
		}
		return o
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// 场景 1：调用 RPC 前崩溃（orch1 仅 Start，未启动 Worker；全新 orch2 恢复完成）
	orch1 := makeOrch()
	opPreCrash := "op-pre-crash-" + uuid.NewString()
	instPre, err := orch1.Start(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_crash",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opPreCrash,
		OperationID:     opPreCrash,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           []byte(`{"k":1}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	orch2 := makeOrch()
	stop2 := startRPCRecoveryWorker(t, orch2, 40*time.Millisecond)
	gotPre, err := orch2.Wait(ctx, instPre.ID)
	if err != nil || gotPre.Status != saga.StatusSucceeded {
		t.Fatalf("pre-RPC crash recovery failed: err=%v status=%s", err, gotPre.Status)
	}
	if getExec(opPreCrash) != 1 {
		t.Fatalf("expected step_b exec once, got %d", getExec(opPreCrash))
	}

	// 场景 2：参与方提交后响应断连 -> UNKNOWN -> PROBE 查证命中，不重复执行
	instDrop, err := orch2.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_crash",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + dropOpID,
		OperationID:     dropOpID,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           []byte(`{"k":2}`),
	})
	if err != nil || instDrop.Status != saga.StatusSucceeded {
		t.Fatalf("commit-then-drop probe recovery failed: err=%v status=%s lastErr=%s", err, instDrop.Status, instDrop.LastError)
	}
	if getExec(dropOpID) != 1 {
		t.Fatalf("expected step_b executed strictly once despite dropped reply, got %d", getExec(dropOpID))
	}
	if probeSeen.Load() == 0 {
		t.Fatalf("expected PROBE call after dropped RPC reply")
	}
	stop2()

	// 场景 3：编排器收到 RPC 响应后、事务 B 提交前崩溃
	orchCrash := makeOrch()
	opMidCrash := "op-mid-crash-" + uuid.NewString()
	instMid, err := orchCrash.Start(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_crash",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opMidCrash,
		OperationID:     opMidCrash,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           []byte(`{"k":3}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := orchCrash.ClaimDue(ctx, 10)
	if err != nil || len(claimed) == 0 {
		t.Fatalf("claim for mid-crash failed: err=%v len=%d", err, len(claimed))
	}
	var targetClaim saga.ClaimedSaga
	for _, c := range claimed {
		if c.SagaID == instMid.ID {
			targetClaim = c
		}
	}
	if targetClaim.SagaID == "" {
		t.Fatalf("did not claim target saga %s", instMid.ID)
	}
	batch, err := orchCrash.PrepareClaimedRPC(ctx, targetClaim)
	if err != nil || len(batch.Calls) != 1 || batch.Calls[0].StepName != "step_b" {
		t.Fatalf("PrepareClaimedRPC unexpected: err=%v calls=%d", err, len(batch.Calls))
	}
	outcomes := orchCrash.InvokePreparedRPC(ctx, batch)
	if len(outcomes) != 1 || outcomes[0].Err != nil || outcomes[0].Result.Reply.Outcome != saga.OutcomeSucceeded {
		t.Fatalf("InvokePreparedRPC unexpected: %+v", outcomes)
	}
	// 故意不调用 ApplyRPCResults，模拟拿到 RPC 响应后进程立刻崩溃！
	time.Sleep(450 * time.Millisecond)

	orchRec := makeOrch()
	stopRec := startRPCRecoveryWorker(t, orchRec, 40*time.Millisecond)
	defer stopRec()

	gotMid, err := orchRec.Wait(ctx, instMid.ID)
	if err != nil || gotMid.Status != saga.StatusSucceeded {
		t.Fatalf("post-reply-pre-txB crash recovery failed: err=%v status=%s lastErr=%s", err, gotMid.Status, gotMid.LastError)
	}
	if getExec(opMidCrash) != 1 {
		t.Fatalf("expected step_b executed strictly once across pre-TxB crash, got %d", getExec(opMidCrash))
	}
	if mustCountResource(t, dbR, "b-"+opMidCrash) != 1 || mustCountResource(t, dbR, "c-"+opMidCrash) != 1 {
		t.Fatalf("expected both step_b and step_c committed cleanly")
	}
}

// TestSagaRPCCancelBeforeForwardAndSecurityAndLeaseFencing 覆盖：
// 1. 取消先到、迟到正向（墓碑阻断复活）与重复 COMPENSATE 幂等；
// 2. 摘要篡改（ErrRequestDigestMismatch）；
// 3. 错误客户端 mTLS 证书（ErrUntrustedCaller）与错误服务端 mTLS 证书（ErrUntrustedReply 拒绝推进并落盘诊断）；
// 4. 多实例租约接管与陈旧写回返回 ErrLeaseLost；
// 5. RPC 调用期间数据库锁边界（无活跃事务 + 另一连接 FOR UPDATE NOWAIT 立即成功）。
func TestSagaRPCCancelBeforeForwardAndSecurityAndLeaseFencing(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	dbA, sqlDBA, mgrA := openIsolatedSchema(t, pgPrimary, "rpcsec_a")
	dbR, _, mgrR := openIsolatedSchema(t, pgSecondary, "rpcsec_r")

	pki := newEphemeralPKI(t)
	partB := newTestRPCParticipant(t, mgrR, rpcAppB+".scope")

	var execCount atomic.Int32
	if err := partB.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    "wf_rpc_sec",
		WorkflowVersion: 1,
		StepName:        "step_b",
		Participant:     rpcAppB,
		AllowedCallers:  []string{rpcAppOrch},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			execCount.Add(1)
			txDB, err := mgrR.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1, Payload: []byte(`{"done":true}`)},
				txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'ACTIVE')`, "sec-"+req.OperationID, req.OperationID).Error
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
			txDB, err := mgrR.TxDB(txCtx)
			if err != nil {
				return err
			}
			return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ?`, "sec-"+req.OperationID, req.OperationID).Error
		},
	}); err != nil {
		t.Fatal(err)
	}

	srvB := startMTLSParticipantServer(t, pki, rpcAppB, partB)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// 1) 取消先到、迟到正向与重复 COMPENSATE 幂等 + 摘要篡改 + 错误客户端证书
	invValid := newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)
	invRogue := newMTLSInvoker(t, pki, rpcAppRogue, srvB.url)

	scope := event.TenantScope(rpcTenantID)
	payload := []byte(`{"item":"x"}`)
	digest := saga.ComputeStepDigest("wf_rpc_sec", 1, "step_b", scope, payload)
	tombstoneOp := "op-cancel-first-" + uuid.NewString()
	sagaIDV7, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("generate uuidv7: %v", err)
	}
	baseCmd := saga.CommandMessage{
		ProtocolVersion:   saga.ProtocolVersionV1,
		SagaID:            sagaIDV7.String(),
		OperationID:       tombstoneOp,
		WorkflowName:      "wf_rpc_sec",
		WorkflowVersion:   1,
		StepName:          "step_b",
		StepID:            "step_b",
		Participant:       rpcAppB,
		OrchestratorAppID: rpcAppOrch,
		Phase:             saga.PhaseCompensate,
		Attempt:           1,
		TenantID:          rpcTenantID,
		RequestDigest:     digest,
		Payload:           payload,
	}

	// 错误客户端证书必须被 403 拒绝（ErrUntrustedCaller）
	if _, err := invRogue.Invoke(ctx, saga.Invocation{RPCBinding: rpcBindingB, Command: baseCmd}); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("expected 403 from rogue mTLS client cert, got %v", err)
	}

	// 取消先到 -> 写入 CANCELLED 墓碑
	resComp, err := invValid.Invoke(ctx, saga.Invocation{RPCBinding: rpcBindingB, Command: baseCmd})
	if err != nil || resComp.Reply.Outcome != saga.OutcomeCancelled {
		t.Fatalf("cancel-before-forward failed: err=%v outcome=%s", err, resComp.Reply.Outcome)
	}

	// 重复 COMPENSATE 幂等
	resComp2, err := invValid.Invoke(ctx, saga.Invocation{RPCBinding: rpcBindingB, Command: baseCmd})
	if err != nil || resComp2.Reply.Outcome != saga.OutcomeCancelled {
		t.Fatalf("duplicate compensate failed: err=%v outcome=%s", err, resComp2.Reply.Outcome)
	}

	// 迟到 FORWARD 不得复活操作（execCount 保持 0，返回 CANCELLED）
	lateFwd := baseCmd
	lateFwd.Phase = saga.PhaseForward
	resLate, err := invValid.Invoke(ctx, saga.Invocation{RPCBinding: rpcBindingB, Command: lateFwd})
	if err != nil || resLate.Reply.Outcome != saga.OutcomeCancelled || execCount.Load() != 0 {
		t.Fatalf("late forward must not revive cancelled step: err=%v reply=%+v execCount=%d", err, resLate.Reply, execCount.Load())
	}
	if mustCountResource(t, dbR, "sec-"+tombstoneOp) != 0 {
		t.Fatalf("cancelled tombstone step must not write resource")
	}

	// 摘要篡改 -> 400 ErrRequestDigestMismatch
	tampered := baseCmd
	tampered.Phase = saga.PhaseForward
	tampered.Payload = []byte(`{"item":"tampered"}`)
	tampered.RequestDigest = saga.ComputeStepDigest("wf_rpc_sec", 1, "step_b", scope, tampered.Payload)
	if _, err := invValid.Invoke(ctx, saga.Invocation{RPCBinding: rpcBindingB, Command: tampered}); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("expected 400 digest mismatch, got %v", err)
	}

	// 2) 错误服务端证书（对端 CN 是 rogue_app 而步骤声明 svc_b）-> 编排器返回 ErrUntrustedReply 且拒绝推进并落盘诊断
	srvRoguePeer := startMTLSParticipantServer(t, pki, rpcAppRogue, partB)
	cfgRogue := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfgRogue.DefaultStepTimeout = 3 * time.Second
	orchRogue := newTestRPCOrchestrator(t, mgrA, cfgRogue,
		saga.WithRPCInvoker(rpcBindingB, newMTLSInvoker(t, pki, rpcAppOrch, srvRoguePeer.url)),
	)
	simpleWf := saga.Workflow{
		Name:    "wf_rpc_sec",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "step_a",
				Kind: saga.StepKindLocal,
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
			},
			{Name: "step_b", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_a"}, Participant: rpcAppB, ExpectedSourceAppID: rpcAppB, RPCBinding: rpcBindingB},
		},
	}
	if err := orchRogue.RegisterWorkflow(simpleWf); err != nil {
		t.Fatal(err)
	}
	instUntrusted, err := orchRogue.Start(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_sec",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-untrusted-" + uuid.NewString(),
		OperationID:     "op-untrusted-peer-" + uuid.NewString(),
		Scope:           scope,
		Input:           []byte(`{"k":1}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	claims, err := orchRogue.ClaimDue(ctx, 10)
	if err != nil || len(claims) == 0 {
		t.Fatalf("claim untrusted test failed: %v", err)
	}
	var uClaim saga.ClaimedSaga
	for _, c := range claims {
		if c.SagaID == instUntrusted.ID {
			uClaim = c
		}
	}
	uBatch, err := orchRogue.PrepareClaimedRPC(ctx, uClaim)
	if err != nil || len(uBatch.Calls) != 1 {
		t.Fatalf("prepare untrusted failed: err=%v calls=%d", err, len(uBatch.Calls))
	}
	uOutcomes := orchRogue.InvokePreparedRPC(ctx, uBatch)
	applyErr := orchRogue.ApplyRPCResults(ctx, uClaim, uOutcomes)
	if !errors.Is(applyErr, saga.ErrUntrustedReply) {
		t.Fatalf("expected ErrUntrustedReply for rogue server cert CN, got %v", applyErr)
	}
	reloadedUntrusted, err := orchRogue.Get(ctx, instUntrusted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reloadedUntrusted.Status != saga.StatusRunning {
		t.Fatalf("untrusted reply must not advance saga to terminal state, got %s", reloadedUntrusted.Status)
	}
	stepBState, ok := reloadedUntrusted.StepByName("step_b")
	if !ok || stepBState.Status == saga.StepApplied || stepBState.ErrorCode != "UNTRUSTED_REPLY" {
		t.Fatalf("expected diagnostic UNTRUSTED_REPLY persisted without applying step, got status=%s code=%s", stepBState.Status, stepBState.ErrorCode)
	}

	// 3) 多实例租约接管 + 数据库锁边界检查（RPC 阻塞期间无 DB 事务，且另一连接 NOWAIT 行锁与无关写入均畅通）
	rpcEntered := make(chan struct{})
	rpcRelease := make(chan struct{})
	var lockChecked atomic.Bool
	var invokerHadNoTx atomic.Bool

	srvB.SetHook(func(ctx context.Context, cmd saga.CommandMessage, w http.ResponseWriter, r *http.Request, next func() (saga.ReplyMessage, error)) bool {
		if strings.HasPrefix(cmd.OperationID, "op-lock-lease-") && cmd.Phase == saga.PhaseForward && lockChecked.CompareAndSwap(false, true) {
			close(rpcEntered)
			select {
			case <-rpcRelease:
			case <-ctx.Done():
				return true
			}
		}
		return false
	})

	rawInv := newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)
	wrappedInv := saga.RPCInvokerFunc(func(callCtx context.Context, inv saga.Invocation) (saga.InvocationResult, error) {
		if _, err := mgrA.TxDB(callCtx); errors.Is(err, tx.ErrNoActiveTx) {
			invokerHadNoTx.Store(true)
		}
		return rawInv.Invoke(callCtx, inv)
	})

	makeLeaseOrch := func() *saga.Orchestrator {
		c := saga.DefaultOrchestratorConfig(rpcAppOrch)
		c.LeaseDuration = 350 * time.Millisecond
		c.DefaultStepTimeout = 3 * time.Second
		c.RetryBackoff = 80 * time.Millisecond
		c.WaitPollInterval = 40 * time.Millisecond
		o := newTestRPCOrchestrator(t, mgrA, c, saga.WithRPCInvoker(rpcBindingB, wrappedInv))
		if err := o.RegisterWorkflow(simpleWf); err != nil {
			t.Fatal(err)
		}
		return o
	}

	orchLease1 := makeLeaseOrch()
	orchLease2 := makeLeaseOrch()
	opLease := "op-lock-lease-" + uuid.NewString()
	instLease, err := orchLease1.Start(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_sec",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opLease,
		OperationID:     opLease,
		Scope:           scope,
		Input:           []byte(`{"k":9}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	claims1, err := orchLease1.ClaimDue(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	var c1 saga.ClaimedSaga
	for _, c := range claims1 {
		if c.SagaID == instLease.ID {
			c1 = c
		}
	}
	if c1.SagaID == "" {
		t.Fatalf("failed to claim %s", instLease.ID)
	}
	batch1, err := orchLease1.PrepareClaimedRPC(ctx, c1)
	if err != nil || len(batch1.Calls) != 1 {
		t.Fatalf("prepare lease1 failed: err=%v calls=%d", err, len(batch1.Calls))
	}

	var staleOutcome saga.RPCCallOutcome
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		c := batch1.Calls[0]
		res, callErr := wrappedInv.Invoke(ctx, c.Invocation)
		staleOutcome = saga.RPCCallOutcome{
			StepName:      c.StepName,
			StepID:        c.StepID,
			Phase:         c.Phase,
			DispatchToken: c.DispatchToken,
			Result:        res,
			Err:           callErr,
		}
	}()

	select {
	case <-rpcEntered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for RPC to enter server")
	}

	// 数据库锁边界核验：独立 sql.Conn 执行 FOR UPDATE NOWAIT 必须立即成功，且可自由写入无关表。
	checkConn, err := sqlDBA.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	txCheck, err := checkConn.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var lockedID string
	if err := txCheck.QueryRowContext(ctx, `SELECT id FROM sys_saga_instance WHERE id = $1 FOR UPDATE NOWAIT`, instLease.ID).Scan(&lockedID); err != nil {
		_ = txCheck.Rollback()
		_ = checkConn.Close()
		t.Fatalf("sys_saga_instance row lock was held across RPC call! NOWAIT failed: %v", err)
	}
	if _, err := txCheck.ExecContext(ctx, `INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES ($1, 'unrelated', 1, 'OK')`, "unrelated-"+uuid.NewString()); err != nil {
		_ = txCheck.Rollback()
		_ = checkConn.Close()
		t.Fatalf("unrelated table write blocked during RPC: %v", err)
	}
	if err := txCheck.Commit(); err != nil {
		t.Fatal(err)
	}
	_ = checkConn.Close()

	// 等待 orchLease1 短租约过期，让 orchLease2 接管并彻底完成该 Saga。
	time.Sleep(450 * time.Millisecond)
	stopLease2 := startRPCRecoveryWorker(t, orchLease2, 40*time.Millisecond)
	doneInst, err := orchLease2.Wait(ctx, instLease.ID)
	if err != nil || doneInst.Status != saga.StatusSucceeded {
		t.Fatalf("orchLease2 takeover failed: err=%v status=%s", err, doneInst.Status)
	}
	stopLease2()

	// 放行陈旧的 orchLease1 RPC 响应，验证其 ApplyRPCResults 被 claim_token Fencing 拒绝（ErrLeaseLost）。
	close(rpcRelease)
	<-callDone
	if !invokerHadNoTx.Load() {
		t.Fatalf("expected invoker ctx to have NO active DB transaction")
	}
	staleErr := orchLease1.ApplyRPCResults(ctx, c1, []saga.RPCCallOutcome{staleOutcome})
	if !errors.Is(staleErr, saga.ErrLeaseLost) {
		t.Fatalf("expected stale orchestrator ApplyRPCResults to return ErrLeaseLost, got %v", staleErr)
	}
	_ = dbA
}

// TestSagaRPCCompensationRetryOwnershipAndTransportMismatch 覆盖：
// 1. 补偿瞬态失败持续重试，未完成前绝不返回 COMPENSATED，最终恢复成功；
// 2. 补偿时发现资源已被后续 V2 并发修改 -> FailCompensation -> MANUAL_REQUIRED，且保留 V2 数据不误删；
// 3. 在途 MESSAGE 实例对应 (workflow_name, workflow_version) 切换为 RPC 时，返回 ErrWorkflowTransportMismatch。
func TestSagaRPCCompensationRetryOwnershipAndTransportMismatch(t *testing.T) {
	pgPrimary, pgSecondary := eventtest.LoadPostgresPair(t)
	_, _, mgrA := openIsolatedSchema(t, pgPrimary, "rpccomp_a")
	dbR, _, mgrR := openIsolatedSchema(t, pgSecondary, "rpccomp_r")

	pki := newEphemeralPKI(t)
	partB := newTestRPCParticipant(t, mgrR, rpcAppB+".scope")
	partC := newTestRPCParticipant(t, mgrR, rpcAppC+".scope")

	type compReq struct {
		ResourceID string `json:"resource_id"`
		Mode       string `json:"mode"` // "transient_retry" | "ownership_v2"
	}

	var bCompAttempts atomic.Int32
	if err := partB.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    "wf_rpc_comp",
		WorkflowVersion: 1,
		StepName:        "step_b",
		Participant:     rpcAppB,
		AllowedCallers:  []string{rpcAppOrch},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			var in compReq
			if err := json.Unmarshal(req.Payload, &in); err != nil {
				return saga.StepOutput{}, err
			}
			txDB, err := mgrR.TxDB(txCtx)
			if err != nil {
				return saga.StepOutput{}, err
			}
			return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1},
				txDB.Exec(`INSERT INTO demo_resource(resource_id, owner_op, version, state) VALUES (?, ?, 1, 'V1')`, in.ResourceID, req.OperationID).Error
		},
		Compensate: func(txCtx context.Context, req saga.CompensateRequest) error {
			var in compReq
			if err := json.Unmarshal(req.OriginalPayload, &in); err != nil {
				return err
			}
			txDB, err := mgrR.TxDB(txCtx)
			if err != nil {
				return err
			}
			if in.Mode == "transient_retry" {
				if bCompAttempts.Add(1) <= 2 {
					return errors.New("temporary downstream lock timeout")
				}
				return txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ? AND version = 1`, in.ResourceID, req.OperationID).Error
			}
			// ownership_v2: 校验资源所有权与版本号，发现已被 V2 覆盖时返回 FailCompensation，绝不误删 V2。
			res := txDB.Exec(`DELETE FROM demo_resource WHERE resource_id = ? AND owner_op = ? AND version = 1`, in.ResourceID, req.OperationID)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return saga.FailCompensation("OWNERSHIP_CONFLICT", "resource modified by concurrent V2 write")
			}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}

	if err := partC.RegisterRPCStep(saga.RPCParticipantStep{
		WorkflowName:    "wf_rpc_comp",
		WorkflowVersion: 1,
		StepName:        "step_c",
		Participant:     rpcAppC,
		AllowedCallers:  []string{rpcAppOrch},
		Execute: func(txCtx context.Context, req saga.ExecuteRequest) (saga.StepOutput, error) {
			var in compReq
			if err := json.Unmarshal(req.Payload, &in); err != nil {
				return saga.StepOutput{}, err
			}
			if in.Mode == "ownership_v2" {
				// 模拟在 C 拒绝前，外部并发请求将 B 创建的资源升级为 V2。
				if err := dbR.Exec(`UPDATE demo_resource SET owner_op = 'concurrent-v2', version = 2, state = 'V2_ACTIVE' WHERE resource_id = ?`, in.ResourceID).Error; err != nil {
					return saga.StepOutput{}, err
				}
			}
			return saga.Rejected("C_REJECT", "trigger compensation"), nil
		},
		Compensate: func(context.Context, saga.CompensateRequest) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	srvB := startMTLSParticipantServer(t, pki, rpcAppB, partB)
	srvC := startMTLSParticipantServer(t, pki, rpcAppC, partC)

	cfg := saga.DefaultOrchestratorConfig(rpcAppOrch)
	cfg.DefaultStepTimeout = 3 * time.Second
	cfg.RetryBackoff = 60 * time.Millisecond
	cfg.WaitPollInterval = 40 * time.Millisecond
	cfg.DefaultMaxCompensateAttempts = 5
	orch := newTestRPCOrchestrator(t, mgrA, cfg,
		saga.WithRPCInvoker(rpcBindingB, newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)),
		saga.WithRPCInvoker(rpcBindingC, newMTLSInvoker(t, pki, rpcAppOrch, srvC.url)),
	)
	if err := orch.RegisterWorkflow(saga.Workflow{
		Name:    "wf_rpc_comp",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "step_a",
				Kind: saga.StepKindLocal,
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
			},
			{Name: "step_b", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_a"}, Participant: rpcAppB, ExpectedSourceAppID: rpcAppB, RPCBinding: rpcBindingB},
			{Name: "step_c", Kind: saga.StepKindRemote, Transport: saga.TransportRPC, DependsOn: []string{"step_b"}, Participant: rpcAppC, ExpectedSourceAppID: rpcAppC, RPCBinding: rpcBindingC},
		},
	}); err != nil {
		t.Fatal(err)
	}

	stop := startRPCRecoveryWorker(t, orch, 40*time.Millisecond)
	defer stop()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	// 1) 补偿前 2 次瞬态失败，第 3 次成功 -> 最终 COMPENSATED
	resRetry := "res-comp-retry-" + uuid.NewString()
	pRetry, _ := json.Marshal(compReq{ResourceID: resRetry, Mode: "transient_retry"})
	opRetry := "op-comp-retry-" + uuid.NewString()
	instRetry, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_comp",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opRetry,
		OperationID:     opRetry,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           pRetry,
	})
	if err != nil || instRetry.Status != saga.StatusCompensated {
		t.Fatalf("transient compensation retry failed: err=%v status=%s lastErr=%s", err, instRetry.Status, instRetry.LastError)
	}
	if bCompAttempts.Load() != 3 || mustCountResource(t, dbR, resRetry) != 0 {
		t.Fatalf("expected 3 compensation attempts and resource deleted, attempts=%d count=%d", bCompAttempts.Load(), mustCountResource(t, dbR, resRetry))
	}

	// 2) 资源并发 V2 修改 -> MANUAL_REQUIRED 且 V2 数据完好保留
	resV2 := "res-comp-v2-" + uuid.NewString()
	pV2, _ := json.Marshal(compReq{ResourceID: resV2, Mode: "ownership_v2"})
	opV2 := "op-comp-v2-" + uuid.NewString()
	instV2, err := orch.StartAndWait(ctx, saga.StartRequest{
		WorkflowName:    "wf_rpc_comp",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opV2,
		OperationID:     opV2,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           pV2,
	})
	if err != nil || instV2.Status != saga.StatusManualRequired {
		t.Fatalf("expected MANUAL_REQUIRED on ownership conflict, got err=%v status=%s", err, instV2.Status)
	}
	owner, ver, state := mustResourceState(t, dbR, resV2)
	if owner != "concurrent-v2" || ver != 2 || state != "V2_ACTIVE" {
		t.Fatalf("concurrent V2 data was corrupted: owner=%s ver=%d state=%s", owner, ver, state)
	}
	stop()

	// 3) 兼容校验：同一 (workflow_name, workflow_version) 在途 MESSAGE 实例切换为 RPC 必须返回 ErrWorkflowTransportMismatch
	outboxA, _ := newTestOutbox(t, mgrA, rpcAppOrch, sagaTestDescriptors()...)
	orchMsg, err := saga.NewOrchestrator(mgrA, outboxA, saga.DefaultOrchestratorConfig(rpcAppOrch))
	if err != nil {
		t.Fatal(err)
	}
	if err := orchMsg.RegisterWorkflow(saga.Workflow{
		Name:    "wf_compat_switch",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "step_a",
				Kind: saga.StepKindLocal,
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
			},
			{
				Name:                "step_b",
				Kind:                saga.StepKindRemote,
				DependsOn:           []string{"step_a"},
				Participant:         rpcAppB,
				ExpectedSourceAppID: rpcAppB,
				CommandEventType:    cmdEventB,
				ReplyEventType:      replyEventB,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	opCompat := "op-compat-msg-" + uuid.NewString()
	inFlightMsg, err := orchMsg.Start(ctx, saga.StartRequest{
		WorkflowName:    "wf_compat_switch",
		WorkflowVersion: 1,
		IdempotencyKey:  "idem-" + opCompat,
		OperationID:     opCompat,
		Scope:           event.TenantScope(rpcTenantID),
		Input:           []byte(`{"x":1}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	orchSwitched := newTestRPCOrchestrator(t, mgrA, saga.DefaultOrchestratorConfig(rpcAppOrch),
		saga.WithRPCInvoker(rpcBindingB, newMTLSInvoker(t, pki, rpcAppOrch, srvB.url)),
	)
	if err := orchSwitched.RegisterWorkflow(saga.Workflow{
		Name:    "wf_compat_switch",
		Version: 1,
		Steps: []saga.StepSpec{
			{
				Name: "step_a",
				Kind: saga.StepKindLocal,
				LocalExecute: func(context.Context, saga.LocalStepRequest) (saga.StepOutput, error) {
					return saga.StepOutput{Ownership: saga.OwnershipCreated, ResourceVersion: 1}, nil
				},
				LocalCompensate: func(context.Context, saga.LocalCompensateRequest) error { return nil },
			},
			{
				Name:                "step_b",
				Kind:                saga.StepKindRemote,
				Transport:           saga.TransportRPC,
				DependsOn:           []string{"step_a"},
				Participant:         rpcAppB,
				ExpectedSourceAppID: rpcAppB,
				RPCBinding:          rpcBindingB,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	dbA, err := mgrA.DB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := dbA.Exec(`UPDATE sys_saga_instance SET next_wake_at = NOW() - INTERVAL '1 second', locked_until = NULL WHERE id = ?`, inFlightMsg.ID).Error; err != nil {
		t.Fatal(err)
	}
	claimsSwitch, err := orchSwitched.ClaimDue(ctx, 10)
	if err != nil || len(claimsSwitch) == 0 {
		t.Fatalf("claim in-flight message saga failed: err=%v len=%d", err, len(claimsSwitch))
	}
	var swClaim saga.ClaimedSaga
	for _, c := range claimsSwitch {
		if c.SagaID == inFlightMsg.ID {
			swClaim = c
		}
	}
	if swClaim.SagaID == "" {
		t.Fatalf("did not claim in-flight message saga %s", inFlightMsg.ID)
	}
	if _, err := orchSwitched.PrepareClaimedRPC(ctx, swClaim); !errors.Is(err, saga.ErrWorkflowTransportMismatch) {
		t.Fatalf("expected ErrWorkflowTransportMismatch when switching in-flight MESSAGE workflow to RPC, got %v", err)
	}
}
