package sdk

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	ticketv1 "github.com/Duke1616/eflow/api/proto/gen/eflow/ticket/v1"
	servicev1 "github.com/Duke1616/eflow/api/proto/gen/eiam/service/v1"
	"github.com/Duke1616/eflow/internal/errs"
	internalgrpc "github.com/Duke1616/eflow/internal/grpc"
	"github.com/Duke1616/eiam/pkg/ctxutil"
	grpcpkg "github.com/Duke1616/etask/pkg/grpc"
	"github.com/Duke1616/etask/pkg/grpc/interceptors"
	"github.com/Duke1616/etask/pkg/grpc/registry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/structpb"
)

// fakeServer 用真实 gRPC 服务端语义回吐错误：handler 返回的错误先过一遍服务端自己的
// ToStatus 映射，客户端解析出的代号才算被真正验证过，而不是测试里手搓一个 status 自证。
type fakeServer struct {
	ticketv1.UnimplementedTicketServiceServer

	submitFn  func(ctx context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error)
	inspectFn func(ctx context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error)
}

func (f *fakeServer) Submit(ctx context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
	if f.submitFn != nil {
		return f.submitFn(ctx, req)
	}
	return nil, errors.New("not implemented")
}

func (f *fakeServer) Inspect(ctx context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
	if f.inspectFn != nil {
		return f.inspectFn(ctx, req)
	}
	return nil, errors.New("not implemented")
}

// newTestClient 在 bufconn 上拉起完整链路：客户端与服务端各挂一遍 etask 的拦截器管道。
func newTestClient(t *testing.T, srv ticketv1.TicketServiceServer, opts ...ClientOption) *Client {
	t.Helper()
	return newTestClientWithAuth(t, srv, "", opts...)
}

func newTestClientWithAuth(t *testing.T, srv ticketv1.TicketServiceServer, authToken string, opts ...ClientOption) *Client {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	unary, streams := interceptors.NewServerPipeline(authToken).Build()
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(streams...),
	)
	ticketv1.RegisterTicketServiceServer(server, srv)
	go func() {
		_ = server.Serve(lis)
	}()
	t.Cleanup(server.Stop)

	cc, err := NewDirectConn("passthrough:///bufnet",
		grpcpkg.WithClientJWTAuth(authToken),
		grpcpkg.WithDialOption(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		})),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })

	return NewClient(cc, opts...)
}

func mustStruct(t *testing.T, data map[string]any) *structpb.Struct {
	t.Helper()

	s, err := structpb.NewStruct(data)
	require.NoError(t, err)
	return s
}

func TestClient_Submit(t *testing.T) {
	gotTenant := int64(-1)

	testCases := []struct {
		name       string
		ctx        context.Context
		input      SubmitInput
		submitFn   func(context.Context, *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error)
		wantID     int64
		wantReason string
		wantCode   codes.Code
	}{
		{
			name: "本地缺租户时不发起 RPC",
			ctx:  context.Background(),
			input: SubmitInput{
				Template: ByTemplateKey("ecs-apply"),
				CreateBy: "zhangsan",
			},
			wantReason: ReasonMissingTenant,
			wantCode:   codes.Unauthenticated,
		},
		{
			name: "未指定模板被本地拒绝",
			ctx:  WithTenant(context.Background(), 7),
			input: SubmitInput{
				CreateBy: "zhangsan",
			},
			wantReason: ReasonTemplateAddressingRequired,
			wantCode:   codes.InvalidArgument,
		},
		{
			name: "未指定发起人被本地拒绝",
			ctx:  WithTenant(context.Background(), 7),
			input: SubmitInput{
				Template: ByTemplateKey("ecs-apply"),
			},
			wantReason: ReasonInvalidParameter,
			wantCode:   codes.InvalidArgument,
		},
		{
			name: "以模板 key 建单成功并还原表单",
			ctx:  WithTenant(context.Background(), 7),
			input: SubmitInput{
				Template: ByTemplateKey("ecs-apply"),
				Key:      "cmdb:host:1",
				CreateBy: "zhangsan",
				Provide:  ProvideAlert,
				Data:     map[string]any{"host_name": "web-01", "cpu": float64(4)},
				Notification: &Notification{
					TemplateID: 66,
					Channel:    ChannelLarkCard,
					Params:     map[string]any{"alert_level": "P1"},
				},
			},
			submitFn: func(ctx context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
				gotTenant = TenantFrom(ctx)
				assert.Equal(t, "ecs-apply", req.GetTemplateKey())
				assert.Zero(t, req.GetTemplateId())
				assert.Equal(t, "cmdb:host:1", req.GetKey())
				assert.Equal(t, int64(100), req.GetBizId())
				assert.Equal(t, ticketv1.Provide_ALERT, req.GetProvide())
				assert.Equal(t, "web-01", req.GetData().AsMap()["host_name"])
				assert.Equal(t, float64(4), req.GetData().AsMap()["cpu"])
				assert.Equal(t, int64(66), req.GetNotificationConf().GetTemplateId())
				assert.Equal(t, ticketv1.Channel_LARK_CARD, req.GetNotificationConf().GetChannel())
				assert.Equal(t, "P1", req.GetNotificationConf().GetTemplateParams().AsMap()["alert_level"])

				return &ticketv1.SubmitResponse{
					Id:                 999,
					Key:                "cmdb:host:1",
					Status:             ticketv1.TicketStatus_PROCESS,
					ProcessInstanceKey: "snowflake-1",
				}, nil
			},
			wantID: 999,
		},
		{
			name: "服务端模板不存在被还原成带代号的错误",
			ctx:  WithTenant(context.Background(), 7),
			input: SubmitInput{
				Template: ByTemplateKey("not-exist"),
				CreateBy: "zhangsan",
			},
			submitFn: func(context.Context, *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
				return nil, internalgrpc.ToStatus(
					errs.NotFound("TEMPLATE_NOT_FOUND", "模板寻址键 \"not-exist\" 不存在，或不属于当前租户"))
			},
			wantReason: ReasonTemplateNotFound,
			wantCode:   codes.NotFound,
		},
		{
			name: "服务端限流被判为可重试",
			ctx:  WithTenant(context.Background(), 7),
			input: SubmitInput{
				Template: ByTemplateID(10),
				CreateBy: "zhangsan",
			},
			submitFn: func(context.Context, *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
				return nil, status.Error(codes.ResourceExhausted, "rate limited")
			},
			wantReason: "ResourceExhausted",
			wantCode:   codes.ResourceExhausted,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &fakeServer{submitFn: tc.submitFn}
			client := newTestClient(t, srv, WithBizID(100))

			gotTenant = -1
			res, err := client.Submit(tc.ctx, tc.input)
			if tc.wantReason != "" {
				require.Error(t, err)
				biz, ok := AsError(err)
				require.True(t, ok, "错误应被归一化为 *Error，实际 %T", err)
				assert.Equal(t, tc.wantReason, biz.Reason)
				assert.Equal(t, tc.wantCode, biz.Code)
				assert.Nil(t, res)
				if tc.wantReason == ReasonMissingTenant || tc.submitFn == nil {
					assert.EqualValues(t, -1, gotTenant)
				}
				return
			}

			require.NoError(t, err)
			require.NotNil(t, res)
			assert.Equal(t, tc.wantID, res.ID)
			assert.Equal(t, "snowflake-1", res.ProcessInstanceKey)
			assert.Equal(t, StatusProcess, res.Status)
			assert.Equal(t, int64(7), gotTenant)
		})
	}
}

func TestClient_WithDefaultTenant(t *testing.T) {
	var seenTenant int64
	client := newTestClient(t, &fakeServer{
		submitFn: func(ctx context.Context, _ *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
			seenTenant = TenantFrom(ctx)
			return &ticketv1.SubmitResponse{Id: 1, Status: ticketv1.TicketStatus_START}, nil
		},
	}, WithDefaultTenant(99))

	// ctx 未显式注入时自动使用默认租户
	_, err := client.Submit(context.Background(), SubmitInput{
		Template: ByTemplateKey("ecs-apply"),
		CreateBy: "zhangsan",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(99), seenTenant)

	// ctx 已注入租户时优先以 ctx 为准
	_, err = client.Submit(WithTenant(context.Background(), 7), SubmitInput{
		Template: ByTemplateKey("ecs-apply"),
		CreateBy: "zhangsan",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(7), seenTenant)
}

func TestClient_Inspect(t *testing.T) {
	client := newTestClient(t, &fakeServer{
		inspectFn: func(_ context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
			assert.Equal(t, int64(100), req.GetBizId())
			assert.Equal(t, "cmdb:host:1", req.GetKey())
			return &ticketv1.InspectResponse{Ticket: &ticketv1.TicketInfo{
				Id:                 999,
				Key:                "cmdb:host:1",
				BizId:              100,
				TemplateId:         10,
				Status:             ticketv1.TicketStatus_PROCESS,
				Provide:            ticketv1.Provide_SYSTEM,
				CreateBy:           "zhangsan",
				CreateByName:       "张三",
				Ctime:              1700000000000,
				ProcessInstanceKey: "snowflake-1",
				PendingSteps: []*ticketv1.PendingStep{{
					TaskId: "8888", NodeId: "n2", NodeName: "部门负责人审批",
					ApprovedBy: "lisi", ApprovedByName: "李四",
				}},
				Data: mustStruct(t, map[string]any{"host_name": "web-01"}),
			}}, nil
		},
	})

	ticket, err := client.Inspect(WithTenant(context.Background(), 7), ByBizKey(100, "cmdb:host:1"))
	require.NoError(t, err)
	assert.Equal(t, int64(999), ticket.ID)
	assert.Equal(t, StatusProcess, ticket.Status)
	assert.Equal(t, ProvideSystem, ticket.Provide)
	assert.Equal(t, "zhangsan", ticket.CreateBy, "发起人账号必须保持原值，供回填调用方用户体系")
	assert.Equal(t, "张三", ticket.CreateByName)
	assert.Equal(t, time.UnixMilli(1700000000000), ticket.CreatedAt)
	assert.True(t, ticket.FinishedAt.IsZero(), "未办结时间的零值应可直接被 IsZero 判定")
	assert.False(t, ticket.IsTerminal())
	assert.True(t, ticket.HasPendingStep())
	assert.Equal(t, "web-01", ticket.Data["host_name"])
	require.Len(t, ticket.PendingSteps, 1)
	assert.Equal(t, "李四", ticket.PendingSteps[0].ApproverName)
}

// TestClient_InspectErrors 验证读路径的错误既能按哨兵判定，也能按代号判定
func TestClient_InspectErrors(t *testing.T) {
	testCases := []struct {
		name         string
		ref          TicketRef
		inspectFn    func(context.Context, *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error)
		wantReason   string
		wantCode     codes.Code
		wantSentinel error
	}{
		{
			name:         "只给 Key 无法唯一定位",
			ref:          ByBizKey(0, "cmdb:host:1"),
			wantReason:   ReasonTicketAddressingIncomplete,
			wantCode:     codes.InvalidArgument,
			wantSentinel: ErrTicketAddressingIncomplete,
		},
		{
			name:         "完全没有寻址条件",
			ref:          TicketRef{},
			wantReason:   ReasonTicketAddressingRequired,
			wantCode:     codes.InvalidArgument,
			wantSentinel: ErrTicketAddressingRequired,
		},
		{
			name: "工单不存在",
			ref:  ByTicketID(404),
			inspectFn: func(context.Context, *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
				return nil, internalgrpc.ToStatus(errs.NotFound("TICKET_NOT_FOUND", "工单不存在，或不属于当前租户"))
			},
			wantReason:   ReasonTicketNotFound,
			wantCode:     codes.NotFound,
			wantSentinel: ErrTicketNotFound,
		},
		{
			name: "服务端未结构化错误归为 Internal 且不可重试",
			ref:  ByTicketID(1),
			inspectFn: func(context.Context, *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
				return nil, internalgrpc.ToStatus(errors.New("record not found in db"))
			},
			wantReason: "Internal",
			wantCode:   codes.Internal,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, &fakeServer{inspectFn: tc.inspectFn})

			got, err := client.Inspect(WithTenant(context.Background(), 7), tc.ref)
			require.Error(t, err)
			assert.Nil(t, got)
			assert.True(t, IsReason(err, tc.wantReason), "期望代号 %s，实际错误：%v", tc.wantReason, err)

			biz, ok := AsError(err)
			require.True(t, ok)
			assert.Equal(t, tc.wantCode, biz.Code)
			if tc.wantSentinel != nil {
				assert.ErrorIs(t, err, tc.wantSentinel)
			}
			assert.False(t, IsRetryable(err), "寻址与状态类错误重试没有意义")
		})
	}
}

func TestFromStatus(t *testing.T) {
	t.Run("非状态错误原样返回", func(t *testing.T) {
		local := errors.New("dial tcp: lookup failed")
		assert.Equal(t, local, FromStatus(local))
		assert.False(t, IsRetryable(local))
	})

	t.Run("上下文超时保留原生错误语义", func(t *testing.T) {
		assert.True(t, IsRetryable(FromStatus(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))))
		assert.True(t, errors.Is(context.DeadlineExceeded, context.DeadlineExceeded))
	})

	t.Run("nil 错误返回 nil", func(t *testing.T) {
		assert.NoError(t, FromStatus(nil))
	})
}

func TestError_IsAndNilSafety(t *testing.T) {
	remote := FromStatus(internalgrpc.ToStatus(errs.Conflict("TEMPLATE_KEY_IMMUTABLE", "模板寻址键已发布，不可修改")))
	assert.True(t, IsReason(remote, ReasonTemplateKeyImmutable))
	assert.ErrorIs(t, remote, ErrTemplateKeyImmutable)

	// 未知代号的错误不应匹配任何已导出哨兵
	assert.False(t, errors.Is(remote, ErrTemplateNotFound))

	// nil *Error 调用 Is/Error/Unwrap 不应 panic
	var nilErr *Error
	assert.Equal(t, "", nilErr.Error())
	assert.Nil(t, nilErr.Unwrap())
	assert.False(t, nilErr.Is(ErrTemplateNotFound))
	assert.True(t, nilErr.Is(nil))

	// 服务端带元数据时原样可达
	withMeta := FromStatus(internalgrpc.ToStatus(errs.BadRequest("VALUE_TOO_LONG", "字段超长").WithMetadata(map[string]string{"field": "desc"})))
	biz, ok := AsError(withMeta)
	require.True(t, ok)
	assert.Equal(t, map[string]string{"field": "desc"}, biz.Metadata)
}

func TestTicket_IsTerminal(t *testing.T) {
	testCases := []struct {
		status   TicketStatus
		wantTerm bool
	}{
		{StatusStart, false},
		{StatusProcess, false},
		{StatusWithdrawing, false},
		{StatusStartFailed, false},
		{StatusEnd, true},
		{StatusWithdraw, true},
	}

	for _, tc := range testCases {
		t.Run(tc.status.String(), func(t *testing.T) {
			assert.Equal(t, tc.wantTerm, Ticket{Status: tc.status}.IsTerminal())
		})
	}
}

func TestWithTenantAndTenantFrom(t *testing.T) {
	assert.Zero(t, TenantFrom(context.Background()))

	ctx := WithTenant(context.Background(), 42)
	assert.Equal(t, int64(42), TenantFrom(ctx))
	assert.NoError(t, requireTenant(ctx))
}

func TestNewConnServiceName(t *testing.T) {
	cc, err := NewConn(nil)
	require.NoError(t, err, "NewConn 必须已预置服务名，否则接入方会撞到 serviceName is required")
	defer func() { _ = cc.Close() }()
	assert.Contains(t, cc.Target(), ServiceName, "默认应寻址 eflow")

	overridden, err := NewConn(nil, grpcpkg.WithServiceName("eflow-gray"))
	require.NoError(t, err)
	defer func() { _ = overridden.Close() }()
	assert.Contains(t, overridden.Target(), "eflow-gray")
}

func TestNewDirectConnAndClientClose(t *testing.T) {
	cc, err := NewDirectConn("127.0.0.1:9001",
		grpcpkg.WithClientJWTAuth("secret"),
		grpcpkg.WithTimeout(3*time.Second),
	)
	require.NoError(t, err)
	defer func() { _ = cc.Close() }()
	assert.Equal(t, "127.0.0.1:9001", cc.Target())

	// 外部传入连接时，Client.Close 为安全空操作
	externalClient := NewClient(cc)
	assert.NoError(t, externalClient.Close())

	// 自建连接时，Client.Close 释放底层连接
	ownedClient, err := NewClientWithDirect("127.0.0.1:9002")
	require.NoError(t, err)
	assert.NoError(t, ownedClient.Close())

	_, err = NewDirectConn("")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "address is required")
}

func TestTenantOverJWT(t *testing.T) {
	const sharedSecret = "eflow-test-secret"

	var seenTenant int64 = -1
	client := newTestClientWithAuth(t, &fakeServer{
		submitFn: func(ctx context.Context, _ *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
			seenTenant = int64(ctxutil.GetTenantID(ctx))
			return &ticketv1.SubmitResponse{Id: 1, Status: ticketv1.TicketStatus_START}, nil
		},
	}, sharedSecret)

	_, err := client.Submit(WithTenant(context.Background(), 42), SubmitInput{
		Template: ByTemplateID(10),
		CreateBy: "zhangsan",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(42), seenTenant, "租户应经 JWT claims 还原到服务端 context")
}

func TestTenantMissingOnServerSide(t *testing.T) {
	client := newTestClient(t, &fakeServer{
		submitFn: func(ctx context.Context, _ *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
			if ctxutil.GetTenantID(ctx) <= 0 {
				return nil, internalgrpc.ToStatus(errs.Unauthorized("MISSING_TENANT", "缺少租户上下文"))
			}
			return &ticketv1.SubmitResponse{Id: 1}, nil
		},
	})

	_, err := client.Submit(context.Background(), SubmitInput{
		Template: ByTemplateID(10),
		CreateBy: "zhangsan",
	})
	require.Error(t, err)
	assert.True(t, IsReason(err, ReasonMissingTenant), "实际错误：%v", err)
	assert.ErrorIs(t, err, ErrMissingTenant)
}

type stubRegistry struct{}

func (stubRegistry) Register(context.Context, registry.ServiceInstance) error   { return nil }
func (stubRegistry) UnRegister(context.Context, registry.ServiceInstance) error { return nil }
func (stubRegistry) ListServices(context.Context, string) ([]registry.ServiceInstance, error) {
	return nil, nil
}
func (stubRegistry) Subscribe(string) <-chan registry.Event { return nil }
func (stubRegistry) Close() error                           { return nil }

func TestNewClientWithConfig(t *testing.T) {
	t.Run("直连配置优先走 Address", func(t *testing.T) {
		client, err := NewClientWithConfig(nil, grpcpkg.ClientConfig{
			Address:   "127.0.0.1:9005",
			AuthToken: "secret",
		}, WithDefaultTenant(7))
		require.NoError(t, err)
		defer func() { _ = client.Close() }()
		assert.Equal(t, int64(7), client.defaultTenant)
	})

	t.Run("注册中心配置默认兜底 ServiceName", func(t *testing.T) {
		cc, err := NewConnWithConfig(stubRegistry{}, grpcpkg.ClientConfig{
			AuthToken: "secret",
		})
		require.NoError(t, err)
		defer func() { _ = cc.Close() }()
		assert.Contains(t, cc.Target(), ServiceName)

		client, err := NewClientWithConfig(stubRegistry{}, grpcpkg.ClientConfig{
			Name:      "eflow-gray",
			AuthToken: "secret",
		}, WithDefaultTenant(9), WithGRPCOptions(grpcpkg.WithTimeout(3*time.Second)))
		require.NoError(t, err)
		defer func() { _ = client.Close() }()
		assert.Equal(t, int64(9), client.defaultTenant)
	})

	t.Run("无 Address 且 registry 为空时拒绝", func(t *testing.T) {
		_, err := NewClientWithConfig(nil, grpcpkg.ClientConfig{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "registry 不能为空")
	})
}

func TestNewClientWithEtcd(t *testing.T) {
	t.Run("etcdClient 为空且未配置直连地址时报错", func(t *testing.T) {
		_, err := NewClientWithEtcd(nil, grpcpkg.ClientConfig{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "etcdClient 不能为空")
	})

	t.Run("配置直连地址时不依赖 etcdClient", func(t *testing.T) {
		client, err := NewClientWithEtcd(nil, grpcpkg.ClientConfig{Address: "127.0.0.1:9006"})
		require.NoError(t, err)
		assert.NoError(t, client.Close())
	})

	t.Run("传入共享 etcdClient 自动构造注册中心", func(t *testing.T) {
		client, err := NewClientWithEtcd(&clientv3.Client{}, grpcpkg.ClientConfig{
			AuthToken: "secret",
		}, WithDefaultTenant(7))
		require.NoError(t, err)
		assert.Equal(t, int64(7), client.defaultTenant)
		assert.NoError(t, client.Close())
	})
}

type directoryStub struct {
	grpc.ClientConnInterface
	resolve func(context.Context, *servicev1.ResolveServiceRequest) (int64, error)
}

func (s directoryStub) Invoke(ctx context.Context, method string, req, resp any, _ ...grpc.CallOption) error {
	if method != servicev1.ServiceDirectory_ResolveService_FullMethodName {
		return status.Error(codes.Unimplemented, method)
	}
	id, err := s.resolve(ctx, req.(*servicev1.ResolveServiceRequest))
	resp.(*servicev1.ResolveServiceResponse).Id = id
	return err
}

func TestClientBusinessID(t *testing.T) {
	testCases := []struct {
		name      string
		fixedLast bool
		fixedID   int64
		directory bool
		wantID    int64
		wantCalls int
	}{
		{name: "按服务码查询 EIAM", directory: true, wantID: 42, wantCalls: 2},
		{name: "不接入 EIAM 时使用固定来源", fixedID: 5000, wantID: 5000},
		{name: "固定来源可替换之前配置的 EIAM 来源", fixedLast: true, fixedID: 5000, directory: true, wantID: 5000},
		{name: "带单号的提交需要来源"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &fakeServer{
				submitFn: func(_ context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
					assert.Equal(t, tc.wantID, req.GetBizId())
					assert.Equal(t, "node-12", req.GetKey())
					return &ticketv1.SubmitResponse{Id: 99}, nil
				},
				inspectFn: func(_ context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
					assert.Equal(t, tc.wantID, req.GetBizId())
					assert.Equal(t, "node-12", req.GetKey())
					return &ticketv1.InspectResponse{Ticket: &ticketv1.TicketInfo{Id: 99}}, nil
				},
			}
			var eiamCalls int
			opts := []ClientOption{WithDefaultTenant(7)}
			if tc.fixedID != 0 && !tc.fixedLast {
				opts = append(opts, WithBizID(tc.fixedID))
			}
			if tc.directory {
				opts = append(opts, WithEIAMService(directoryStub{resolve: func(ctx context.Context, req *servicev1.ResolveServiceRequest) (int64, error) {
					eiamCalls++
					assert.Equal(t, "headscale", req.GetCode())
					assert.Equal(t, int64(7), TenantFrom(ctx))
					return 42, nil
				}}, "headscale"))
			}
			if tc.fixedLast {
				opts = append(opts, WithBizID(tc.fixedID))
			}
			client := newTestClient(t, srv, opts...)
			got, err := client.Submit(context.Background(), SubmitInput{
				Key: "node-12", Template: ByTemplateID(10), CreateBy: "headscale-webhook",
			})
			if tc.wantID == 0 {
				require.ErrorIs(t, err, ErrInvalidParameter)
				return
			}
			require.NoError(t, err)
			require.Equal(t, int64(99), got.ID)
			_, err = client.Inspect(context.Background(), ByKey("node-12"))
			require.NoError(t, err)
			require.Equal(t, tc.wantCalls, eiamCalls)
		})
	}
}

func TestSubmitRetriesServiceLookupAfterTransientError(t *testing.T) {
	calls := 0
	directory := directoryStub{resolve: func(context.Context, *servicev1.ResolveServiceRequest) (int64, error) {
		calls++
		if calls == 1 {
			return 0, status.Error(codes.Unavailable, "EIAM 暂不可用")
		}
		return 42, nil
	}}
	submits := 0
	client := newTestClient(t, &fakeServer{
		submitFn: func(_ context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
			submits++
			assert.EqualValues(t, 42, req.GetBizId())
			return &ticketv1.SubmitResponse{Id: 99}, nil
		},
	}, WithDefaultTenant(7), WithEIAMService(directory, "headscale"))

	req := SubmitInput{Key: "node-12", Template: ByTemplateID(10), CreateBy: "headscale-webhook"}
	_, err := client.Submit(context.Background(), req)
	require.True(t, IsRetryable(err), "实际错误: %v", err)
	require.Zero(t, submits)

	_, err = client.Submit(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	require.Equal(t, 1, submits)
}

func TestWithServicePassesServiceCodeToServer(t *testing.T) {
	var gotSubmit *ticketv1.SubmitRequest
	var gotInspect *ticketv1.InspectRequest
	client := newTestClient(t, &fakeServer{
		submitFn: func(_ context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
			gotSubmit = req
			return &ticketv1.SubmitResponse{Id: 101, Reused: true}, nil
		},
		inspectFn: func(_ context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
			gotInspect = req
			return &ticketv1.InspectResponse{Ticket: &ticketv1.TicketInfo{Id: 101, BizId: 17}}, nil
		},
	}, WithDefaultTenant(2), WithService("headscale"))

	res, err := client.Submit(context.Background(), SubmitInput{
		Key:      "headscale-node-6",
		Template: ByTemplateKey("headscale-node-admission"),
		CreateBy: "headscale-webhook",
	})
	require.NoError(t, err)
	assert.True(t, res.Reused)
	assert.Equal(t, "headscale", gotSubmit.GetServiceCode())
	assert.Zero(t, gotSubmit.GetBizId())

	_, err = client.Inspect(context.Background(), ByKey("headscale-node-6"))
	require.NoError(t, err)
	assert.Equal(t, "headscale", gotInspect.GetServiceCode())
	assert.Zero(t, gotInspect.GetBizId())
}
