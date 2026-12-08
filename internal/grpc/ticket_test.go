package grpc

import (
	"context"
	"errors"
	"testing"

	ticketv1 "github.com/Duke1616/eflow/api/proto/gen/eflow/ticket/v1"
	servicev1 "github.com/Duke1616/eflow/api/proto/gen/eiam/service/v1"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	templateSvc "github.com/Duke1616/eflow/internal/service/template"
	ticketSvc "github.com/Duke1616/eflow/internal/service/ticket"
	"github.com/Duke1616/eiam/pkg/ctxutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

type mockTicketService struct {
	ticketSvc.Service
	createBizTicketFn func(ctx context.Context, ticket domain.Ticket) (domain.Ticket, bool, error)
}

func (m *mockTicketService) CreateBizTicket(ctx context.Context, ticket domain.Ticket) (domain.Ticket, bool, error) {
	if m.createBizTicketFn != nil {
		return m.createBizTicketFn(ctx, ticket)
	}
	return domain.Ticket{}, false, errors.New("not implemented")
}

type mockTemplateService struct {
	templateSvc.Service
	resolveTemplateFn func(ctx context.Context, id int64, key string) (domain.Template, error)
}

func (m *mockTemplateService) ResolveTemplate(ctx context.Context, id int64, key string) (domain.Template, error) {
	if m.resolveTemplateFn != nil {
		return m.resolveTemplateFn(ctx, id, key)
	}
	return domain.Template{}, errors.New("not implemented")
}

type mockQueryService struct {
	ticketSvc.QueryService
	traceTicketFn func(ctx context.Context, ticketID, bizID int64, key string) (domain.TicketTrace, error)
}

func (m *mockQueryService) TraceTicket(ctx context.Context, ticketID, bizID int64, key string) (domain.TicketTrace, error) {
	if m.traceTicketFn != nil {
		return m.traceTicketFn(ctx, ticketID, bizID, key)
	}
	return domain.TicketTrace{}, errors.New("not implemented")
}

// tenantCtx 构造带租户上下文的调用环境。
// gRPC 入口对缺租户请求是直接拒绝的，故成功用例必须显式带租户，避免测试默默依赖兜底行为
func tenantCtx() context.Context {
	return ctxutil.WithTenantID(context.Background(), 7)
}

// requireStatus 断言错误已收敛为带业务代号的结构化 gRPC 状态。
// 只断言文案会让错误契约退化成字符串匹配——文案是最好改的部分，改了调用方的分支就静默失效
func requireStatus(t *testing.T, err error, want codes.Code, wantReason string) {
	t.Helper()

	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "错误必须是结构化 gRPC 状态，实际类型 %T: %v", err, err)
	assert.Equal(t, want, st.Code())
	if wantReason != "" {
		reason, _ := reasonFromDetails(st)
		assert.Equal(t, wantReason, reason)
	}
}

func TestTicketServer_Submit(t *testing.T) {
	newRequest := func() *ticketv1.SubmitRequest {
		return &ticketv1.SubmitRequest{
			TemplateId: 10,
			CreateBy:   "zhangsan",
			BizSource:  &ticketv1.SubmitRequest_BizId{BizId: 100},
			Key:        "fetcher:batch:100",
		}
	}
	okResolve := func(tpl domain.Template) func(context.Context, int64, string) (domain.Template, error) {
		return func(context.Context, int64, string) (domain.Template, error) { return tpl, nil }
	}

	testCases := []struct {
		name       string
		ctx        context.Context
		req        *ticketv1.SubmitRequest
		mockTicket func() *mockTicketService
		mockTpl    func() *mockTemplateService
		wantID     int64
		wantStatus codes.Code
		wantReason string
	}{
		{
			name:       "nil 请求被判为参数错误",
			ctx:        tenantCtx(),
			req:        nil,
			mockTicket: func() *mockTicketService { return &mockTicketService{} },
			mockTpl:    func() *mockTemplateService { return &mockTemplateService{} },
			wantStatus: codes.InvalidArgument,
			wantReason: "INVALID_PARAMETER",
		},
		{
			name:       "缺少租户上下文时在业务前被拦截",
			ctx:        context.Background(),
			req:        newRequest(),
			mockTicket: func() *mockTicketService { return &mockTicketService{} },
			mockTpl:    func() *mockTemplateService { return &mockTemplateService{} },
			wantStatus: codes.Unauthenticated,
			wantReason: "MISSING_TENANT",
		},
		{
			name: "缺少 create_by 被判为参数错误",
			ctx:  tenantCtx(),
			req: func() *ticketv1.SubmitRequest {
				req := newRequest()
				req.CreateBy = ""
				return req
			}(),
			mockTicket: func() *mockTicketService { return &mockTicketService{} },
			mockTpl:    func() *mockTemplateService { return &mockTemplateService{} },
			wantStatus: codes.InvalidArgument,
			wantReason: "INVALID_PARAMETER",
		},
		{
			name: "通过 template_id 成功创建工单",
			ctx:  tenantCtx(),
			req: func() *ticketv1.SubmitRequest {
				req := newRequest()
				req.Data = func() *structpb.Struct {
					s, _ := structpb.NewStruct(map[string]any{"task_name": "拉取测试"})
					return s
				}()
				return req
			}(),
			mockTicket: func() *mockTicketService {
				return &mockTicketService{
					createBizTicketFn: func(_ context.Context, ticket domain.Ticket) (domain.Ticket, bool, error) {
						assert.Equal(t, int64(10), ticket.TemplateId)
						assert.Equal(t, int64(30), ticket.WorkflowId)
						assert.Equal(t, "zhangsan", ticket.CreateBy)
						assert.Equal(t, int64(100), ticket.BizID)
						assert.Equal(t, "fetcher:batch:100", ticket.Key)
						assert.Equal(t, "拉取测试", ticket.Data["task_name"])
						assert.Equal(t, domain.START, ticket.Status)
						return domain.Ticket{Id: 999, Key: ticket.Key, Status: domain.START}, true, nil
					},
				}
			},
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{
					resolveTemplateFn: func(_ context.Context, id int64, key string) (domain.Template, error) {
						assert.Equal(t, int64(10), id)
						assert.Empty(t, key)
						return domain.Template{Id: 10, WorkflowId: 30}, nil
					},
				}
			},
			wantID: 999,
		},
		{
			name: "通过 template_key 寻址时回填解析出的模板主键",
			ctx:  tenantCtx(),
			req: func() *ticketv1.SubmitRequest {
				req := newRequest()
				req.TemplateId = 0
				req.TemplateKey = "ecs-apply"
				return req
			}(),
			mockTicket: func() *mockTicketService {
				return &mockTicketService{
					createBizTicketFn: func(_ context.Context, ticket domain.Ticket) (domain.Ticket, bool, error) {
						// 关键契约：以 key 建单时请求里没有 template_id，工单必须挂到解析出的真实模板上
						assert.Equal(t, int64(2001), ticket.TemplateId)
						assert.Equal(t, int64(55), ticket.WorkflowId)
						return domain.Ticket{Id: 1000, Status: domain.START}, true, nil
					},
				}
			},
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{
					resolveTemplateFn: func(_ context.Context, id int64, key string) (domain.Template, error) {
						assert.Zero(t, id)
						assert.Equal(t, "ecs-apply", key)
						return domain.Template{Id: 2001, Key: key, WorkflowId: 55}, nil
					},
				}
			},
			wantID: 1000,
		},
		{
			name: "通知偏好随建单透传到领域对象",
			ctx:  tenantCtx(),
			req: func() *ticketv1.SubmitRequest {
				req := newRequest()
				req.Provide = ticketv1.Provide_ALERT
				req.NotificationConf = &ticketv1.NotificationConf{
					TemplateId: 66,
					Channel:    ticketv1.Channel_LARK_CARD,
					TemplateParams: func() *structpb.Struct {
						s, _ := structpb.NewStruct(map[string]any{"alert_level": "P1"})
						return s
					}(),
				}
				return req
			}(),
			mockTicket: func() *mockTicketService {
				return &mockTicketService{
					createBizTicketFn: func(_ context.Context, ticket domain.Ticket) (domain.Ticket, bool, error) {
						assert.Equal(t, domain.ALERT, ticket.Provide)
						assert.Equal(t, int64(66), ticket.NotificationConf.TemplateID)
						assert.Equal(t, domain.ChannelLarkCard, ticket.NotificationConf.Channel)
						assert.Equal(t, "P1", ticket.NotificationConf.TemplateParams["alert_level"])
						return domain.Ticket{Id: 1001, Status: domain.START}, true, nil
					},
				}
			},
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{resolveTemplateFn: okResolve(domain.Template{Id: 10, WorkflowId: 30})}
			},
			wantID: 1001,
		},
		{
			name:       "模板寻址歧义透出 InvalidArgument 与业务代号",
			ctx:        tenantCtx(),
			req:        newRequest(),
			mockTicket: func() *mockTicketService { return &mockTicketService{} },
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{
					resolveTemplateFn: func(context.Context, int64, string) (domain.Template, error) {
						return domain.Template{}, errs.BadRequest("TEMPLATE_ADDRESSING_AMBIGUOUS", "只能二选一")
					},
				}
			},
			wantStatus: codes.InvalidArgument,
			wantReason: "TEMPLATE_ADDRESSING_AMBIGUOUS",
		},
		{
			name:       "模板不存在透出 NotFound",
			ctx:        tenantCtx(),
			req:        newRequest(),
			mockTicket: func() *mockTicketService { return &mockTicketService{} },
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{
					resolveTemplateFn: func(context.Context, int64, string) (domain.Template, error) {
						return domain.Template{}, errs.NotFound("TEMPLATE_NOT_FOUND", "工单模板不存在或已删除")
					},
				}
			},
			wantStatus: codes.NotFound,
			wantReason: "TEMPLATE_NOT_FOUND",
		},
		{
			name:       "模板未绑定流程透出可定位的失败原因",
			ctx:        tenantCtx(),
			req:        newRequest(),
			mockTicket: func() *mockTicketService { return &mockTicketService{} },
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{
					resolveTemplateFn: func(context.Context, int64, string) (domain.Template, error) {
						return domain.Template{}, errs.BadRequest("TEMPLATE_WORKFLOW_UNBOUND", "工单模板 (ID=10) 未绑定有效的工作流流程")
					},
				}
			},
			wantStatus: codes.InvalidArgument,
			wantReason: "TEMPLATE_WORKFLOW_UNBOUND",
		},
		{
			name: "建单落库失败归为服务端内部错误",
			ctx:  tenantCtx(),
			req:  newRequest(),
			mockTicket: func() *mockTicketService {
				return &mockTicketService{
					createBizTicketFn: func(context.Context, domain.Ticket) (domain.Ticket, bool, error) {
						return domain.Ticket{}, false, errors.New("connection refused")
					},
				}
			},
			mockTpl: func() *mockTemplateService {
				return &mockTemplateService{resolveTemplateFn: okResolve(domain.Template{Id: 10, WorkflowId: 30})}
			},
			wantStatus: codes.Internal,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := NewTicketServer(tc.mockTicket(), tc.mockTpl(), &mockQueryService{}, nil)
			resp, err := server.Submit(tc.ctx, tc.req)
			if tc.wantStatus != codes.OK {
				requireStatus(t, err, tc.wantStatus, tc.wantReason)
				assert.Nil(t, resp)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.Equal(t, tc.wantID, resp.GetId())
			assert.Equal(t, ticketv1.TicketStatus_START, resp.GetStatus())
		})
	}
}

func TestTicketServer_SubmitEchoesProcessInstance(t *testing.T) {
	server := NewTicketServer(
		&mockTicketService{
			createBizTicketFn: func(context.Context, domain.Ticket) (domain.Ticket, bool, error) {
				return domain.Ticket{
					Id:     999,
					Key:    "cmdb:host:1",
					Status: domain.PROCESS,
					Process: domain.Process{
						EngineType: domain.EngineTypeFlowx,
						InstanceID: domain.ID("snowflake-123"),
					},
				}, true, nil
			},
		},
		&mockTemplateService{
			resolveTemplateFn: func(context.Context, int64, string) (domain.Template, error) {
				return domain.Template{Id: 10, WorkflowId: 30}, nil
			},
		},
		&mockQueryService{},
		nil,
	)

	resp, err := server.Submit(tenantCtx(), &ticketv1.SubmitRequest{TemplateId: 10, CreateBy: "zhangsan"})
	require.NoError(t, err)
	assert.Equal(t, "cmdb:host:1", resp.GetKey())
	assert.Equal(t, ticketv1.TicketStatus_PROCESS, resp.GetStatus())
	// 回传流程实例标识，集成方无需再查一次即可判断流程是否真的起来了
	assert.Equal(t, "snowflake-123", resp.GetProcessInstanceKey())
}

// locator 记录 GetTicket 期望透传给读路径的寻址三元组
type locator struct {
	ticketID int64
	bizID    int64
	key      string
}

func TestTicketServer_Inspect(t *testing.T) {
	pendingTrace := domain.TicketTrace{
		Ticket: domain.Ticket{
			Id:         999,
			Key:        "cmdb:host:1",
			BizID:      100,
			TemplateId: 10,
			Status:     domain.PROCESS,
			Provide:    domain.SYSTEM,
			CreateBy:   "zhangsan",
			Ctime:      1700000000000,
			Process:    domain.Process{EngineType: domain.EngineTypeFlowx, InstanceID: domain.ID("snowflake-123")},
			Data:       domain.Variables{"host_name": "web-01"},
		},
		Steps: []domain.TodoTask{{
			TaskID: domain.ID("8888"), NodeID: "n2", NodeName: "部门负责人审批", ApprovedBy: "lisi",
		}},
		Names: map[string]string{"zhangsan": "张三"},
	}

	testCases := []struct {
		name       string
		ctx        context.Context
		req        *ticketv1.InspectRequest
		trace      domain.TicketTrace
		traceErr   error
		wantLocate locator
		wantStatus codes.Code
		wantReason string
	}{
		{
			name:       "缺少租户上下文时被拒绝",
			ctx:        context.Background(),
			req:        &ticketv1.InspectRequest{TicketId: 999},
			wantStatus: codes.Unauthenticated,
			wantReason: "MISSING_TENANT",
		},
		{
			name:       "nil 请求被判为参数错误",
			ctx:        tenantCtx(),
			req:        nil,
			wantStatus: codes.InvalidArgument,
			wantReason: "INVALID_PARAMETER",
		},
		{
			name:       "寻址不完整透出可操作的提示",
			ctx:        tenantCtx(),
			req:        &ticketv1.InspectRequest{Key: "cmdb:host:1"},
			traceErr:   errs.BadRequest("TICKET_ADDRESSING_INCOMPLETE", "仅提供 key 不足以定位工单"),
			wantLocate: locator{key: "cmdb:host:1"},
			wantStatus: codes.InvalidArgument,
			wantReason: "TICKET_ADDRESSING_INCOMPLETE",
		},
		{
			name:       "工单不存在透出 NotFound",
			ctx:        tenantCtx(),
			req:        &ticketv1.InspectRequest{TicketId: 404},
			traceErr:   errs.NotFound("TICKET_NOT_FOUND", "工单不存在，或不属于当前租户"),
			wantLocate: locator{ticketID: 404},
			wantStatus: codes.NotFound,
			wantReason: "TICKET_NOT_FOUND",
		},
		{
			name:       "按 ticket_id 查询返回完整快照",
			ctx:        tenantCtx(),
			req:        &ticketv1.InspectRequest{TicketId: 999},
			trace:      pendingTrace,
			wantLocate: locator{ticketID: 999},
		},
		{
			name:       "按 biz_id 与 key 组合寻址",
			ctx:        tenantCtx(),
			req:        &ticketv1.InspectRequest{BizSource: &ticketv1.InspectRequest_BizId{BizId: 100}, Key: "cmdb:host:1"},
			trace:      pendingTrace,
			wantLocate: locator{bizID: 100, key: "cmdb:host:1"},
		},
		{
			name:       "待办查询失败必须整体报错而非返回空待办",
			ctx:        tenantCtx(),
			req:        &ticketv1.InspectRequest{TicketId: 999},
			traceErr:   errors.New("查询工单 [999] 当前待办步骤失败: engine down"),
			wantLocate: locator{ticketID: 999},
			wantStatus: codes.Internal,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := NewTicketServer(
				&mockTicketService{},
				&mockTemplateService{},
				&mockQueryService{
					traceTicketFn: func(_ context.Context, ticketID, bizID int64, key string) (domain.TicketTrace, error) {
						assert.Equal(t, tc.wantLocate.ticketID, ticketID)
						assert.Equal(t, tc.wantLocate.bizID, bizID)
						assert.Equal(t, tc.wantLocate.key, key)
						return tc.trace, tc.traceErr
					},
				},
				nil,
			)

			resp, err := server.Inspect(tc.ctx, tc.req)
			if tc.wantStatus != codes.OK {
				requireStatus(t, err, tc.wantStatus, tc.wantReason)
				assert.Nil(t, resp)
				return
			}
			require.NoError(t, err)
			info := resp.GetTicket()
			require.NotNil(t, info)
			assert.Equal(t, int64(999), info.GetId())
			assert.Equal(t, ticketv1.TicketStatus_PROCESS, info.GetStatus())
			assert.Equal(t, ticketv1.Provide_SYSTEM, info.GetProvide())
			// 账号与真名分列：集成方拿 CreateBy 回填自身用户体系，CreateByName 只用于展示
			assert.Equal(t, "zhangsan", info.GetCreateBy())
			assert.Equal(t, "张三", info.GetCreateByName())
			assert.Equal(t, "snowflake-123", info.GetProcessInstanceKey())
			assert.Equal(t, "web-01", info.GetData().AsMap()["host_name"])

			require.Len(t, info.GetPendingSteps(), 1)
			step := info.GetPendingSteps()[0]
			assert.Equal(t, "8888", step.GetTaskId())
			assert.Equal(t, "部门负责人审批", step.GetNodeName())
			assert.Equal(t, "lisi", step.GetApprovedBy())
			// 真名未解析出时降级为账号本身，绝不留空
			assert.Equal(t, "lisi", step.GetApprovedByName())
		})
	}
}

func TestToTicketInfoTerminal(t *testing.T) {
	info, err := toTicketInfo(domain.TicketTrace{
		Ticket: domain.Ticket{Id: 1, Status: domain.END, Process: domain.Process{InstanceID: domain.ID("7")}},
	})
	require.NoError(t, err)
	assert.Equal(t, ticketv1.TicketStatus_END, info.GetStatus())
	assert.Empty(t, info.GetPendingSteps(), "终态工单不应有待办")
	assert.Nil(t, info.GetData(), "空表单不应序列化出空 Struct")
	assert.Equal(t, int64(0), info.GetWtime())
}

func TestToTicketInfoRejectsNonJSONData(t *testing.T) {
	// 表单里出现无法序列化的值必须报错，不能返回一张缺字段的工单让调用方误判
	_, err := toTicketInfo(domain.TicketTrace{
		Ticket: domain.Ticket{Id: 1, Data: domain.Variables{"bad": make(chan int)}},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "非 JSON 兼容字段")
}

func TestToProtoProcessInstanceKey(t *testing.T) {
	testCases := []struct {
		name    string
		process domain.Process
		want    string
	}{
		{"未绑定流程返回空串", domain.Process{}, ""},
		{"已绑定返回引擎实例标识", domain.Process{InstanceID: domain.ID("snowflake-1")}, "snowflake-1"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, toProtoProcessInstanceKey(tc.process))
		})
	}
}

func TestEnumMapping(t *testing.T) {
	t.Run("领域状态与对外枚举编号严格对齐", func(t *testing.T) {
		testCases := []struct {
			status domain.Status
			want   ticketv1.TicketStatus
		}{
			{domain.START, ticketv1.TicketStatus_START},
			{domain.PROCESS, ticketv1.TicketStatus_PROCESS},
			{domain.END, ticketv1.TicketStatus_END},
			{domain.WITHDRAW, ticketv1.TicketStatus_WITHDRAW},
			{domain.WITHDRAWING, ticketv1.TicketStatus_WITHDRAWING},
			{domain.START_FAILED, ticketv1.TicketStatus_START_FAILED},
			{domain.Status(99), ticketv1.TicketStatus_TICKET_STATUS_UNSPECIFIED},
		}
		for _, tc := range testCases {
			got := toProtoStatus(tc.status)
			assert.Equal(t, tc.want, got, "状态 %d 映射不符", tc.status)
			// 未知取值不得被伪装成某个合法状态发给调用方
			if tc.status == domain.Status(99) {
				continue
			}
			// 编号一致是 proto 契约的一部分：一旦漂移，历史数据在对外接口上会呈现为错误状态
			assert.EqualValues(t, tc.status, got)
		}
	})

	t.Run("渠道枚举名与领域字面量同构", func(t *testing.T) {
		// toDomainChannel 依赖 domain.Channel 字面量 == proto 枚举名，此断言锁死该前提
		testCases := []struct {
			channel ticketv1.Channel
			want    domain.Channel
		}{
			{ticketv1.Channel_CHANNEL_UNSPECIFIED, ""},
			{ticketv1.Channel_LARK_CARD, domain.ChannelLarkCard},
			{ticketv1.Channel_EMAIL, domain.ChannelEmail},
			{ticketv1.Channel_IN_APP, domain.ChannelInApp},
			{ticketv1.Channel(77), ""},
		}
		for _, tc := range testCases {
			assert.Equal(t, tc.want, toDomainChannel(tc.channel))
		}
	})
}

type mockServiceDirectoryClient struct {
	resolveFn func(ctx context.Context, req *servicev1.ResolveServiceRequest) (*servicev1.ResolveServiceResponse, error)
}

func (m *mockServiceDirectoryClient) ResolveService(ctx context.Context, in *servicev1.ResolveServiceRequest, _ ...grpc.CallOption) (*servicev1.ResolveServiceResponse, error) {
	return m.resolveFn(ctx, in)
}

func TestTicketServer_ResolveServiceCode(t *testing.T) {
	dir := &mockServiceDirectoryClient{
		resolveFn: func(_ context.Context, req *servicev1.ResolveServiceRequest) (*servicev1.ResolveServiceResponse, error) {
			assert.Equal(t, "headscale", req.GetCode())
			return &servicev1.ResolveServiceResponse{Id: 17}, nil
		},
	}

	var gotBizID int64
	server := NewTicketServer(
		&mockTicketService{
			createBizTicketFn: func(_ context.Context, ticket domain.Ticket) (domain.Ticket, bool, error) {
				gotBizID = ticket.BizID
				return domain.Ticket{Id: 1145, Key: ticket.Key, BizID: ticket.BizID, Status: domain.START}, false, nil
			},
		},
		&mockTemplateService{
			resolveTemplateFn: func(context.Context, int64, string) (domain.Template, error) {
				return domain.Template{Id: 10, WorkflowId: 30}, nil
			},
		},
		&mockQueryService{
			traceTicketFn: func(_ context.Context, _ int64, bizID int64, key string) (domain.TicketTrace, error) {
				assert.Equal(t, int64(17), bizID)
				assert.Equal(t, "headscale-node-6", key)
				return domain.TicketTrace{Ticket: domain.Ticket{Id: 1145, BizID: 17, Key: key, Status: domain.START}}, nil
			},
		},
		dir,
	)

	resp, err := server.Submit(tenantCtx(), &ticketv1.SubmitRequest{
		BizSource:   &ticketv1.SubmitRequest_ServiceCode{ServiceCode: "headscale"},
		Key:         "headscale-node-6",
		TemplateKey: "headscale-node-admission",
		CreateBy:    "headscale-webhook",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1145), resp.GetId())
	assert.True(t, resp.GetReused())
	assert.Equal(t, int64(17), gotBizID)

	inspectResp, err := server.Inspect(tenantCtx(), &ticketv1.InspectRequest{
		BizSource: &ticketv1.InspectRequest_ServiceCode{ServiceCode: "headscale"},
		Key:       "headscale-node-6",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(17), inspectResp.GetTicket().GetBizId())
}
