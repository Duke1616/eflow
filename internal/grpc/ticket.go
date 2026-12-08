package grpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	ticketv1 "github.com/Duke1616/eflow/api/proto/gen/eflow/ticket/v1"
	servicev1 "github.com/Duke1616/eflow/api/proto/gen/eiam/service/v1"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	templateSvc "github.com/Duke1616/eflow/internal/service/template"
	ticketSvc "github.com/Duke1616/eflow/internal/service/ticket"
	"github.com/Duke1616/eiam/pkg/ctxutil"
	"github.com/gotomicro/ego/core/elog"
	"github.com/samber/lo"
	"google.golang.org/protobuf/types/known/structpb"
)

// TicketServer 实现工单 gRPC 服务端 API。
//
// 该层是传输适配器，只做"协议对象 ↔ 领域对象"的翻译与租户闸门，
// 任何寻址、校验、状态推进一律下沉 Service，避免 gRPC 与 HTTP 两套入口长出不同规则
type TicketServer struct {
	ticketv1.UnimplementedTicketServiceServer

	svc         ticketSvc.Service
	templateSvc templateSvc.Service
	querySvc    ticketSvc.QueryService
	directory   servicev1.ServiceDirectoryClient
	logger      *elog.Component
}

// NewTicketServer 构造工单 gRPC 服务端实例，直接返回 ticketv1.TicketServiceServer 接口。
func NewTicketServer(svc ticketSvc.Service, templateSvc templateSvc.Service,
	querySvc ticketSvc.QueryService, directory servicev1.ServiceDirectoryClient) ticketv1.TicketServiceServer {
	return &TicketServer{
		svc:         svc,
		templateSvc: templateSvc,
		querySvc:    querySvc,
		directory:   directory,
		logger:      elog.DefaultLogger,
	}
}

// fail 服务端唯一错误出口：先按严重度留痕，再翻译成结构化 gRPC 状态。
//
// 收口在出口而不是散落在各 return 分支，是为了保证"不存在未映射错误"这条不变式：
// 只要有一个分支漏写，调用方就会拿到 codes.Unknown 并退化成对文案做字符串匹配
func (s *TicketServer) fail(err error) error {
	if err == nil {
		return nil
	}
	if bizErr, ok := errors.AsType[*errs.Error](err); ok {
		// 结构化业务错误是"调用方用错了"，服务端只记 Warn；
		// 未结构化错误才是我方故障，记 Error 以便告警与堆栈回溯
		s.logger.Warn("gRPC 请求被业务规则拒绝",
			elog.String("reason", bizErr.Reason), elog.FieldErr(bizErr))
		return ToStatus(err)
	}
	s.logger.Error("gRPC 服务内部错误", elog.FieldErr(err))
	return ToStatus(err)
}

// requireTenant gRPC 入口的租户前置闸门。
//
// 底层多租户插件对缺租户上下文的 INSERT 是静默放行（落成 tenant_id=0），对 SELECT 却 fail-closed，
// 于是没带租户的建单请求会先撞在"读取工单模板失败: 多租户安全拦截"这种内部措辞上，
// 集成方看日志完全无从下手。此处提前拦成 401，并把修复动作直接写进文案
func requireTenant(ctx context.Context) error {
	if tid := ctxutil.GetTenantID(ctx); tid <= 0 {
		return errs.Unauthorized("MISSING_TENANT",
			"缺少租户上下文：请在调用侧 ctx 注入 tenant_id（SDK 用 sdk.WithTenant），并确认网关已透传租户声明")
	}
	return nil
}

// Submit 通过 gRPC 请求提交并创建工单，驱动底层流程引擎启动。
func (s *TicketServer) Submit(ctx context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
	resp, err := s.submit(ctx, req)
	return resp, s.fail(err)
}

// Inspect 检视工单流转现状（状态 + 当前待办 + 表单数据），供外部系统回写自身业务状态。
//
// 隔离口径是租户而非行级授权：服务间调用的身份由 JWT 与注册中心保证，
// 工单级的 PBAC 依赖具体操作人语义，而 gRPC 契约里没有"登录用户"这一层
func (s *TicketServer) Inspect(ctx context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
	resp, err := s.inspect(ctx, req)
	return resp, s.fail(err)
}

func (s *TicketServer) submit(ctx context.Context, req *ticketv1.SubmitRequest) (*ticketv1.SubmitResponse, error) {
	if req == nil {
		return nil, errs.BadRequest("INVALID_PARAMETER", "请求参数不能为空")
	}
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	if req.GetCreateBy() == "" {
		return nil, errs.BadRequest("INVALID_PARAMETER", "create_by 工单发起人不能为空")
	}

	key := strings.TrimSpace(req.GetKey())
	bizID, err := s.resolveBizID(ctx, req.GetBizId(), req.GetServiceCode())
	if err != nil {
		return nil, err
	}
	if (key == "") != (bizID == 0) {
		return nil, errs.BadRequest("INVALID_PARAMETER", "biz_id/service_code 与 key 需要同时填写")
	}
	if utf8.RuneCountInString(key) > 64 {
		return nil, errs.BadRequest("INVALID_PARAMETER", "业务单号最多 64 个字符")
	}

	// NOTE: 统一以模板实际绑定的工作流为准，避免外部系统感知底层流程细节或传递过期的 workflow_id。
	// 寻址（ID 或 key）、存在性与"模板是否已挂流程"的校验全部由 ResolveTemplate 一处收口
	tpl, err := s.templateSvc.ResolveTemplate(ctx, req.GetTemplateId(), req.GetTemplateKey())
	if err != nil {
		return nil, fmt.Errorf("解析工单模板失败: %w", err)
	}

	formData := toDomainStruct(req.GetData())

	ticket := domain.Ticket{
		BizID: bizID,
		Key:   key,
		// 以 key 寻址时请求里没有 template_id，必须回填解析出的真实主键，否则工单与模板失联
		TemplateId: tpl.Id,
		WorkflowId: tpl.WorkflowId,
		Data:       formData,
		Status:     domain.START,
		Provide:    toDomainProvide(req.GetProvide()),
		CreateBy:   req.GetCreateBy(),
		// 该字段此前在 proto 里存在却从未落到领域对象，告警转单的通知偏好一直被静默丢弃
		NotificationConf: toDomainNotificationConf(req.GetNotificationConf()),
	}

	created, isNew, err := s.svc.CreateBizTicket(ctx, ticket)
	if err != nil {
		return nil, fmt.Errorf("创建工单失败: %w", err)
	}

	s.logger.Info("gRPC 创建工单成功",
		elog.Int64("ticket_id", created.Id),
		elog.String("create_by", created.CreateBy),
		elog.Int64("template_id", created.TemplateId),
		elog.Int64("biz_id", created.BizID),
		elog.String("key", created.Key),
		elog.Any("reused", !isNew),
		elog.String("process_instance", created.Process.DisplayID()),
	)

	return &ticketv1.SubmitResponse{
		Id:                 created.Id,
		Key:                created.Key,
		Status:             toProtoStatus(created.Status),
		ProcessInstanceKey: toProtoProcessInstanceKey(created.Process),
		Reused:             !isNew,
	}, nil
}

func (s *TicketServer) inspect(ctx context.Context, req *ticketv1.InspectRequest) (*ticketv1.InspectResponse, error) {
	if req == nil {
		return nil, errs.BadRequest("INVALID_PARAMETER", "请求参数不能为空")
	}
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}

	key := strings.TrimSpace(req.GetKey())
	if req.GetTicketId() > 0 && (req.GetBizId() > 0 || strings.TrimSpace(req.GetServiceCode()) != "" || key != "") {
		return nil, errs.BadRequest("INVALID_PARAMETER", "ticket_id 与 (biz_id/service_code + key) 只能二选一")
	}
	bizID, err := s.resolveBizID(ctx, req.GetBizId(), req.GetServiceCode())
	if err != nil {
		return nil, err
	}

	trace, err := s.querySvc.TraceTicket(ctx, req.GetTicketId(), bizID, key)
	if err != nil {
		return nil, err
	}
	info, err := toTicketInfo(trace)
	if err != nil {
		return nil, err
	}
	return &ticketv1.InspectResponse{Ticket: info}, nil
}

// resolveBizID 统一解析工单业务来源 ID：优先使用显式 biz_id，传入 service_code 时托管给 EIAM 解析。
func (s *TicketServer) resolveBizID(ctx context.Context, bizID int64, serviceCode string) (int64, error) {
	code := strings.TrimSpace(serviceCode)
	if bizID < 0 {
		return 0, errs.BadRequest("INVALID_PARAMETER", "biz_id 不能为负数")
	}
	if bizID > 0 && code != "" {
		return 0, errs.BadRequest("INVALID_PARAMETER", "biz_id 与 service_code 只能二选一")
	}
	if code == "" {
		return bizID, nil
	}
	if s.directory == nil {
		return 0, fmt.Errorf("未配置 EIAM 服务目录客户端，无法解析 service_code %q", code)
	}
	reply, err := s.directory.ResolveService(ctx, &servicev1.ResolveServiceRequest{Code: code})
	if err != nil {
		return 0, fmt.Errorf("解析 EIAM 服务 %q 失败: %w", code, err)
	}
	if reply.GetId() <= 0 {
		return 0, fmt.Errorf("EIAM 服务 %q 返回无效 ID: %d", code, reply.GetId())
	}
	return reply.GetId(), nil
}

// toTicketInfo 投影对外快照。CreateBy 刻意保留原始账号，展示名单独走 CreateByName：
// 集成方要用账号回填自己的用户体系，一旦被换成真名，同名用户就会彻底失去关联依据
func toTicketInfo(trace domain.TicketTrace) (*ticketv1.TicketInfo, error) {
	data, err := toProtoStruct(trace.Ticket.Data)
	if err != nil {
		return nil, err
	}

	return &ticketv1.TicketInfo{
		Id:                 trace.Ticket.Id,
		Key:                trace.Ticket.Key,
		BizId:              trace.Ticket.BizID,
		TemplateId:         trace.Ticket.TemplateId,
		Status:             toProtoStatus(trace.Ticket.Status),
		Provide:            toProtoProvide(trace.Ticket.Provide),
		CreateBy:           trace.Ticket.CreateBy,
		CreateByName:       trace.DisplayName(trace.Ticket.CreateBy),
		Ctime:              trace.Ticket.Ctime,
		Wtime:              trace.Ticket.Wtime,
		ProcessInstanceKey: toProtoProcessInstanceKey(trace.Ticket.Process),
		PendingSteps: lo.Map(trace.Steps, func(step domain.TodoTask, _ int) *ticketv1.PendingStep {
			return &ticketv1.PendingStep{
				TaskId:         step.TaskID.String(),
				NodeId:         step.NodeID,
				NodeName:       step.NodeName,
				ApprovedBy:     step.ApprovedBy,
				ApprovedByName: trace.DisplayName(step.ApprovedBy),
			}
		}),
		Data:              data,
		ProcessStartError: trace.Ticket.ProcessStartError,
	}, nil
}

// protoStatusByDomain 领域状态机到对外枚举的显式列举。
// 两侧编号刻意保持一致，但仍拒绝用类型转换偷懒：一旦领域侧新增或调整取值，
// 显式表会作为唯一收口被审视，而静默转换会把未知状态伪装成一个合法状态发给调用方
var protoStatusByDomain = map[domain.Status]ticketv1.TicketStatus{
	domain.START:        ticketv1.TicketStatus_START,
	domain.PROCESS:      ticketv1.TicketStatus_PROCESS,
	domain.END:          ticketv1.TicketStatus_END,
	domain.WITHDRAW:     ticketv1.TicketStatus_WITHDRAW,
	domain.WITHDRAWING:  ticketv1.TicketStatus_WITHDRAWING,
	domain.START_FAILED: ticketv1.TicketStatus_START_FAILED,
}

func toProtoStatus(status domain.Status) ticketv1.TicketStatus {
	if mapped, ok := protoStatusByDomain[status]; ok {
		return mapped
	}
	return ticketv1.TicketStatus_TICKET_STATUS_UNSPECIFIED
}

// toProtoProvide 与状态同理，未知来源回退 UNSPECIFIED 而不是默认成 SYSTEM
func toProtoProvide(provide domain.Provide) ticketv1.Provide {
	switch provide {
	case domain.SYSTEM:
		return ticketv1.Provide_SYSTEM
	case domain.WECHAT:
		return ticketv1.Provide_WECHAT
	case domain.ALERT:
		return ticketv1.Provide_ALERT
	default:
		return ticketv1.Provide_PROVIDE_UNSPECIFIED
	}
}

func toDomainProvide(provide ticketv1.Provide) domain.Provide {
	switch provide {
	case ticketv1.Provide_WECHAT:
		return domain.WECHAT
	case ticketv1.Provide_ALERT:
		return domain.ALERT
	default:
		return domain.SYSTEM
	}
}

func toProtoProcessInstanceKey(process domain.Process) string {
	if !process.IsBound() {
		return ""
	}
	return process.DisplayID()
}

// toDomainChannel 复用 protoc 生成的枚举名表完成 proto→领域渠道映射。
// domain.Channel 的字面量取值与 proto 枚举名同构（LARK_CARD/EMAIL/IN_APP），
// 手写 switch 会在新增渠道时漏改，而枚举名表由生成器保证同步
func toDomainChannel(channel ticketv1.Channel) domain.Channel {
	name, ok := ticketv1.Channel_name[int32(channel)]
	if !ok || channel == ticketv1.Channel_CHANNEL_UNSPECIFIED {
		return ""
	}
	return domain.Channel(name)
}

// toDomainNotificationConf 承接告警自动转单的通知偏好。
// 该字段此前在 gRPC 入口被静默丢弃（proto 已声明、库里已存、通知策略已消费），
// 导致 ealert 侧传入的通知模板永远不生效，此处补齐链路
func toDomainNotificationConf(conf *ticketv1.NotificationConf) domain.NotificationConf {
	if conf == nil {
		return domain.NotificationConf{}
	}
	return domain.NotificationConf{
		TemplateID:     conf.GetTemplateId(),
		TemplateParams: toDomainStruct(conf.GetTemplateParams()),
		Channel:        toDomainChannel(conf.GetChannel()),
	}
}

func toDomainStruct(data *structpb.Struct) domain.Variables {
	if data == nil || len(data.GetFields()) == 0 {
		return nil
	}
	return domain.Variables(data.AsMap())
}

// toProtoStruct 表单数据是对外快照的主体，序列化失败必须报错而不是返回缺字段的工单
func toProtoStruct(data domain.Variables) (*structpb.Struct, error) {
	if len(data) == 0 {
		return nil, nil
	}
	protoStruct, err := structpb.NewStruct(map[string]interface{}(data))
	if err != nil {
		return nil, fmt.Errorf("工单表单数据序列化失败，存在非 JSON 兼容字段: %w", err)
	}
	return protoStruct, nil
}
