package sdk

import (
	"fmt"
	"strings"
	"time"

	ticketv1 "github.com/Duke1616/eflow/api/proto/gen/eflow/ticket/v1"
	"github.com/samber/lo"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"
)

// Provide 工单来源渠道。
type Provide int32

const (
	// ProvideUnspecified 未指定来源，服务端按系统直建处理
	ProvideUnspecified Provide = Provide(ticketv1.Provide_PROVIDE_UNSPECIFIED)
	// ProvideSystem 工单平台系统直接创建
	ProvideSystem Provide = Provide(ticketv1.Provide_SYSTEM)
	// ProvideWechat 企业微信等外部渠道同步创建
	ProvideWechat Provide = Provide(ticketv1.Provide_WECHAT)
	// ProvideAlert 监控告警系统自动触发创建（配合 Key 与 BizID 可启用服务端防重合并）
	ProvideAlert Provide = Provide(ticketv1.Provide_ALERT)
)

// String 返回工单来源的可读名称。
func (p Provide) String() string {
	return ticketv1.Provide(p).String()
}

// Channel 消息通知媒介渠道。
type Channel int32

const (
	// ChannelUnspecified 未指定通知渠道
	ChannelUnspecified Channel = Channel(ticketv1.Channel_CHANNEL_UNSPECIFIED)
	// ChannelLarkCard 飞书互动卡片通知
	ChannelLarkCard Channel = Channel(ticketv1.Channel_LARK_CARD)
	// ChannelEmail 通用邮件通知
	ChannelEmail Channel = Channel(ticketv1.Channel_EMAIL)
	// ChannelInApp 系统站内信通知
	ChannelInApp Channel = Channel(ticketv1.Channel_IN_APP)
)

// String 返回通知渠道的可读名称。
func (c Channel) String() string {
	return ticketv1.Channel(c).String()
}

// TicketStatus 工单流转状态。
type TicketStatus int32

const (
	// StatusUnspecified 未知状态
	StatusUnspecified TicketStatus = TicketStatus(ticketv1.TicketStatus_TICKET_STATUS_UNSPECIFIED)
	// StatusStart 已建单，流程尚未推进到审批节点
	StatusStart TicketStatus = TicketStatus(ticketv1.TicketStatus_START)
	// StatusProcess 流转中，存在待办审批
	StatusProcess TicketStatus = TicketStatus(ticketv1.TicketStatus_PROCESS)
	// StatusEnd 已办结（终态）
	StatusEnd TicketStatus = TicketStatus(ticketv1.TicketStatus_END)
	// StatusWithdraw 已撤回（终态）
	StatusWithdraw TicketStatus = TicketStatus(ticketv1.TicketStatus_WITHDRAW)
	// StatusWithdrawing 撤回处理中，已拒绝新的自动化推进
	StatusWithdrawing TicketStatus = TicketStatus(ticketv1.TicketStatus_WITHDRAWING)
	// StatusStartFailed 流程启动失败，工单保留且可重新启动
	StatusStartFailed TicketStatus = TicketStatus(ticketv1.TicketStatus_START_FAILED)
)

// String 返回工单状态的可读名称。
func (s TicketStatus) String() string {
	return ticketv1.TicketStatus(s).String()
}

// IsTerminal 判断当前状态是否为不可逆终态（已办结或已撤回）。
func (s TicketStatus) IsTerminal() bool {
	return s == StatusEnd || s == StatusWithdraw
}

// TemplateRef 模板寻址条件。
//
// 字段私有化以在编译期杜绝同时传 ID 与 Key 的歧义状态，请通过 ByTemplateKey 或 ByTemplateID 构造。
// 推荐优先使用 ByTemplateKey：模板 ID 为数据库自增值，跨环境迁移或重建模板时会漂移。
type TemplateRef struct {
	id  int64
	key string
}

// ByTemplateKey 以模板寻址键定位模板。
func ByTemplateKey(key string) TemplateRef {
	return TemplateRef{key: key}
}

// ByTemplateID 以模板自增 ID 定位模板（存量集成兼容路径）。
func ByTemplateID(id int64) TemplateRef {
	return TemplateRef{id: id}
}

func (r TemplateRef) validate() error {
	if r.id <= 0 && r.key == "" {
		return &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonTemplateAddressingRequired,
			Message: "必须指定 ByTemplateID 或 ByTemplateKey",
		}
	}
	if r.id > 0 && r.key != "" {
		return &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonTemplateAddressingAmbiguous,
			Message: "Template ID 与 Key 只能二选一",
		}
	}
	return nil
}

// TicketRef 工单寻址条件。
//
// 字段私有化以在构造期约束寻址组合，请通过 ByTicketID 或 ByBizKey 构造。
// 不支持仅按 Key 查询：工单 Key 在库内不保证唯一，单传 Key 会随机命中历史工单。
type TicketRef struct {
	id              int64
	bizID           int64
	serviceCode     string
	key             string
	useDefaultBizID bool
}

// ByTicketID 以建单返回的工单 ID 定位。
func ByTicketID(id int64) TicketRef {
	return TicketRef{id: id}
}

// ByBizKey 以 EIAM 服务 ID 与该服务的业务单号定位工单。
func ByBizKey(bizID int64, key string) TicketRef {
	return TicketRef{bizID: bizID, key: strings.TrimSpace(key)}
}

// ByKey 使用客户端的默认业务来源定位工单。
func ByKey(key string) TicketRef {
	return TicketRef{key: strings.TrimSpace(key), useDefaultBizID: true}
}

func (r TicketRef) validate() error {
	hasBiz := r.bizID > 0 || r.serviceCode != ""
	if r.id <= 0 && r.key == "" && !hasBiz {
		return &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonTicketAddressingRequired,
			Message: "必须指定 ByTicketID 或 ByBizKey",
		}
	}
	if r.id > 0 && (hasBiz || r.key != "") {
		return &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonTicketAddressingAmbiguous,
			Message: "Ticket ID 与 (BizID+Key) 只能二选一",
		}
	}
	if r.id <= 0 && (!hasBiz || r.key == "") {
		// 工单 Key 在库内不保证唯一，缺少 BizID 或 Key 时在本地直接拦截，避免服务端随机命中历史数据
		return &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonTicketAddressingIncomplete,
			Message: "仅凭 Key 或 BizID 无法唯一定位工单，请同时提供 BizID 与 Key，或改用 ByTicketID",
		}
	}
	return nil
}

// Notification 告警自动转单等场景携带的通知偏好。留空表示沿用 eflow 侧模板默认配置。
type Notification struct {
	// TemplateID 消息模板 ID
	TemplateID int64
	// Channel 通知渠道
	Channel Channel
	// Params 模板渲染参数
	Params map[string]any
}

// SubmitInput 提交工单入参。
//
// 表单数据直接使用普通 map，structpb 的构造与还原均在 SDK 内部完成。
type SubmitInput struct {
	// Template 用哪个工单模板建单，必填
	Template TemplateRef
	// Key 服务内的稳定业务单号。填写时 SDK 使用客户端的业务来源用于查单和防重。
	Key string
	// CreateBy 发起人账号，必填。使用 eflow 的用户账号，而非展示名
	CreateBy string
	// Provide 工单来源，留空按系统直建处理
	Provide Provide
	// Data 表单数据
	Data map[string]any
	// Notification 通知偏好，可为 nil
	Notification *Notification
}

func (in SubmitInput) validate() error {
	if err := in.Template.validate(); err != nil {
		return err
	}
	if in.CreateBy == "" {
		return &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonInvalidParameter,
			Message: "CreateBy（发起人账号）不能为空",
		}
	}
	return nil
}

func (in SubmitInput) toProto() (*ticketv1.SubmitRequest, error) {
	if err := in.validate(); err != nil {
		return nil, err
	}

	data, err := toProtoStruct(in.Data)
	if err != nil {
		return nil, &Error{
			Code:    codes.InvalidArgument,
			Reason:  ReasonInvalidParameter,
			Message: fmt.Sprintf("表单数据含无法序列化的值: %v", err),
			cause:   err,
		}
	}

	req := &ticketv1.SubmitRequest{
		Key:         strings.TrimSpace(in.Key),
		TemplateId:  in.Template.id,
		TemplateKey: in.Template.key,
		Provide:     ticketv1.Provide(in.Provide),
		CreateBy:    in.CreateBy,
		Data:        data,
	}
	if in.Notification != nil {
		params, err := toProtoStruct(in.Notification.Params)
		if err != nil {
			return nil, &Error{
				Code:    codes.InvalidArgument,
				Reason:  ReasonInvalidParameter,
				Message: fmt.Sprintf("通知参数含无法序列化的值: %v", err),
				cause:   err,
			}
		}
		req.NotificationConf = &ticketv1.NotificationConf{
			TemplateId:     in.Notification.TemplateID,
			TemplateParams: params,
			Channel:        ticketv1.Channel(in.Notification.Channel),
		}
	}
	return req, nil
}

// SubmitResult 提交工单结果。
//
// 建单成功后先保存 ID。ProcessInstanceKey 为空时，可用 Inspect 查询流程是否仍在启动或已启动失败。
type SubmitResult struct {
	ID                 int64
	Key                string
	Status             TicketStatus
	ProcessInstanceKey string
	// Reused 为 true 表示命中幂等或防重规则并返回已有工单，false 表示本次新建。
	Reused bool
}

// PendingStep 当前挂起的人工待办步骤。
type PendingStep struct {
	TaskID       string
	NodeID       string
	NodeName     string
	Approver     string
	ApproverName string
}

// Ticket 工单流转快照。
type Ticket struct {
	ID                 int64
	Key                string
	BizID              int64
	TemplateID         int64
	Status             TicketStatus
	Provide            Provide
	CreateBy           string
	CreateByName       string
	CreatedAt          time.Time
	FinishedAt         time.Time
	ProcessInstanceKey string
	PendingSteps       []PendingStep
	// Data 工单实时表单数据
	Data map[string]any
	// ProcessStartError 仅 StatusStartFailed 状态非空，是可直接展示的失败原因
	ProcessStartError string
}

// IsTerminal 工单是否已不可逆地结束（办结或撤回），轮询方可据此停止。
func (t Ticket) IsTerminal() bool {
	return t.Status.IsTerminal()
}

// HasPendingStep 工单当前是否卡在人工待办上。
func (t Ticket) HasPendingStep() bool {
	return len(t.PendingSteps) > 0
}

func toSubmitResult(pb *ticketv1.SubmitResponse) *SubmitResult {
	return &SubmitResult{
		ID:                 pb.GetId(),
		Key:                pb.GetKey(),
		Status:             TicketStatus(pb.GetStatus()),
		ProcessInstanceKey: pb.GetProcessInstanceKey(),
		Reused:             pb.GetReused(),
	}
}

func toTicket(pb *ticketv1.TicketInfo) *Ticket {
	return &Ticket{
		ID:                 pb.GetId(),
		Key:                pb.GetKey(),
		BizID:              pb.GetBizId(),
		TemplateID:         pb.GetTemplateId(),
		Status:             TicketStatus(pb.GetStatus()),
		Provide:            Provide(pb.GetProvide()),
		CreateBy:           pb.GetCreateBy(),
		CreateByName:       pb.GetCreateByName(),
		CreatedAt:          fromMillis(pb.GetCtime()),
		FinishedAt:         fromMillis(pb.GetWtime()),
		ProcessInstanceKey: pb.GetProcessInstanceKey(),
		Data:               pb.GetData().AsMap(),
		ProcessStartError:  pb.GetProcessStartError(),
		PendingSteps:       toPendingSteps(pb.GetPendingSteps()),
	}
}

func toPendingSteps(steps []*ticketv1.PendingStep) []PendingStep {
	if len(steps) == 0 {
		return nil
	}
	return lo.Map(steps, func(step *ticketv1.PendingStep, _ int) PendingStep {
		return PendingStep{
			TaskID:       step.GetTaskId(),
			NodeID:       step.GetNodeId(),
			NodeName:     step.GetNodeName(),
			Approver:     step.GetApprovedBy(),
			ApproverName: step.GetApprovedByName(),
		}
	})
}

// fromMillis 毫秒时间戳转 time.Time，未发生的时间点（0）保持零值，
// 让调用方能直接用 IsZero() 判断是否办结。
func fromMillis(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func toProtoStruct(data map[string]any) (*structpb.Struct, error) {
	if len(data) == 0 {
		return nil, nil
	}
	return structpb.NewStruct(data)
}
