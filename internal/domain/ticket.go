package domain

import (
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"
)

// Channel 消息通知媒介/渠道定义
type Channel string

// String 转换为基础 string
func (c Channel) String() string {
	return string(c)
}

const (
	// ChannelLarkCard 飞书互动卡片通知渠道
	ChannelLarkCard Channel = "LARK_CARD"
	// ChannelEmail 通用邮件通知渠道
	ChannelEmail Channel = "EMAIL"
	// ChannelInApp 系统站内信通知渠道
	ChannelInApp Channel = "IN_APP"
)

// 领域错误定义
var (
	// ErrTicketTerminal 工单已处于终结状态
	ErrTicketTerminal = errors.New("工单已处于终结状态")
	// ErrTicketUnauthorized 操作用户无权操作该工单
	ErrTicketUnauthorized = errors.New("无权操作该工单")
	// ErrTicketWithdrawing 工单正在撤回中
	ErrTicketWithdrawing = errors.New("工单撤回处理中，不可重复发起撤回")
	// ErrTicketCannotRevoke 当前工单状态不支持撤回
	ErrTicketCannotRevoke = errors.New("当前工单状态不支持撤回")
	// ErrTaskUnauthorized 审批任务处理人与操作人不一致
	ErrTaskUnauthorized = errors.New("无法操作，当前审批任务指派处理人与您账号不一致")
	// ErrTaskAlreadyFinished 任务已被处理，不可重复审批或驳回
	ErrTaskAlreadyFinished = errors.New("任务已被处理")
)

// Status 工单流转实例的状态
type Status uint8

// ToUint8 转换为基本 uint8 表达
func (s Status) ToUint8() uint8 {
	return uint8(s)
}

// ToInt 转换为基本 int 表达
func (s Status) ToInt() int {
	return int(s)
}

const (
	// START 工单发起，等待审批节点激活/开始
	START Status = 1
	// PROCESS 流程节点运行中，审批人审批中
	PROCESS Status = 2
	// END 流程流转圆满结束，工单已办结通过
	END Status = 3
	// WITHDRAW 发起人主动撤回工单
	WITHDRAW Status = 4
	// WITHDRAWING 工单撤回处理中，用于阻止新的自动化执行尝试。
	WITHDRAWING Status = 5
	// START_FAILED 流程实例启动失败，工单保留并允许重新启动。
	START_FAILED Status = 6
)

// AllowsProcessRestart 判断工单状态是否处于允许重新启动底层流程引擎的阶段（未终态启动或启动失败）
func (s Status) AllowsProcessRestart() bool {
	return s == START || s == START_FAILED
}

// IsTerminal 判断工单是否处于不可逆的终结状态（已正常结束或已成功撤回）
func (s Status) IsTerminal() bool {
	return s == END || s == WITHDRAW
}

// CanRevoke 判断当前工单状态是否支持申请撤回（仅运行中或启动中允许撤回）
func (s Status) CanRevoke() bool {
	return s == START || s == PROCESS
}

// ActiveStatuses 获取工单流转中的活跃状态列表（用于防重、流转中检索）
func ActiveStatuses() []Status {
	return []Status{START, PROCESS, WITHDRAWING, START_FAILED}
}

// DefaultStepName 返回工单在没有挂起人工待办步骤时的语义化展示文本
func (s Status) DefaultStepName() string {
	switch s {
	case WITHDRAWING:
		return "撤回处理中"
	case WITHDRAW:
		return "已撤回"
	case END:
		return "已结束"
	case START:
		return "待启动流程"
	case START_FAILED:
		return "流程启动失败"
	default:
		return "处理中"
	}
}

// Provide 工单的发起/同步来源提供者
type Provide uint8

// ToUint8 转换为基本 uint8 表达
func (s Provide) ToUint8() uint8 {
	return uint8(s)
}

const (
	// SYSTEM 本工单平台系统直接创建
	SYSTEM Provide = 1
	// WECHAT 企业微信等外部渠道同步过来创建
	WECHAT Provide = 2
	// ALERT 监控告警系统自动触发生成的告警工单
	ALERT Provide = 3
)

// IsValid 检查来源是否合法
func (s Provide) IsValid() bool {
	return s == SYSTEM || s == WECHAT || s == ALERT
}

// IsAlert 检查是否属于告警自动转单来源
func (s Provide) IsAlert() bool {
	return s == ALERT
}

// TicketData 是工单实时填写的动态表单数值集。
type TicketData = Variables

// Ticket 具体的工单流转实例领域模型（核心业务对象，对应原 ecmdb 中的 Order 概念）
type Ticket struct {
	Id                   int64            // 工单实例 ID
	TenantID             int64            // 多租户隔离标识
	BizID                int64            // EIAM 服务目录 ID
	Key                  string           // 工单的唯一业务 Key (用以幂等校验等)
	Title                string           // 工单自定义标题（为空时按流程模板或默认规则渲染）
	TemplateId           int64            // 所关联的页面渲染模板 ID
	WorkflowId           int64            // 所关联的工作流流程定义 ID
	Data                 TicketData       // 用户在表单中填写的工单实时数据属性集合
	Status               Status           // 工单当前流转状态
	Provide              Provide          // 工单来源渠道提供商
	CreateBy             string           // 工单创建/发起人 ID 或是系统名
	Process              Process          // 绑定的流程引擎运行实例信息
	Ctime                int64            // 发起创建时间 (毫秒级时间戳)
	Wtime                int64            // 完成归档时间
	RevokeReason         string           // 发起人撤回时填写的原因
	ProcessStartError    string           // 最近一次流程启动失败原因
	ProcessStartAttempts int              // 流程启动尝试次数
	NotificationConf     NotificationConf // 为支持告警自动转单等引入的外部通知媒介配置
	LatestReject         *LatestReject    // 最近一次被驳回的快照信息（用于界面高亮警告）
	FlowPolicy           FlowPolicy       // 工单所属工作流的流转与审批治理策略
}

// LatestReject 工单最近一次被驳回的快照信息
type LatestReject struct {
	RejectedBy     string `json:"rejected_by"`      // 驳回人账号
	RejectedByName string `json:"rejected_by_name"` // 驳回人展示姓名
	NodeID         string `json:"node_id"`          // 驳回节点标识
	NodeName       string `json:"node_name"`        // 驳回环节名称
	Reason         string `json:"reason"`           // 驳回意见
	RejectedAt     string `json:"rejected_at"`      // 驳回时间 (格式化字符串)
}

// WithdrawalCandidate 是长期停留在撤回中状态、等待后台恢复的工单快照。
type WithdrawalCandidate struct {
	TicketID           int64
	TenantID           int64
	ProcessInstanceID  int
	ProcessInstanceKey string
	EngineActive       bool
	EngineRevoked      bool
}

// InstanceID 返回恢复撤回时寻址流程实例的多态标识。
// flowx 只落 process_instance_key（process_instance_id 恒为 0），easyflow 只落自增 ID，
// 取错字段会让补偿计划与状态回滚全部寻址到空实例。
func (c WithdrawalCandidate) InstanceID() ID {
	if c.ProcessInstanceKey != "" {
		return NewID(c.ProcessInstanceKey)
	}
	return NewID(c.ProcessInstanceID)
}

// ErrInvalidParameter 统一的校验失败错误定义
var ErrInvalidParameter = errors.New("参数校验错误")

// ErrTicketNotAccessible 隐藏工单不存在与无权访问之间的差异。
var ErrTicketNotAccessible = errors.New("工单不存在或无权访问")

// ErrForbidden 操作被策略或权限禁止
var ErrForbidden = errors.New("操作被禁止")

// Validate 校验工单创建/更新请求的合法性，防止脏数据入库
func (t *Ticket) Validate() error {
	if t.TemplateId <= 0 {
		return fmt.Errorf("%w: Template.ID = %d", ErrInvalidParameter, t.TemplateId)
	}

	if t.WorkflowId <= 0 {
		return fmt.Errorf("%w: WorkFlow.ID = %d", ErrInvalidParameter, t.WorkflowId)
	}

	if !t.Provide.IsValid() {
		return fmt.Errorf("%w: 不支持的来源提供商", ErrInvalidParameter)
	}

	if t.CreateBy == "" {
		return fmt.Errorf("%w: 工单创建人不能为空", ErrInvalidParameter)
	}

	return nil
}

// MergeData 将审批节点提交的增量数据合并至工单实体动态数据集中，保证表单状态更新的高内聚
func (t *Ticket) MergeData(patch Variables) {
	t.Data.Merge(patch)
}

// CanRestartProcess 判断工单是否具备重新启动底层流程引擎的资格。
// 仅允许未绑定流程实例且状态处于允许重启集（START / START_FAILED）的工单重新触发流程启动。
func (t *Ticket) CanRestartProcess() bool {
	return !t.Process.IsBound() && t.Status.AllowsProcessRestart()
}

// SupportsDeduplication 判断当前工单是否满足基于外部业务实体及业务 Key 的告警防重合并条件
func (t *Ticket) SupportsDeduplication() bool {
	return t.Provide.IsAlert() && t.Key != "" && t.BizID > 0
}

// Process 承载流程引擎对于该工单底层流转的实例映射信息
// 采用 EngineType + ID 唯一事实来源 (SSOT) 规范，彻底消除具体引擎实现的差异侵入
type Process struct {
	EngineType EngineType // 驱动该实例的流程引擎类型 (如 EASYFLOW, FLOWX)
	InstanceID ID         // 实例全局唯一标识 (支持 Int() 与 String())
}

// IsBound 判断是否已成功绑定流程引擎实例
func (p Process) IsBound() bool {
	return !p.InstanceID.IsZero()
}

// DisplayID 返回面向底层 engineDispatcher 统一路由寻址的实例标识字符串
func (p Process) DisplayID() string {
	return p.InstanceID.String()
}

// ResolveEngineType 获取有效引擎类型（为空或未指定时默认兜底为 EngineTypeEasyFlow）
func (p Process) ResolveEngineType() EngineType {
	if p.EngineType.IsValid() {
		return p.EngineType
	}
	return EngineTypeEasyFlow
}

// NotificationParams 发送消息通知携带的特定业务参数字典。
type NotificationParams = Variables

// NotificationConf 承载外部触发所携带的通知选项配置
type NotificationConf struct {
	TemplateID     int64              // 消息模板 ID
	TemplateParams NotificationParams // 发送通知所携带的参数字典
	Channel        Channel            // 通知的发送媒介渠道
}

// FormValue 审批节点中，某一个具体表单控件所输入或展示的值快照
type FormValue struct {
	Name  string      // 表单字段展示标签
	Key   string      // 表单字段 key 标识
	Type  string      // 字段展现渲染类型 (如 Input、Select)
	Value interface{} // 用户在审批该节点时所输入的表单值数据
}

// TicketTaskView 聚合了工单业务主实体与其在底层流程引擎中的流转步骤、审批人展示信息
type TicketTaskView struct {
	Ticket             Ticket
	TaskID             ID // 任务标识强类型统一 ID（自适应支持整型与字符串）
	CurrentStep        string
	ApprovedBy         string
	ProcInstCreateTime any
	CanRate            bool
	Rating             *TicketRating
}

// TicketTrace 面向外部集成方的工单流转快照读模型。
//
// 与 TicketTaskView（面向页面列表，提单人已被投影成展示名）刻意分离：
// 集成方要用原始账号回填自己的用户体系（催办、二次跳转），展示名只是可选文案。
// 两者挤在同一个模型里必然产生"这个字段到底是账号还是姓名"的歧义，而这类歧义只在联调时暴露
type TicketTrace struct {
	Ticket Ticket            // 工单主记录，字段保持库内原值
	Steps  []TodoTask        // 当前挂起的人工待办；工单已终结或流程未绑定时为空
	Names  map[string]string // 参与人账号 → 展示真名；解析失败时缺项，由 DisplayName 兜底
}

// DisplayName 返回账号对应的展示真名，未解析出时降级回账号本身。
// 用户中心是弱依赖，绝不允许因为取不到姓名就让对外快照出现空处理人
func (t TicketTrace) DisplayName(account string) string {
	if name, ok := t.Names[account]; ok && name != "" {
		return name
	}
	return account
}

// WithDisplayName 基于外部提供的用户真实姓名字典，将 Ticket 的提单人 (CreateBy) 安全投影为真实展示姓名
func (t Ticket) WithDisplayName(displayNames map[string]string) Ticket {
	if name, ok := displayNames[t.CreateBy]; ok && name != "" {
		t.CreateBy = name
	}
	return t
}

// CanRevokeBy 断言操作人是否有权撤回当前工单（必须是发起人本人或管理员，且工单处于可撤回状态）
func (t *Ticket) CanRevokeBy(operator string, isAdmin bool) error {
	if !isAdmin && t.CreateBy != operator {
		return fmt.Errorf("%w: 仅允许工单发起人或管理员撤回", ErrTicketUnauthorized)
	}
	if t.Status == WITHDRAWING {
		return ErrTicketWithdrawing
	}
	if !t.Status.CanRevoke() {
		return fmt.Errorf("%w: 当前状态为 %s", ErrTicketCannotRevoke, t.Status.DefaultStepName())
	}
	return nil
}

// CanBeRatedBy 断言指定用户是否拥有对该工单的评价资格
func (t *Ticket) CanBeRatedBy(rater string, alreadyRated bool) bool {
	return t.Status == END && t.CreateBy == rater && !alreadyRated
}

// ValidateTaskOperable 断言审批任务是否允许被指定操作人执行流转动作（同意、驳回、转办等）。
// 业务自卫逻辑：
// 1. 若底层任务节点已标记为完成（isFinished），立即拦截，防止网络重试或并发请求造成的重复审批；
// 2. 权限隔离：若操作人既不是当前任务指派的处理人，也不是系统超级管理员（isAdmin），则直接拦截越权操作。
func ValidateTaskOperable(assignee string, isFinished bool, operator string, isAdmin bool) error {
	if isFinished {
		return ErrTaskAlreadyFinished
	}
	if !isAdmin && assignee != operator {
		return fmt.Errorf("%w: 任务指派人 [%s]，当前操作人 [%s]", ErrTaskUnauthorized, assignee, operator)
	}
	return nil
}

// IsTerminal 判断工单是否已终结
func (t *Ticket) IsTerminal() bool {
	return t.Status.IsTerminal()
}

// ResolveViews 根据流程待办步骤和用户真实姓名字典，将工单展开为独立的任务视图切片
// 解释设计原因：当工单存在并行审批分支（如网关并行分流产生多个待办节点）时，一个待办步骤对应一行独立的任务视图，
// 前端可通过内置的 spanMethod 与 setTableRowSpan 自动实现工单公共信息的垂直跨行合并（Rowspan），
// 让“当前步骤”与“当前处理人”在表格中形成一一对应的子行，彻底解决逗号拼接导致对应关系模糊的问题。
func (t *Ticket) ResolveViews(steps []TodoTask, displayNames map[string]string) []TicketTaskView {
	if len(steps) == 0 {
		return []TicketTaskView{{
			Ticket:      *t,
			CurrentStep: t.Status.DefaultStepName(),
		}}
	}

	return lo.Map(steps, func(s TodoTask, _ int) TicketTaskView {
		approver := s.ApprovedBy
		if name, ok := displayNames[s.ApprovedBy]; ok && name != "" {
			approver = name
		}

		stepName := s.NodeName
		if stepName == "" {
			stepName = t.Status.DefaultStepName()
		}

		var createTime *time.Time
		if !s.CreateTime.IsZero() {
			createTime = &s.CreateTime
		}

		return TicketTaskView{
			Ticket:             *t,
			TaskID:             s.TaskID,
			CurrentStep:        stepName,
			ApprovedBy:         approver,
			ProcInstCreateTime: createTime,
		}
	})
}
