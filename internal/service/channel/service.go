package channel

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Duke1616/eflow/internal/domain"
	ticketSvc "github.com/Duke1616/eflow/internal/service/ticket"
	withdrawalSvc "github.com/Duke1616/eflow/internal/service/withdrawal"
	"github.com/Duke1616/eiam/pkg/ctxutil"
	"github.com/gotomicro/ego/core/elog"
)

type channelActionService struct {
	identityResolver IChannelIdentityResolver
	ticketSvc        ticketSvc.Service
	withdrawalSvc    withdrawalSvc.Service
	logger           *elog.Component
}

// NewChannelActionService 构造跨渠道统一工单业务调度服务
func NewChannelActionService(
	identityResolver IChannelIdentityResolver,
	ticketSvc ticketSvc.Service,
	withdrawalSvc withdrawalSvc.Service,
) IChannelActionService {
	return &channelActionService{
		identityResolver: identityResolver,
		ticketSvc:        ticketSvc,
		withdrawalSvc:    withdrawalSvc,
		logger:           elog.DefaultLogger.With(elog.FieldComponentName("ChannelActionService")),
	}
}

// DispatchAction 统一接收跨渠道交互，执行身份解析、安全断言、状态机推进与结果决策
func (s *channelActionService) DispatchAction(ctx context.Context, evt domain.ChannelActionEvent) (*domain.ChannelActionResult, error) {
	// 1. 注入多租户上下文，防止被 GORM 租户安全插件拦截
	if evt.TenantID > 0 {
		ctx = ctxutil.WithTenantID(ctx, evt.TenantID)
	}

	rawComment := strings.TrimSpace(evt.Comment)
	comment := rawComment
	if comment == "" {
		comment = "无"
	}

	var (
		engineType domain.EngineType
		createBy   string
		ticket     *domain.Ticket
	)
	if evt.TicketID > 0 {
		if t, err := s.ticketSvc.GetByID(ctx, evt.TicketID); err == nil {
			ticket = &t
			engineType = t.Process.EngineType
			createBy = t.CreateBy
		}
	}

	// 2. 状态机前置守卫：针对审批类写操作（同意/驳回），必须校验工单是否处于可审批流转状态
	// 若提单人已撤单或工单已办结，必须 Fail-Fast 阻断，避免触发无效身份解析或抛出误导性错误
	if interceptRes, ok := validateApprovalTicketState(evt.Action, ticket, evt.ChannelUserID); !ok {
		return interceptRes, nil
	}

	// 3. 特权动作与只读交互优化：
	// “查看进度”为只读查询，绝不修改工单或任务状态。优先解析操作人，解析不到也安全放行
	if evt.Action == domain.ChannelActionProgress {
		operator := evt.ChannelUserID
		if user, err := s.identityResolver.ResolveUser(ctx, evt.Channel, evt.ChannelUserID, engineType, evt.TaskID); err == nil && user != nil {
			operator = user.Username
		} else if createBy != "" {
			if startUser, sErr := s.identityResolver.ResolveStarter(ctx, evt.Channel, evt.ChannelUserID, createBy); sErr == nil && startUser != nil {
				operator = startUser.Username
			}
		}
		return &domain.ChannelActionResult{
			Success:  true,
			Action:   domain.ChannelActionProgress,
			Operator: operator,
			Remark:   "查看工单流转进度",
		}, nil
	}

	// 3. 身份解析（针对审批与撤销等写操作的核心鉴权防线）
	user, err := s.identityResolver.ResolveUser(ctx, evt.Channel, evt.ChannelUserID, engineType, evt.TaskID)
	// 若任务上下文未解析到（如发起人撤销卡片无具体审批任务），且当前动作是撤销，回退校验工单发起人身份
	if err != nil && evt.Action == domain.ChannelActionRevoke && createBy != "" {
		if startUser, sErr := s.identityResolver.ResolveStarter(ctx, evt.Channel, evt.ChannelUserID, createBy); sErr == nil && startUser != nil {
			user = startUser
			err = nil
		}
	}

	if err != nil {
		s.logger.Error("跨渠道审批身份解析失败，强行阻断流转",
			elog.String("channel", string(evt.Channel)),
			elog.String("channelUserID", evt.ChannelUserID),
			elog.String("taskID", evt.TaskID.String()),
			elog.FieldErr(err),
		)
		return &domain.ChannelActionResult{
			Success:  false,
			Action:   evt.Action,
			Operator: evt.ChannelUserID,
			Remark:   fmt.Sprintf("审批操作失败: 您的第三方账号尚未绑定内部系统账号 (渠道标识: %s)", evt.ChannelUserID),
			Error:    err,
		}, nil
	}

	operator := user.Username
	isAdmin := user.IsAdmin

	s.logger.Info("开始执行渠道审批业务分发",
		elog.String("channel", string(evt.Channel)),
		elog.String("action", string(evt.Action)),
		elog.String("operator", operator),
		elog.String("taskID", evt.TaskID.String()),
		elog.Int64("ticketID", evt.TicketID),
	)

	// 3. 按照动作分发业务执行
	switch evt.Action {
	case domain.ChannelActionPass:
		return s.handlePass(ctx, evt, engineType, operator, isAdmin, comment)
	case domain.ChannelActionReject:
		return s.handleReject(ctx, evt, engineType, operator, isAdmin, rawComment)
	case domain.ChannelActionRevoke:
		return s.handleRevoke(ctx, evt, operator, isAdmin, comment)
	default:
		s.logger.Warn("收到不支持的渠道动作指令", elog.String("action", string(evt.Action)))
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedAction, evt.Action)
	}
}

// handlePass 统一处理审批同意逻辑
func (s *channelActionService) handlePass(ctx context.Context, evt domain.ChannelActionEvent, _ domain.EngineType, operator string, isAdmin bool, comment string) (*domain.ChannelActionResult, error) {
	err := s.ticketSvc.Pass(ctx, evt.TicketID, evt.TaskID.String(), operator, isAdmin, comment, evt.FormValues)
	if err != nil {
		s.logger.Error("渠道审批[同意]执行失败",
			elog.String("taskID", evt.TaskID.String()),
			elog.String("operator", operator),
			elog.FieldErr(err),
		)

		return buildTaskActionFailureResult(domain.ChannelActionPass, operator, err), nil
	}

	return &domain.ChannelActionResult{
		Success:  true,
		Action:   domain.ChannelActionPass,
		Operator: operator,
		Remark:   fmt.Sprintf("你已同意该申请, 批注：%s", comment),
	}, nil
}

// handleReject 统一处理审批驳回逻辑
func (s *channelActionService) handleReject(ctx context.Context, evt domain.ChannelActionEvent, _ domain.EngineType, operator string, isAdmin bool, comment string) (*domain.ChannelActionResult, error) {
	// 驳回/否决属于逆向阻断操作，必须要求审批人填写明确原因，不得以“无”静默放行；
	// 返回 ShouldInvalidateCard=false 以便用户直接在原卡片输入框补充备注后重新提交
	if strings.TrimSpace(comment) == "" {
		return &domain.ChannelActionResult{
			Success:  false,
			Action:   domain.ChannelActionReject,
			Operator: operator,
			Remark:   "驳回操作未生效: 驳回时必须填写审批备注（驳回原因）",
			Error:    fmt.Errorf("%w: 驳回时必须填写审批备注", domain.ErrInvalidParameter),
		}, nil
	}

	terminate := false
	// 飞书等外部渠道卡片目前仅提供单一“拒绝”按钮，需根据工作流驳回策略自动推导是否走直接否决，
	// 避免流程仅配置“直接否决”时因硬编码退回修改而被策略校验拦截
	if evt.TicketID > 0 {
		if policy, err := s.ticketSvc.GetTaskPolicy(ctx, evt.TicketID, evt.TaskID.String()); err == nil {
			terminate = resolveChannelRejectTerminate(policy)
		} else {
			s.logger.Warn("获取任务流转策略失败，驳回动作降级为默认退回模式",
				elog.Int64("ticketID", evt.TicketID),
				elog.String("taskID", evt.TaskID.String()),
				elog.FieldErr(err),
			)
		}
	}

	err := s.ticketSvc.Reject(ctx, evt.TicketID, evt.TaskID.String(), operator, isAdmin, comment, "", terminate)
	if err != nil {
		s.logger.Error("渠道审批[驳回]执行失败",
			elog.String("taskID", evt.TaskID.String()),
			elog.String("operator", operator),
			elog.Any("terminate", terminate),
			elog.FieldErr(err),
		)

		return buildTaskActionFailureResult(domain.ChannelActionReject, operator, err), nil
	}

	return &domain.ChannelActionResult{
		Success:  true,
		Action:   domain.ChannelActionReject,
		Operator: operator,
		Remark:   fmt.Sprintf("你已驳回该申请, 批注：%s", comment),
	}, nil
}

// resolveChannelRejectTerminate 根据流程治理策略推导外部渠道单一“拒绝”按钮对应的终结语义：
// 仅当流程允许直接否决且不允许退回修改时，自动走直接否决（terminate=true）；
// 若允许退回修改（或完全禁止驳回），保持 false 交由底层统一执行或拦截。
func resolveChannelRejectTerminate(policy domain.FlowPolicy) bool {
	if !policy.CanReject() {
		return false
	}
	return policy.CanTerminate() && !policy.CanReturn()
}

// buildTaskActionFailureResult 构造审批动作失败时的统一返回结果
// 设计原因：Pass 与 Reject 拥有对称的错误语义与卡片失效策略；当节点任务已结束时，
// 需通知端侧原地刷新销毁交互按钮，避免用户重复点击；而无权审批等场景不得销毁卡片。
func buildTaskActionFailureResult(action domain.ChannelActionType, operator string, err error) *domain.ChannelActionResult {
	remark := formatTaskActionError(action, err)
	if errors.Is(err, ticketSvc.ErrTaskAlreadyFinished) {
		return domain.InvalidateCardResult(action, operator, remark, err)
	}
	return &domain.ChannelActionResult{
		Success:  false,
		Action:   action,
		Operator: operator,
		Remark:   remark,
		Error:    err,
	}
}

// formatTaskActionError 将底层的任务执行错误格式化为面向用户的友好中文提示
// 解释设计原因：Pass 与 Reject 拥有对称的节点生命周期与权限校验，统一错误映射可避免多处维护导致文案不一致或漏测
func formatTaskActionError(action domain.ChannelActionType, err error) string {
	actionDesc := "审批"
	if action == domain.ChannelActionReject {
		actionDesc = "驳回"
	}

	switch {
	case errors.Is(err, ticketSvc.ErrTaskAlreadyFinished):
		return fmt.Sprintf("当前节点任务已经结束，无法进行%s", actionDesc)
	case errors.Is(err, domain.ErrTaskUnauthorized):
		return fmt.Sprintf("您无权%s此任务（当前任务指派人与操作者不符）", actionDesc)
	default:
		return fmt.Sprintf("%s操作失败: %v", actionDesc, err)
	}
}

// handleRevoke 统一处理工单撤单逻辑
func (s *channelActionService) handleRevoke(ctx context.Context, evt domain.ChannelActionEvent, operator string, isAdmin bool, reason string) (*domain.ChannelActionResult, error) {
	ticket, err := s.ticketSvc.GetByID(ctx, evt.TicketID)
	if err != nil {
		return &domain.ChannelActionResult{
			Success:  false,
			Action:   domain.ChannelActionRevoke,
			Operator: operator,
			Remark:   "撤回失败: 工单实体不存在",
			Error:    err,
		}, nil
	}

	// 与 Web 撤回入口同口径的归属防卫：渠道身份解析只证明"是谁"，不证明"有权撤谁的单"，
	// 缺失此闸门时任何已绑定账号都能凭 TicketID 撤销他人工单
	if err = ticket.CanRevokeBy(operator, isAdmin); err != nil {
		remark := err.Error()
		if errors.Is(err, domain.ErrTicketUnauthorized) {
			remark = "无权撤回他人发起的工单"
		}
		return &domain.ChannelActionResult{
			Success:  false,
			Action:   domain.ChannelActionRevoke,
			Operator: operator,
			Remark:   remark,
			Error:    err,
		}, nil
	}

	err = s.withdrawalSvc.Revoke(ctx, ticket.Process.EngineType, ticket.Process.InstanceID, true, operator, reason)
	if err != nil {
		s.logger.Error("渠道操作[撤销]执行失败",
			elog.Int64("ticketID", evt.TicketID),
			elog.String("operator", operator),
			elog.FieldErr(err),
		)

		var remark string
		if errors.Is(err, withdrawalSvc.ErrAutomationRunning) {
			remark = "自动化任务正在执行，暂时无法撤回，请稍后重试"
		} else {
			remark = fmt.Sprintf("撤销工单失败: %v", err)
		}

		return &domain.ChannelActionResult{
			Success:  false,
			Action:   domain.ChannelActionRevoke,
			Operator: operator,
			Remark:   remark,
			Error:    err,
		}, nil
	}

	return &domain.ChannelActionResult{
		Success:  true,
		Action:   domain.ChannelActionRevoke,
		Operator: operator,
		Remark:   fmt.Sprintf("你已撤销该申请, 原因：%s", reason),
	}, nil
}

// terminalStatusPolicy 定义终结状态拦截策略
type terminalStatusPolicy struct {
	remark string
	err    error
}

// terminalApprovalPolicies 终结态拦截映射表
// 设计原因：采用表驱动设计隔离业务状态与拦截提示，后续扩展新状态（如挂起、作废等）无需改动核心分发流程
var terminalApprovalPolicies = map[domain.Status]terminalStatusPolicy{
	domain.WITHDRAW: {
		remark: "操作未生效: 提单人已撤回该工单，无需继续审批",
		err:    ErrTicketRevoked,
	},
	domain.WITHDRAWING: {
		remark: "操作未生效: 工单正在撤销处理中，暂无法审批",
		err:    ErrTicketRevoking,
	},
	domain.END: {
		remark: "操作未生效: 该工单流程已办结，无需继续审批",
		err:    ErrTicketEnded,
	},
}

// validateApprovalTicketState 校验审批类动作（同意/驳回）的工单状态合法性
// 设计原因：工单已撤回或已办结时，工作流引擎中的待办任务上下文已被关闭或注销。
// 若不进行前置拦截，会导致直接进入身份解析失败误报“账号未绑定”，且无法通知端侧废除交互卡片。
func validateApprovalTicketState(action domain.ChannelActionType, ticket *domain.Ticket, operatorID string) (*domain.ChannelActionResult, bool) {
	if ticket == nil || (action != domain.ChannelActionPass && action != domain.ChannelActionReject) {
		return nil, true
	}
	policy, isTerminal := terminalApprovalPolicies[ticket.Status]
	if !isTerminal {
		return nil, true
	}
	return domain.InvalidateCardResult(action, operatorID, policy.remark, policy.err), false
}
