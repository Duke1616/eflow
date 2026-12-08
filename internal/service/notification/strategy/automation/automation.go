package automation

import (
	"context"
	"fmt"

	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/pkg/notification"
	"github.com/Duke1616/eflow/internal/pkg/notification/sender"
	"github.com/Duke1616/eflow/internal/pkg/rule"
	"github.com/Duke1616/eflow/internal/service/notification/strategy"
	"github.com/gotomicro/ego/core/elog"
	"github.com/samber/lo"
)

const (
	// ProcessEndSend 流程结束后发送
	ProcessEndSend = 1
	// ProcessNowSend 当前节点通过直接发送
	ProcessNowSend = 2
)

type Notification struct {
	strategy.Service
	sender sender.NotificationSender
}

func NewNotification(base strategy.Service, sender sender.NotificationSender) *Notification {
	return &Notification{
		Service: base,
		sender:  sender,
	}
}

func (n *Notification) Send(ctx context.Context, info strategy.Info) (notification.Response, error) {
	// 1. 获取当前节点信息
	nodes, node, err := n.GetNode(info, info.CurrentNode.NodeID)
	if err != nil {
		return notification.NewErrorResponse(string(notification.ErrorCodeNodeNotConfigured), err.Error()), fmt.Errorf("%w: %v", notification.ErrNodeNotConfigured, err)
	}

	autoCfg, ok := node.AsAutoTask()
	if !ok {
		return notification.NewErrorResponse(string(notification.ErrorCodeNodeNotConfigured), "自动化节点未配置"), notification.ErrNodeNotConfigured
	}

	// 2. 权限与触发校验
	if !n.IsGlobalNotify(info.Workflow) {
		return notification.NewSuccessResponse(0, "全局通知已关闭"), nil
	}

	if !autoCfg.IsNotify {
		n.Logger().Debug("【自动化节点】未开启消息通知，正常跳过",
			elog.Int("instID", info.InstID),
			elog.Int64("ticketID", info.Ticket.Id),
			elog.String("nodeID", info.CurrentNode.NodeID),
			elog.String("nodeName", info.CurrentNode.NodeName))
		return notification.NewSuccessResponse(0, "【自动化节点】未开启消息通知，跳过发送"), nil
	}

	if !lo.Contains(autoCfg.NotifyMethod, ProcessNowSend) {
		n.Logger().Debug("【自动化节点】未开启即时发送通知模式，正常跳过",
			elog.Int("instID", info.InstID),
			elog.Int64("ticketID", info.Ticket.Id),
			elog.String("nodeID", info.CurrentNode.NodeID),
			elog.String("nodeName", info.CurrentNode.NodeName))
		return notification.NewSuccessResponse(0, "【自动化节点】未开启即时发送通知模式，跳过发送"), nil
	}

	// 3. 获取元数据与自动化任务结果
	data, err := n.FetchRequiredData(ctx, info, nodes)
	if err != nil {
		return notification.NewErrorResponse(string(notification.ErrorCodeFetchDataFailed), err.Error()), fmt.Errorf("%w: %v", notification.ErrFetchData, err)
	}

	// 4. 解析状态通知接收人：优先按自动化节点配置的 NotifyAssignees 解析，未配置时默认通知真实发起人
	var receivers []domain.User
	if len(autoCfg.NotifyAssignees) > 0 {
		if resolved, resolveErr := n.ResolveAssignees(ctx, &info, autoCfg.NotifyAssignees); resolveErr == nil && len(resolved) > 0 {
			receivers = resolved
		}
	}
	if len(receivers) == 0 && (data.StartUser.Username != "" || data.StartUser.LarkUserId != "" || data.StartUser.WechatUserId != "") {
		receivers = []domain.User{data.StartUser}
	}

	recipientIDs := lo.Uniq(lo.FilterMap(receivers, func(u domain.User, _ int) (string, bool) {
		id := strategy.ResolveRecipientID(u, info.Channel)
		return id, id != ""
	}))
	if len(recipientIDs) == 0 {
		return notification.NewSuccessResponse(0, "接收人在当前渠道无收件标识，跳过发送"), nil
	}

	// 5. 构建消息并批量发送（BuildAutomationOutputFields 内部已通过 AddRowSpacers 规范化双列换行排版）
	fields := strategy.BuildAutomationOutputFields(data.AutomationOutput)
	title := rule.GenerateAutoTitle("你提交", data.TName)
	if info.Ticket.Title != "" || data.TitleTemplate != "" {
		title = fmt.Sprintf("%s自动化任务结果", strategy.ResolveTicketTitle(info, data))
	}

	msgs := lo.Map(recipientIDs, func(receiver string, _ int) notification.Notification {
		return notification.Notification{
			Channel:    notification.Channel(info.Channel),
			Receiver:   receiver,
			WorkFlowID: info.Workflow.Id,
			Template: notification.Template{
				Name:     domain.NotifyTypeApproval,
				Title:    title,
				Fields:   fields,
				HideForm: true,
			},
		}
	})

	if len(msgs) == 1 {
		return n.sender.Send(ctx, msgs[0])
	}
	return n.sender.BatchSend(ctx, msgs)
}
