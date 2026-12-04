package feishu

import (
	"context"
	"errors"
	"testing"

	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	"github.com/Duke1616/eflow/internal/client/eiam"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/pkg/notification"
	sendermocks "github.com/Duke1616/eflow/internal/pkg/notification/mocks"
	channelmocks "github.com/Duke1616/eflow/internal/service/channel/mocks"
	templateSvc "github.com/Duke1616/eflow/internal/service/template"
	ticketmocks "github.com/Duke1616/eflow/internal/service/ticket/mocks"
	"github.com/gotomicro/ego/core/elog"
	larkcallback "github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

type stubTemplateService struct {
	templateSvc.Service
	detailFn func(ctx context.Context, id int64) (domain.Template, error)
}

func (s *stubTemplateService) DetailTemplate(ctx context.Context, id int64) (domain.Template, error) {
	return s.detailFn(ctx, id)
}

type stubUserClient struct {
	eiam.IUserClient
	findByUsernameFn func(ctx context.Context, username string) (*userv1.User, error)
}

func (s *stubUserClient) FindByUsername(ctx context.Context, username string) (*userv1.User, error) {
	return s.findByUsernameFn(ctx, username)
}

func TestLarkCallbackHandler_Handle_StateGuard(t *testing.T) {
	testCases := []struct {
		name      string
		evt       domain.ChannelActionEvent
		mockSetup func(mockActionSvc *channelmocks.MockIChannelActionService, mockSender *sendermocks.MockNotificationSender, mockTicket *ticketmocks.MockService, h *larkCallbackHandler)
		wantErr   bool
	}{
		{
			name: "审批操作失败时拦截卡片更新并推送私信告警",
			evt: domain.ChannelActionEvent{
				Channel:       domain.ChannelFeishu,
				Action:        domain.ChannelActionPass,
				ChannelUserID: "bcegag66",
				MessageID:     "om_12345",
				TaskID:        domain.NewID(5242),
				TicketID:      2735,
				TenantID:      2,
			},
			mockSetup: func(mockActionSvc *channelmocks.MockIChannelActionService, mockSender *sendermocks.MockNotificationSender, _ *ticketmocks.MockService, _ *larkCallbackHandler) {
				// 业务调度返回失败
				mockActionSvc.EXPECT().DispatchAction(gomock.Any(), gomock.Any()).Return(&domain.ChannelActionResult{
					Success:  false,
					Action:   domain.ChannelActionPass,
					Operator: "bcegag66",
					Remark:   "您无权审批此任务",
					Error:    errors.New("权限不匹配"),
				}, nil)

				// 严禁更新待办卡片，必须向操作者推送私信告警
				mockSender.EXPECT().Send(gomock.Any(), gomock.Cond(func(x any) bool {
					notif, ok := x.(notification.Notification)
					if !ok {
						return false
					}
					return notif.Receiver == "bcegag66" &&
						notif.Channel == notification.ChannelLarkText
				})).Return(notification.NewSuccessResponse(0, "ok"), nil)
			},
			wantErr: true,
		},
		{
			name: "调度服务返回未知异常时直接返回错误并阻断",
			evt: domain.ChannelActionEvent{
				Channel:       domain.ChannelFeishu,
				Action:        domain.ChannelActionPass,
				ChannelUserID: "bcegag66",
				MessageID:     "om_12345",
				TaskID:        domain.NewID(5242),
				TicketID:      2735,
			},
			mockSetup: func(mockActionSvc *channelmocks.MockIChannelActionService, mockSender *sendermocks.MockNotificationSender, _ *ticketmocks.MockService, _ *larkCallbackHandler) {
				mockActionSvc.EXPECT().DispatchAction(gomock.Any(), gomock.Any()).
					Return(nil, errors.New("底层存储异常"))
			},
			wantErr: true,
		},
		{
			name: "卡片失效且Patch成功时跳过重复私信提醒",
			evt: domain.ChannelActionEvent{
				Channel:       domain.ChannelFeishu,
				Action:        domain.ChannelActionPass,
				ChannelUserID: "bcegag66",
				MessageID:     "om_12345",
				TaskID:        domain.NewID(5242),
				TicketID:      2735,
				TenantID:      2,
			},
			mockSetup: func(mockActionSvc *channelmocks.MockIChannelActionService, mockSender *sendermocks.MockNotificationSender, mockTicket *ticketmocks.MockService, h *larkCallbackHandler) {
				mockActionSvc.EXPECT().DispatchAction(gomock.Any(), gomock.Any()).Return(
					domain.InvalidateCardResult(domain.ChannelActionPass, "zhangsan", "当前节点任务已经结束，无法进行审批", errors.New("task finished")),
					nil,
				)
				mockTicket.EXPECT().GetByID(gomock.Any(), int64(2735)).Return(domain.Ticket{
					Id:         2735,
					TemplateId: 10,
					CreateBy:   "liuliang",
				}, nil)
				h.templateSvc = &stubTemplateService{
					detailFn: func(_ context.Context, _ int64) (domain.Template, error) {
						return domain.Template{Name: "容器执行权限申请"}, nil
					},
				}
				h.userSvc = &stubUserClient{
					findByUsernameFn: func(_ context.Context, _ string) (*userv1.User, error) {
						return &userv1.User{DisplayName: "刘亮"}, nil
					},
				}
				// 仅允许原地 Patch 飞书卡片，禁止再发 ChannelLarkText 私信提醒
				mockSender.EXPECT().Send(gomock.Any(), gomock.Cond(func(x any) bool {
					notif, ok := x.(notification.Notification)
					return ok && notif.Channel == notification.ChannelLarkCard && notif.MessageID == "om_12345"
				})).Return(notification.NewSuccessResponse(0, "ok"), nil).Times(1)
			},
			wantErr: true,
		},
		{
			name: "卡片失效但Patch失败时降级推送私信提醒",
			evt: domain.ChannelActionEvent{
				Channel:       domain.ChannelFeishu,
				Action:        domain.ChannelActionPass,
				ChannelUserID: "bcegag66",
				MessageID:     "om_12345",
				TaskID:        domain.NewID(5242),
				TicketID:      2735,
			},
			mockSetup: func(mockActionSvc *channelmocks.MockIChannelActionService, mockSender *sendermocks.MockNotificationSender, mockTicket *ticketmocks.MockService, _ *larkCallbackHandler) {
				mockActionSvc.EXPECT().DispatchAction(gomock.Any(), gomock.Any()).Return(
					domain.InvalidateCardResult(domain.ChannelActionPass, "zhangsan", "当前节点任务已经结束，无法进行审批", errors.New("task finished")),
					nil,
				)
				mockTicket.EXPECT().GetByID(gomock.Any(), int64(2735)).Return(domain.Ticket{}, errors.New("db error"))
				mockSender.EXPECT().Send(gomock.Any(), gomock.Cond(func(x any) bool {
					notif, ok := x.(notification.Notification)
					return ok && notif.Channel == notification.ChannelLarkText && notif.Receiver == "bcegag66"
				})).Return(notification.NewSuccessResponse(0, "ok"), nil).Times(1)
			},
			wantErr: true,
		},
		{
			name: "卡片失效但缺少MessageID时降级推送私信提醒",
			evt: domain.ChannelActionEvent{
				Channel:       domain.ChannelFeishu,
				Action:        domain.ChannelActionPass,
				ChannelUserID: "bcegag66",
				MessageID:     "",
				TaskID:        domain.NewID(5242),
				TicketID:      2735,
			},
			mockSetup: func(mockActionSvc *channelmocks.MockIChannelActionService, mockSender *sendermocks.MockNotificationSender, _ *ticketmocks.MockService, _ *larkCallbackHandler) {
				mockActionSvc.EXPECT().DispatchAction(gomock.Any(), gomock.Any()).Return(
					domain.InvalidateCardResult(domain.ChannelActionPass, "zhangsan", "当前节点任务已经结束，无法进行审批", errors.New("task finished")),
					nil,
				)
				mockSender.EXPECT().Send(gomock.Any(), gomock.Cond(func(x any) bool {
					notif, ok := x.(notification.Notification)
					return ok && notif.Channel == notification.ChannelLarkText && notif.Receiver == "bcegag66"
				})).Return(notification.NewSuccessResponse(0, "ok"), nil).Times(1)
			},
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			mockActionSvc := channelmocks.NewMockIChannelActionService(ctrl)
			mockSender := sendermocks.NewMockNotificationSender(ctrl)
			mockTicket := ticketmocks.NewMockService(ctrl)

			h := &larkCallbackHandler{
				channelActionSvc: mockActionSvc,
				sender:           mockSender,
				svc:              mockTicket,
				logger:           getTestLogger(),
			}
			tc.mockSetup(mockActionSvc, mockSender, mockTicket, h)

			err := h.Handle(context.Background(), tc.evt)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func getTestLogger() *elog.Component {
	return elog.DefaultLogger.With(elog.FieldComponentName("TestLarkCallbackHandler"))
}

func TestExtractChannelActionEvent_ActionFallback(t *testing.T) {
	// 模拟飞书回执卡片上的“查看进度”按钮交互：Name 为空，Action 存放在 Value["action"] 中
	cte := &larkcallback.CardActionTriggerEvent{
		Event: &larkcallback.CardActionTriggerRequest{
			Action: &larkcallback.CallBackAction{
				Name: "",
				Value: map[string]interface{}{
					"action":    "progress",
					"ticket_id": "2735",
					"task_id":   "5246",
					"tenant_id": "2",
				},
			},
			Operator: &larkcallback.Operator{
				UserID: lo.ToPtr("bcegag66"),
			},
			Context: &larkcallback.Context{
				OpenMessageID: "om_123456",
			},
		},
	}

	evt := extractChannelActionEvent(cte)
	require.Equal(t, domain.ChannelActionProgress, evt.Action)
	require.Equal(t, int64(2735), evt.TicketID)
	require.Equal(t, domain.NewID("5246"), evt.TaskID)
	require.Equal(t, int64(2), evt.TenantID)
	require.Equal(t, "bcegag66", evt.ChannelUserID)
}
