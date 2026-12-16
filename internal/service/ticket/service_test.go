package ticket

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	usermocks "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1/mocks"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	"github.com/Duke1616/eflow/internal/pkg/flowdsl"
	"github.com/Duke1616/eflow/internal/repository"
	repomocks "github.com/Duke1616/eflow/internal/repository/mocks"
	enginemocks "github.com/Duke1616/eflow/internal/service/engine/mocks"
	templateSvc "github.com/Duke1616/eflow/internal/service/template"
	workflowSvc "github.com/Duke1616/eflow/internal/service/workflow"
	workflowmocks "github.com/Duke1616/eflow/internal/service/workflow/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xen0n/go-workwx"
	"go.uber.org/mock/gomock"
)

func TestTicketService_Pass(t *testing.T) {
	defaultEasyTicket := domain.Ticket{
		Id:         1001,
		WorkflowId: 10,
		Process: domain.Process{
			EngineType: domain.EngineTypeEasyFlow,
			InstanceID: domain.NewID(1),
		},
	}
	defaultFlowxTicket := domain.Ticket{
		Id:         999,
		WorkflowId: 20,
		Process: domain.Process{
			EngineType: domain.EngineTypeFlowx,
			InstanceID: domain.NewID("inst_flowx_123"),
		},
	}

	testCases := []struct {
		name      string
		ticketId  int64
		taskId    string
		operator  string
		isAdmin   bool
		comment   string
		extraData map[string]interface{}
		mock      func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService)
		wantErr   error
	}{
		{
			name:      "任务已被处理防御性拦截",
			ticketId:  1001,
			taskId:    "101",
			operator:  "auditor1",
			isAdmin:   false,
			comment:   "同意",
			extraData: nil,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("101")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("101"),
					ProcessInstanceID: domain.NewID(1),
					Assignee:          "auditor1",
					IsFinished:        true,
				}, nil)

				return repo, dispatcher, wfSvc
			},
			wantErr: ErrTaskAlreadyFinished,
		},
		{
			name:      "非指派人且非管理员拦截越权操作",
			ticketId:  1001,
			taskId:    "101",
			operator:  "attacker",
			isAdmin:   false,
			comment:   "同意",
			extraData: nil,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("101")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("101"),
					ProcessInstanceID: domain.NewID(1),
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)

				return repo, dispatcher, wfSvc
			},
			wantErr: domain.ErrTaskUnauthorized,
		},
		{
			name:      "无表单字段时直接触发引擎通过",
			ticketId:  1001,
			taskId:    "102",
			operator:  "auditor1",
			isAdmin:   false,
			comment:   "同意通过",
			extraData: nil,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("102")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("102"),
					ProcessInstanceID: domain.NewID(1),
					ProcessID:         10,
					ProcessVersion:    1,
					NodeID:            "node-audit",
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(10), 10, 1, domain.EngineTypeEasyFlow).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-audit",
								"type": "user",
								"properties": map[string]interface{}{
									"fields": []interface{}{},
								},
							},
						},
					},
				}, nil)

				dispatcher.EXPECT().Pass(gomock.Any(), domain.TaskPassReq{
					EngineType: domain.EngineTypeEasyFlow,
					TaskId:     domain.NewID("102"),
					Operator:   "auditor1",
					Comment:    "同意通过",
				}).Return(nil)

				return repo, dispatcher, wfSvc
			},
			wantErr: nil,
		},
		{
			name:     "表单必填字段校验失败",
			ticketId: 1001,
			taskId:   "103",
			operator: "auditor1",
			isAdmin:  false,
			comment:  "同意",
			extraData: map[string]interface{}{
				"reason": "",
			},
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("103")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("103"),
					ProcessInstanceID: domain.NewID(1),
					ProcessID:         10,
					ProcessVersion:    1,
					NodeID:            "node-audit",
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(10), 10, 1, domain.EngineTypeEasyFlow).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-audit",
								"type": "user",
								"properties": map[string]interface{}{
									"fields": []interface{}{
										map[string]interface{}{
											"name":     "审批原因",
											"key":      "reason",
											"type":     "input",
											"required": true,
										},
									},
								},
							},
						},
					},
				}, nil)

				return repo, dispatcher, wfSvc
			},
			wantErr: ValidationError,
		},
		{
			name:     "包含表单字段时成功合并数据、归档快照并推进流程",
			ticketId: 1001,
			taskId:   "104",
			operator: "admin_user",
			isAdmin:  true,
			comment:  "通过",
			extraData: map[string]interface{}{
				"opinion": "审批通过，准予发布",
			},
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(domain.Ticket{
					Id:         888,
					WorkflowId: 10,
					Process: domain.Process{
						EngineType: domain.EngineTypeEasyFlow,
						InstanceID: domain.NewID(2),
					},
				}, nil).AnyTimes()

				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("104")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("104"),
					ProcessInstanceID: domain.NewID(2),
					ProcessID:         10,
					ProcessVersion:    1,
					NodeID:            "node-audit",
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(10), 10, 1, domain.EngineTypeEasyFlow).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-audit",
								"type": "user",
								"properties": map[string]interface{}{
									"fields": []interface{}{
										map[string]interface{}{
											"name":     "审核意见",
											"key":      "opinion",
											"type":     "input",
											"required": true,
											"merge":    true,
										},
									},
								},
							},
						},
					},
				}, nil)

				repo.EXPECT().MergeTicketData(gomock.Any(), int64(888), map[string]interface{}{
					"审核意见": "审批通过，准予发布",
				}).Return(nil)

				repo.EXPECT().CreateTaskForm(gomock.Any(), domain.NewID(104), int64(888), []domain.FormValue{
					{
						Name:  "审核意见",
						Key:   "opinion",
						Type:  "input",
						Value: "审批通过，准予发布",
					},
				}).Return(nil)

				dispatcher.EXPECT().Pass(gomock.Any(), domain.TaskPassReq{
					EngineType: domain.EngineTypeEasyFlow,
					TaskId:     domain.NewID("104"),
					Operator:   "admin_user",
					Comment:    "通过",
					Variables:  map[string]interface{}{"审核意见": "审批通过，准予发布"},
				}).Return(nil)

				return repo, dispatcher, wfSvc
			},
			wantErr: nil,
		},
		{
			name:     "Flowx 引擎任务通过且根据 InstanceKey 寻址工单完成数据合并",
			ticketId: 999,
			taskId:   "task_flowx_999",
			operator: "flowx_auditor",
			isAdmin:  false,
			comment:  "flowx 审批通过",
			extraData: map[string]interface{}{
				"opinion": "同意",
			},
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				repo.EXPECT().Detail(gomock.Any(), int64(999)).Return(defaultFlowxTicket, nil).AnyTimes()

				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeFlowx, domain.NewID("task_flowx_999")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeFlowx,
					TaskID:            domain.NewID("task_flowx_999"),
					ProcessInstanceID: domain.NewID("inst_flowx_123"),
					ProcessID:         20,
					ProcessVersion:    1,
					NodeID:            "node-audit",
					Assignee:          "flowx_auditor",
					IsFinished:        false,
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(20), 20, 1, domain.EngineTypeFlowx).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-audit",
								"type": "user",
								"properties": map[string]interface{}{
									"fields": []interface{}{
										map[string]interface{}{
											"name":     "审核意见",
											"key":      "opinion",
											"type":     "input",
											"required": true,
											"merge":    true,
										},
									},
								},
							},
						},
					},
				}, nil)

				repo.EXPECT().MergeTicketData(gomock.Any(), int64(999), map[string]interface{}{
					"审核意见": "同意",
				}).Return(nil)

				repo.EXPECT().CreateTaskForm(gomock.Any(), domain.NewID("task_flowx_999"), int64(999), []domain.FormValue{
					{
						Name:  "审核意见",
						Key:   "opinion",
						Type:  "input",
						Value: "同意",
					},
				}).Return(nil)

				dispatcher.EXPECT().Pass(gomock.Any(), domain.TaskPassReq{
					EngineType: domain.EngineTypeFlowx,
					TaskId:     domain.NewID("task_flowx_999"),
					Operator:   "flowx_auditor",
					Comment:    "flowx 审批通过",
					Variables:  map[string]interface{}{"审核意见": "同意"},
				}).Return(nil)

				return repo, dispatcher, wfSvc
			},
			wantErr: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			repo, dispatcherStub, wfStub := tc.mock(ctrl)
			svc := NewService(repo, nil, dispatcherStub, wfStub, nil, nil)

			err := svc.Pass(context.Background(), tc.ticketId, tc.taskId, tc.operator, tc.isAdmin, tc.comment, tc.extraData)
			if tc.wantErr != nil {
				require.Error(t, err)
				assert.True(t, errors.Is(err, tc.wantErr))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestTicketService_Reject(t *testing.T) {
	defaultEasyTicket := domain.Ticket{
		Id:         1001,
		WorkflowId: 10,
		Process: domain.Process{
			EngineType: domain.EngineTypeEasyFlow,
			InstanceID: domain.NewID(1),
		},
	}

	testCases := []struct {
		name         string
		taskId       string
		operator     string
		isAdmin      bool
		comment      string
		targetNodeId string
		terminate    bool
		mock         func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine)
		mockWf       func(ctrl *gomock.Controller) workflowSvc.Service
		wantErr      error
	}{
		{
			name:     "任务已提前处理拦截驳回",
			taskId:   "201",
			operator: "auditor1",
			isAdmin:  false,
			comment:  "驳回",
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("201")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("201"),
					ProcessInstanceID: domain.NewID(1),
					Assignee:          "auditor1",
					IsFinished:        true,
				}, nil)
				return repo, dispatcher
			},
			wantErr: ErrTaskAlreadyFinished,
		},
		{
			name:     "未处理任务成功委托引擎执行驳回",
			taskId:   "202",
			operator: "auditor1",
			isAdmin:  false,
			comment:  "材料不齐，驳回修改",
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("202")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("202"),
					ProcessInstanceID: domain.NewID(1),
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)
				dispatcher.EXPECT().Reject(gomock.Any(), domain.TaskRejectReq{
					EngineType:   domain.EngineTypeEasyFlow,
					TaskId:       domain.NewID("202"),
					Operator:     "auditor1",
					Comment:      "材料不齐，驳回修改",
					AllowedModes: []domain.RejectMode{domain.RejectModeStarter, domain.RejectModeHistory},
				}).Return(nil)
				return repo, dispatcher
			},
			wantErr: nil,
		},
		{
			name:     "越权拦截非指派人驳回",
			taskId:   "203",
			operator: "someone_else",
			isAdmin:  false,
			comment:  "恶意驳回",
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("203")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("203"),
					ProcessInstanceID: domain.NewID(1),
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)
				return repo, dispatcher
			},
			wantErr: domain.ErrTaskUnauthorized,
		},
		{
			name:         "指定驳回目标节点与终止流程成功透传",
			taskId:       "204",
			operator:     "auditor1",
			isAdmin:      false,
			comment:      "一票否决终止",
			targetNodeId: "Start",
			terminate:    true,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("204")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeEasyFlow,
					TaskID:            domain.NewID("204"),
					ProcessInstanceID: domain.NewID(1),
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)
				dispatcher.EXPECT().Reject(gomock.Any(), domain.TaskRejectReq{
					EngineType:   domain.EngineTypeEasyFlow,
					TaskId:       domain.NewID("204"),
					Operator:     "auditor1",
					Comment:      "一票否决终止",
					TargetNodeId: "Start",
					Terminate:    true,
				}).Return(nil)
				return repo, dispatcher
			},
			mockWf: func(ctrl *gomock.Controller) workflowSvc.Service {
				wfSvc := workflowmocks.NewMockIWorkflowCoreService(ctrl)
				wfSvc.EXPECT().Find(gomock.Any(), int64(10)).Return(domain.Workflow{
					Id:         10,
					EngineType: domain.EngineTypeEasyFlow,
					FlowPolicy: domain.FlowPolicy{
						AllowReject: true,
						RejectModes: []domain.RejectMode{domain.RejectModeTerminate},
					},
				}, nil).AnyTimes()
				return wfSvc
			},
			wantErr: nil,
		},
		{
			name:     "flowx收窄仅history_许可模式精确下推",
			taskId:   "task_fx",
			operator: "auditor1",
			comment:  "口径不对请重算",
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(domain.Ticket{
					Id:         1001,
					WorkflowId: 10,
					Process: domain.Process{
						EngineType: domain.EngineTypeFlowx,
						InstanceID: domain.NewID("proc_1"),
					},
				}, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeFlowx, domain.NewID("task_fx")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeFlowx,
					TaskID:            domain.NewID("task_fx"),
					ProcessInstanceID: domain.NewID("proc_1"),
					Assignee:          "auditor1",
					IsFinished:        false,
				}, nil)
				dispatcher.EXPECT().Reject(gomock.Any(), domain.TaskRejectReq{
					EngineType:   domain.EngineTypeFlowx,
					TaskId:       domain.NewID("task_fx"),
					Operator:     "auditor1",
					Comment:      "口径不对请重算",
					AllowedModes: []domain.RejectMode{domain.RejectModeHistory},
				}).Return(nil)
				return repo, dispatcher
			},
			mockWf: func(ctrl *gomock.Controller) workflowSvc.Service {
				wfSvc := workflowmocks.NewMockIWorkflowCoreService(ctrl)
				wfSvc.EXPECT().Find(gomock.Any(), int64(10)).Return(domain.Workflow{
					Id:         10,
					EngineType: domain.EngineTypeFlowx,
					FlowPolicy: domain.FlowPolicy{
						AllowReject: true,
						RejectModes: []domain.RejectMode{domain.RejectModeHistory},
					},
				}, nil).AnyTimes()
				return wfSvc
			},
			wantErr: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			var wf workflowSvc.Service
			if tc.mockWf != nil {
				wf = tc.mockWf(ctrl)
			}
			repo, dispatcherStub := tc.mock(ctrl)
			svc := NewService(repo, nil, dispatcherStub, wf, nil, nil)

			err := svc.Reject(context.Background(), 1001, tc.taskId, tc.operator, tc.isAdmin, tc.comment, tc.targetNodeId, tc.terminate)
			if tc.wantErr != nil {
				require.Error(t, err)
				assert.True(t, errors.Is(err, tc.wantErr))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestTicketService_Transfer(t *testing.T) {
	defaultEasyTicket := domain.Ticket{
		Id:         1001,
		WorkflowId: 10,
		Process: domain.Process{
			EngineType: domain.EngineTypeEasyFlow,
			InstanceID: domain.NewID(1),
		},
	}
	defaultFlowxTicket := domain.Ticket{
		Id:         1001,
		WorkflowId: 10,
		Process: domain.Process{
			EngineType: domain.EngineTypeFlowx,
			InstanceID: domain.NewID("proc_1"),
		},
	}

	testCases := []struct {
		name        string
		taskId      string
		operator    string
		isAdmin     bool
		targetUsers []string
		mock        func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine)
		mockWf      func(ctrl *gomock.Controller) workflowSvc.Service
		wantErr     error
	}{
		{
			name:        "转签目标人为空时拦截",
			taskId:      "301",
			operator:    "auditor1",
			isAdmin:     false,
			targetUsers: nil,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				return repo, enginemocks.NewMockIEngine(ctrl)
			},
			wantErr: domain.ErrInvalidParameter,
		},
		{
			name:        "非指派人转签被越权拦截",
			taskId:      "302",
			operator:    "intruder",
			isAdmin:     false,
			targetUsers: []string{"bob"},
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("302")).Return(domain.TaskContext{
					EngineType: domain.EngineTypeEasyFlow,
					TaskID:     domain.NewID(302),
					Assignee:   "auditor1",
					IsFinished: false,
				}, nil)
				return repo, dispatcher
			},
			wantErr: domain.ErrTaskUnauthorized,
		},
		{
			name:        "合法指派人成功转签",
			taskId:      "303",
			operator:    "auditor1",
			isAdmin:     false,
			targetUsers: []string{"bob"},
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultFlowxTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeFlowx, domain.NewID("303")).Return(domain.TaskContext{
					EngineType: domain.EngineTypeFlowx,
					TaskID:     domain.NewID("303"),
					Assignee:   "auditor1",
					IsFinished: false,
				}, nil)
				dispatcher.EXPECT().Transfer(gomock.Any(), domain.TaskTransferReq{
					EngineType:  domain.EngineTypeFlowx,
					TaskId:      domain.NewID("303"),
					TargetUsers: []string{"bob"},
				}).Return(nil)
				return repo, dispatcher
			},
			mockWf: func(ctrl *gomock.Controller) workflowSvc.Service {
				wfSvc := workflowmocks.NewMockIWorkflowCoreService(ctrl)
				wfSvc.EXPECT().Find(gomock.Any(), int64(10)).Return(domain.Workflow{
					Id:         10,
					EngineType: domain.EngineTypeFlowx,
					FlowPolicy: domain.FlowPolicy{
						AllowTransfer: true,
					},
				}, nil).AnyTimes()
				return wfSvc
			},
			wantErr: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			var wf workflowSvc.Service
			if tc.mockWf != nil {
				wf = tc.mockWf(ctrl)
			}
			repo, dispatcherStub := tc.mock(ctrl)
			svc := NewService(repo, nil, dispatcherStub, wf, nil, nil)

			err := svc.Transfer(context.Background(), 1001, tc.taskId, tc.operator, tc.isAdmin, tc.targetUsers)
			if tc.wantErr != nil {
				require.Error(t, err)
				assert.True(t, errors.Is(err, tc.wantErr))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestTicketService_GetTaskFormConfig(t *testing.T) {
	defaultEasyTicket := domain.Ticket{
		Id:         1001,
		WorkflowId: 10,
		Data: domain.TicketData{
			"server_ip": "10.0.0.1",
		},
		Process: domain.Process{
			EngineType: domain.EngineTypeEasyFlow,
			InstanceID: domain.NewID(1),
		},
	}

	testCases := []struct {
		name       string
		taskId     string
		workflowId int64
		mock       func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService)
		wantLen    int
		wantErr    bool
	}{
		{
			name:       "查询任务信息失败",
			taskId:     "301",
			workflowId: 10,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("301")).Return(domain.TaskContext{}, errors.New("task not found"))
				return repo, dispatcher, wfSvc
			},
			wantErr: true,
		},
		{
			name:       "未匹配到节点返回空配置列表",
			taskId:     "302",
			workflowId: 10,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("302")).Return(domain.TaskContext{
					TaskID:            domain.NewID("302"),
					ProcessInstanceID: domain.NewID(3),
					ProcessID:         10,
					ProcessVersion:    1,
					NodeID:            "node-non-exist",
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(10), 10, 1, domain.EngineTypeEasyFlow).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-other",
								"type": "user",
							},
						},
					},
				}, nil)

				return repo, dispatcher, wfSvc
			},
			wantLen: 0,
			wantErr: false,
		},
		{
			name:       "成功匹配节点并返回表单字段定义",
			taskId:     "303",
			workflowId: 10,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("303")).Return(domain.TaskContext{
					TaskID:            domain.NewID("303"),
					ProcessInstanceID: domain.NewID(4),
					ProcessID:         10,
					ProcessVersion:    1,
					NodeID:            "node-audit",
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(10), 10, 1, domain.EngineTypeEasyFlow).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-audit",
								"type": "user",
								"properties": map[string]interface{}{
									"fields": []interface{}{
										map[string]interface{}{
											"name":     "服务器IP",
											"key":      "server_ip",
											"type":     "input",
											"required": true,
										},
									},
								},
							},
						},
					},
				}, nil)

				repo.EXPECT().FindTaskFormsByTicketID(gomock.Any(), int64(1001)).Return(nil, nil).AnyTimes()

				return repo, dispatcher, wfSvc
			},
			wantLen: 1,
			wantErr: false,
		},
		{
			name:       "驳回后从历史提交快照中精准回填上次操作信息",
			taskId:     "304",
			workflowId: 10,
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine, *workflowmocks.MockService) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(defaultEasyTicket, nil).AnyTimes()
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				wfSvc := workflowmocks.NewMockService(ctrl)

				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeEasyFlow, domain.NewID("304")).Return(domain.TaskContext{
					TaskID:            domain.NewID("304"),
					ProcessInstanceID: domain.NewID(4),
					ProcessID:         10,
					ProcessVersion:    1,
					NodeID:            "node-algo",
				}, nil)

				wfSvc.EXPECT().FindInstanceFlow(gomock.Any(), int64(10), 10, 1, domain.EngineTypeEasyFlow).Return(domain.Workflow{
					FlowData: domain.CanvasData{
						"nodes": []any{
							map[string]any{
								"id":   "node-algo",
								"type": "user",
								"properties": map[string]interface{}{
									"fields": []interface{}{
										map[string]interface{}{
											"name":     "算法 ID",
											"key":      "algo_ci_id",
											"type":     "input",
											"required": true,
										},
									},
								},
							},
						},
					},
				}, nil)

				repo.EXPECT().FindTaskFormsByTicketID(gomock.Any(), int64(1001)).Return([]domain.FormValue{
					{
						Name:  "算法 ID",
						Key:   "algo_ci_id",
						Type:  "input",
						Value: "gitlab-pipeline-9988",
					},
				}, nil)

				return repo, dispatcher, wfSvc
			},
			wantLen: 1,
			wantErr: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			repo, dispatcherStub, wfStub := tc.mock(ctrl)
			svc := NewService(repo, nil, dispatcherStub, wfStub, nil, nil)

			cfg, err := svc.GetTaskFormConfig(context.Background(), 1001, tc.taskId, tc.workflowId)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Len(t, cfg.Fields, tc.wantLen)
				assert.Equal(t, "10.0.0.1", cfg.Values["server_ip"])
				if tc.taskId == "304" {
					assert.Equal(t, "gitlab-pipeline-9988", cfg.Values["algo_ci_id"])
					assert.Equal(t, "gitlab-pipeline-9988", cfg.Values["算法 ID"])
				}
			}
		})
	}
}

func TestConvert_Safe(t *testing.T) {
	// 验证企微审批数据转换：空选项、ID 无连字符等边界条件不触发 Panic
	jsonStr := `{
		"apply_data": {
			"contents": [
				{
					"id": "Selector-12345",
					"control": "Selector",
					"value": {
						"selector": {
							"type": "single",
							"options": []
						}
					}
				},
				{
					"id": "reason_no_hyphen",
					"control": "Textarea",
					"value": {
						"text": "审批原因"
					}
				},
				{
					"id": "Selector-multi",
					"control": "Selector",
					"value": {
						"selector": {
							"type": "multi",
							"options": [
								{
									"value": [{"text": "选项A"}]
								}
							]
						}
					}
				}
			]
		}
	}`

	var oaData workwx.OAApprovalDetail
	err := json.Unmarshal([]byte(jsonStr), &oaData)
	require.NoError(t, err)

	result := convert(nil, oaData)
	require.Len(t, result, 2)
	assert.Equal(t, "reason_no_hyphen", result[0].Key)
	assert.Equal(t, "审批原因", result[0].Value)
	assert.Equal(t, "multi", result[1].Key)
	assert.Equal(t, []string{"选项A"}, result[1].Value)
}

func TestFormatVariableValue(t *testing.T) {
	testCases := []struct {
		name     string
		input    any
		expected any
	}{
		{name: "nil 防 panic 返回空字符串", input: nil, expected: ""},
		{name: "float64 格式化为浮点文本", input: float64(123.45), expected: "123.450000"},
		{name: "字符串保持原样", input: "hello", expected: "hello"},
		{name: "整型保持原样", input: 42, expected: 42},
		{name: "切片转为 JSON 字符串", input: []any{"a", "b"}, expected: `["a","b"]`},
		{name: "字典转为 JSON 字符串", input: map[string]any{"k": "v"}, expected: `{"k":"v"}`},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, formatVariableValue(tc.input))
		})
	}
}

func TestTicketService_GetRejectTargets(t *testing.T) {
	testCases := []struct {
		name    string
		mock    func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine)
		mockWf  func(ctrl *gomock.Controller) workflowSvc.Service
		wantLen int
		wantErr bool
	}{
		{
			name: "成功查询到可驳回目标节点",
			mock: func(ctrl *gomock.Controller) (*repomocks.MockTicketRepository, *enginemocks.MockIEngine) {
				repo := repomocks.NewMockTicketRepository(ctrl)
				repo.EXPECT().Detail(gomock.Any(), int64(1001)).Return(domain.Ticket{
					Id:         1001,
					WorkflowId: 10,
					Process: domain.Process{
						EngineType: domain.EngineTypeFlowx,
						InstanceID: domain.NewID("proc_1"),
					},
				}, nil)
				dispatcher := enginemocks.NewMockIEngine(ctrl)
				dispatcher.EXPECT().GetTaskContext(gomock.Any(), domain.EngineTypeFlowx, domain.NewID("task_1")).Return(domain.TaskContext{
					EngineType:        domain.EngineTypeFlowx,
					TaskID:            domain.NewID("task_1"),
					ProcessInstanceID: domain.NewID("proc_1"),
				}, nil)
				dispatcher.EXPECT().GetRejectTargets(gomock.Any(), domain.EngineTypeFlowx, domain.NewID("task_1")).Return([]domain.RejectTarget{
					{NodeID: "Start", NodeName: "发起人 (重新填报)", NodeType: "START", IsStarter: true},
					{NodeID: "node_audit", NodeName: "主管审批", NodeType: "APPROVAL", IsStarter: false},
				}, nil)
				return repo, dispatcher
			},
			mockWf: func(ctrl *gomock.Controller) workflowSvc.Service {
				wfSvc := workflowmocks.NewMockIWorkflowCoreService(ctrl)
				wfSvc.EXPECT().Find(gomock.Any(), int64(10)).Return(domain.Workflow{
					Id:         10,
					EngineType: domain.EngineTypeFlowx,
					FlowPolicy: domain.FlowPolicy{
						AllowReject: true,
						RejectModes: []domain.RejectMode{domain.RejectModeStarter, domain.RejectModeHistory},
					},
				}, nil).AnyTimes()
				return wfSvc
			},
			wantLen: 2,
			wantErr: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			var wf workflowSvc.Service
			if tc.mockWf != nil {
				wf = tc.mockWf(ctrl)
			}
			repo, dispatcher := tc.mock(ctrl)
			svc := NewService(repo, nil, dispatcher, wf, nil, nil)

			targets, err := svc.GetRejectTargets(context.Background(), 1001, "task_1")
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Len(t, targets, tc.wantLen)
				assert.True(t, targets[0].IsStarter)
			}
		})
	}
}

func TestTicketService_GetByProcessInstanceScoped(t *testing.T) {
	testCases := []struct {
		name       string
		repoTicket domain.Ticket
		repoErr    error
		wantErr    error
		wantID     int64
	}{
		{
			name:       "可见工单正常返回并挂载流程策略",
			repoTicket: domain.Ticket{Id: 1001, CreateBy: "alice"},
			wantID:     1001,
		},
		{
			name:    "查无可见记录统一抛不可访问_隐藏不存在与越权差异",
			repoErr: repository.ErrTicketNotFound,
			wantErr: domain.ErrTicketNotAccessible,
		},
		{
			name:    "其他仓储错误保留根因不被吞没",
			repoErr: errors.New("db down"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			repo := repomocks.NewMockTicketRepository(ctrl)
			repo.EXPECT().DetailByProcessInstanceScoped(gomock.Any(), domain.NewID("inst_1")).
				Return(tc.repoTicket, tc.repoErr)

			svc := NewService(repo, nil, nil, nil, nil, nil)
			ticket, err := svc.GetByProcessInstanceScoped(context.Background(), domain.NewID("inst_1"))
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				return
			}
			if tc.repoErr != nil {
				require.Error(t, err)
				assert.ErrorContains(t, err, "db down")
				assert.NotErrorIs(t, err, domain.ErrTicketNotAccessible)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantID, ticket.Id)
		})
	}
}

func TestCreateBizTicketReusesExistingWithoutStartingWorkflowAgain(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := repomocks.NewMockTicketRepository(ctrl)
	svc := &ticketService{repo: repo}
	req := domain.Ticket{
		BizID: 42, Key: "headscale-node-12-100", WorkflowId: 3, TemplateId: 4,
		Provide: domain.SYSTEM, CreateBy: "headscale-webhook",
	}
	existing := req
	existing.Id = 99
	existing.Status = domain.END
	repo.EXPECT().CreateBizTicket(gomock.Any(), req).Return(existing, false, nil)

	got, isNew, err := svc.CreateBizTicket(context.Background(), req)
	require.NoError(t, err)
	assert.False(t, isNew)
	require.Equal(t, existing, got)
}

func TestCreateBizTicketResolvesCreateByFromWorkflowPolicy(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := repomocks.NewMockTicketRepository(ctrl)
	wf := workflowmocks.NewMockService(ctrl)
	userMock := usermocks.NewMockUserServiceClient(ctrl)

	wf.EXPECT().Find(gomock.Any(), int64(3)).Return(domain.Workflow{
		Id:         3,
		EngineType: domain.EngineTypeFlowx,
		FlowPolicy: domain.FlowPolicy{
			AllowReject:     true,
			ApplicantField:  "username",
			ApplicantSource: string(flowdsl.IdentitySourceFeishuUnion),
		},
	}, nil)
	userMock.EXPECT().QueryByIdentities(gomock.Any(), &userv1.QueryByIdentitiesReq{
		IdentityType: string(flowdsl.IdentitySourceFeishuUnion),
		Values:       []string{"on_ce14d7"},
	}).Return(&userv1.QueryUsersResp{
		Users: []*userv1.User{{Id: 6, Username: "luankz"}},
	}, nil)

	want := domain.Ticket{
		BizID: 17, Key: "headscale-node-6", WorkflowId: 3, TemplateId: 4,
		Provide: domain.SYSTEM, CreateBy: "luankz",
		Data: domain.TicketData{"username": "on_ce14d7"},
	}
	created := want
	created.Id = 1148
	repo.EXPECT().CreateBizTicket(gomock.Any(), want).Return(created, false, nil)

	svc := NewService(repo, nil, nil, wf, nil, userMock)
	got, isNew, err := svc.CreateBizTicket(context.Background(), domain.Ticket{
		BizID: 17, Key: "headscale-node-6", WorkflowId: 3, TemplateId: 4,
		Provide: domain.SYSTEM, CreateBy: "headscale-webhook",
		Data: domain.TicketData{"username": "on_ce14d7"},
	})
	require.NoError(t, err)
	assert.False(t, isNew)
	assert.Equal(t, "luankz", got.CreateBy)
}

func TestCreateTicketManualSubmitMode(t *testing.T) {
	testCases := []struct {
		name      string
		mode      domain.ManualSubmitMode
		forbidden bool
	}{
		{name: "旧模板允许人工提交"},
		{name: "目录模板允许人工提交", mode: domain.MANUAL_SUBMIT_CATALOG},
		{name: "停用模板在写库前拦截", mode: domain.MANUAL_SUBMIT_DISABLED, forbidden: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			templates := repomocks.NewMockITemplateRepository(ctrl)
			tickets := repomocks.NewMockTicketRepository(ctrl)
			svc := &ticketService{repo: tickets, templateSvc: templateSvc.NewTemplateService(templates, nil)}
			req := domain.Ticket{TemplateId: 1, WorkflowId: 2, CreateBy: "alice", Provide: domain.SYSTEM}
			templates.EXPECT().DetailTemplate(gomock.Any(), req.TemplateId).Return(domain.Template{ManualSubmitMode: tc.mode}, nil)
			writeErr := errors.New("测试在写库处结束")
			if !tc.forbidden {
				tickets.EXPECT().CreateTicket(gomock.Any(), req).Return(int64(0), writeErr)
			}
			err := svc.CreateTicket(context.Background(), req)
			if tc.forbidden {
				bizErr, ok := errors.AsType[*errs.Error](err)
				require.True(t, ok)
				assert.Equal(t, "TEMPLATE_MANUAL_SUBMIT_DISABLED", bizErr.Reason)
				return
			}
			require.ErrorIs(t, err, writeErr)
		})
	}
}
