package hook

import (
	"context"
	"testing"

	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	usermocks "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1/mocks"
	"github.com/Duke1616/eflow/pkg/flowx"
	flowxModel "github.com/Duke1616/eflow/pkg/flowx/model"
	"github.com/Duke1616/eflow/pkg/flowx/storage/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestRegisterAssigneeHook(t *testing.T) {
	testCases := []struct {
		name         string
		nodeAssignee string
		variables    flowxModel.Variables
		mockFn       func(u *usermocks.MockUserServiceClient)
		wantAssignee string
	}{
		{
			name:         "feishu.union_id映射为内部用户名并生成待办任务",
			nodeAssignee: "template:feishu.union_id:approver_feishu",
			variables:    flowxModel.Variables{"approver_feishu": "on_feishu_88"},
			mockFn: func(u *usermocks.MockUserServiceClient) {
				u.EXPECT().QueryByIdentities(gomock.Any(), &userv1.QueryByIdentitiesReq{
					IdentityType: "feishu.union_id",
					Values:       []string{"on_feishu_88"},
				}).Return(&userv1.QueryUsersResp{
					Users: []*userv1.User{{Id: 10, Username: "real_approver"}},
				}, nil)
			},
			wantAssignee: "real_approver",
		},
		{
			name:         "username默认来源直接查用户名",
			nodeAssignee: "template:username:owner",
			variables:    flowxModel.Variables{"owner": "alice"},
			mockFn: func(u *usermocks.MockUserServiceClient) {
				u.EXPECT().QueryByUsernames(gomock.Any(), &userv1.QueryByUsernamesReq{
					Usernames: []string{"alice"},
				}).Return(&userv1.QueryUsersResp{
					Users: []*userv1.User{{Id: 11, Username: "alice"}},
				}, nil)
			},
			wantAssignee: "alice",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			userMock := usermocks.NewMockUserServiceClient(ctrl)
			tc.mockFn(userMock)

			store := memory.NewStorage()
			eng := flowx.NewEngine(store)
			RegisterAssigneeHook(eng, userMock)

			def := flowxModel.ProcessDefinition{
				Key:     "test_template_assignee",
				Version: 1,
				Nodes: []flowxModel.NodeSpec{
					{ID: "start", Name: "开始", Type: flowxModel.NodeStart},
					{
						ID:        "audit",
						Name:      "人工审批",
						Type:      flowxModel.NodeApproval,
						SignRule:  flowxModel.SignOneVote,
						Assignees: []string{tc.nodeAssignee},
						Hooks:     []string{HookResolveAssignees},
					},
					{ID: "end", Name: "结束", Type: flowxModel.NodeEnd},
				},
				Edges: []flowxModel.EdgeSpec{
					{Source: "start", Target: "audit"},
					{Source: "audit", Target: "end"},
				},
			}

			instID, err := eng.Start(context.Background(), flowx.StartReq{
				Def:       def,
				Starter:   "api_bot",
				Variables: tc.variables,
			})
			require.NoError(t, err)

			tasks, _, err := store.ListPendingTasks(context.Background(), flowxModel.PendingTaskQuery{
				Assignee: tc.wantAssignee,
			})
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			assert.Equal(t, instID, tasks[0].InstanceID)
			assert.Equal(t, tc.wantAssignee, tasks[0].Assignee)
		})
	}
}
