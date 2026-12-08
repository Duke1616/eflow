package strategy

import (
	"context"
	"testing"

	notificationv1 "github.com/Duke1616/eflow/api/proto/gen/ealert/notification/v1"
	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	usermocks "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1/mocks"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/pkg/flowdsl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestService_ResolveUsersBySource(t *testing.T) {
	testCases := []struct {
		name    string
		source  flowdsl.IdentitySource
		values  []string
		mockFn  func(u *usermocks.MockUserServiceClient)
		wantIDs []int64
		wantErr bool
	}{
		{
			name:   "默认username走QueryByUsernames",
			source: "",
			values: []string{"alice", "alice", " "},
			mockFn: func(u *usermocks.MockUserServiceClient) {
				u.EXPECT().QueryByUsernames(gomock.Any(), &userv1.QueryByUsernamesReq{
					Usernames: []string{"alice"},
				}).Return(&userv1.QueryUsersResp{
					Users: []*userv1.User{{Id: 101, Username: "alice", DisplayName: "爱丽丝"}},
				}, nil)
			},
			wantIDs: []int64{101},
		},
		{
			name:   "feishu.union_id走QueryByIdentities",
			source: flowdsl.IdentitySourceFeishuUnion,
			values: []string{"on_feishu_1"},
			mockFn: func(u *usermocks.MockUserServiceClient) {
				u.EXPECT().QueryByIdentities(gomock.Any(), &userv1.QueryByIdentitiesReq{
					IdentityType: "feishu.union_id",
					Values:       []string{"on_feishu_1"},
				}).Return(&userv1.QueryUsersResp{
					Users: []*userv1.User{{Id: 202, Username: "zhangsan", DisplayName: "张三", LarkUserId: "lark_202"}},
				}, nil)
			},
			wantIDs: []int64{202},
		},
		{
			name:   "wechat.user_id走QueryByIdentities",
			source: flowdsl.IdentitySourceWechatUser,
			values: []string{"wx_u_9"},
			mockFn: func(u *usermocks.MockUserServiceClient) {
				u.EXPECT().QueryByIdentities(gomock.Any(), &userv1.QueryByIdentitiesReq{
					IdentityType: "wechat.user_id",
					Values:       []string{"wx_u_9"},
				}).Return(&userv1.QueryUsersResp{
					Users: []*userv1.User{{Id: 303, Username: "lisi", WechatUserId: "wx_u_9"}},
				}, nil)
			},
			wantIDs: []int64{303},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			userMock := usermocks.NewMockUserServiceClient(ctrl)
			if tc.mockFn != nil {
				tc.mockFn(userMock)
			}

			svc := NewService(userMock, nil, nil, nil, nil, nil, nil)
			users, err := svc.ResolveUsersBySource(context.Background(), tc.source, tc.values)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			var gotIDs []int64
			for _, u := range users {
				gotIDs = append(gotIDs, u.Id)
			}
			assert.Equal(t, tc.wantIDs, gotIDs)
		})
	}
}

func TestService_BuildRecipientSelectors_TemplateSource(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	userMock := usermocks.NewMockUserServiceClient(ctrl)
	userMock.EXPECT().QueryByIdentities(gomock.Any(), &userv1.QueryByIdentitiesReq{
		IdentityType: "feishu.union_id",
		Values:       []string{"on_123"},
	}).Return(&userv1.QueryUsersResp{
		Users: []*userv1.User{{Id: 88, Username: "real_approver"}},
	}, nil)

	svc := NewService(userMock, nil, nil, nil, nil, nil, nil).(*service)
	info := &Info{
		FlowContext: FlowContext{
			Ticket: domain.Ticket{
				CreateBy: "api_bot",
				Data: domain.TicketData{
					"approver_feishu": "on_123",
				},
			},
		},
	}
	assignees := []flowdsl.Assignee{
		{
			Rule:   flowdsl.TEMPLATE,
			Values: []string{"approver_feishu"},
			Source: flowdsl.IdentitySourceFeishuUnion,
		},
	}

	selectors, err := svc.buildRecipientSelectors(context.Background(), info, assignees)
	require.NoError(t, err)
	require.Len(t, selectors, 1)
	assert.Equal(t, notificationv1.RecipientSelectorType_RECIPIENT_USER, selectors[0].Type)
	assert.Equal(t, []int64{88}, selectors[0].TargetIds)
}
