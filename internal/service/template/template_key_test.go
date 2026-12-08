package template

import (
	"context"
	"testing"

	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	"github.com/Duke1616/eflow/internal/repository"
	repomocks "github.com/Duke1616/eflow/internal/repository/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestService_ResolveTemplate(t *testing.T) {
	testCases := []struct {
		name       string
		templateID int64
		key        string
		// setup 为空表示该用例必须在触库前就被拦截，gomock 未声明的调用会直接失败，天然完成校验
		setup     func(repo *repomocks.MockITemplateRepository)
		wantID    int64
		wantKey   string
		wantErrRe string
		wantErrIs error
	}{
		{
			name:       "同时传 ID 与 key 因寻址歧义被拒绝",
			templateID: 1001,
			key:        "ecs-apply",
			wantErrRe:  "TEMPLATE_ADDRESSING_AMBIGUOUS",
		},
		{
			name:      "两者都不传时要求补齐寻址",
			wantErrRe: "TEMPLATE_ADDRESSING_REQUIRED",
		},
		{
			name:      "寻址键格式非法在触库前拦截",
			key:       "ECS-Apply",
			wantErrRe: "TEMPLATE_KEY_INVALID",
		},
		{
			name:       "按 key 命中已绑定流程的模板",
			key:        "ecs-apply",
			templateID: 0,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().DetailTemplateByKey(gomock.Any(), "ecs-apply").
					Return(domain.Template{Id: 1001, Key: "ecs-apply", WorkflowId: 77}, nil)
			},
			wantID:  1001,
			wantKey: "ecs-apply",
		},
		{
			name:       "按 key 未命中返回模板不存在",
			key:        "not-exist",
			templateID: 0,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().DetailTemplateByKey(gomock.Any(), "not-exist").
					Return(domain.Template{}, repository.ErrTemplateNotFound)
			},
			wantErrRe: "TEMPLATE_NOT_FOUND",
			wantErrIs: repository.ErrTemplateNotFound,
		},
		{
			name:       "按 ID 命中已绑定流程的模板",
			templateID: 1001,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().DetailTemplate(gomock.Any(), int64(1001)).
					Return(domain.Template{Id: 1001, WorkflowId: 77}, nil)
			},
			wantID: 1001,
		},
		{
			name:       "模板未绑定工作流在寻址阶段即拒绝",
			templateID: 1001,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().DetailTemplate(gomock.Any(), int64(1001)).
					Return(domain.Template{Id: 1001}, nil)
			},
			wantErrRe: "TEMPLATE_WORKFLOW_UNBOUND",
		},
		{
			name:       "按 key 寻址未绑定工作流时回显调用方传入的 key",
			key:        "legacy-form",
			templateID: 0,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().DetailTemplateByKey(gomock.Any(), "legacy-form").
					Return(domain.Template{Id: 1002, Key: "legacy-form"}, nil)
			},
			wantErrRe: "TEMPLATE_WORKFLOW_UNBOUND",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			repo := repomocks.NewMockITemplateRepository(ctrl)
			if tc.setup != nil {
				tc.setup(repo)
			}
			svc := NewTemplateService(repo, nil)

			tpl, err := svc.ResolveTemplate(context.Background(), tc.templateID, tc.key)
			if tc.wantErrRe != "" || tc.wantErrIs != nil {
				require.Error(t, err)
				if tc.wantErrRe != "" {
					assert.True(t, errs.IsReason(err, tc.wantErrRe), "期望业务代号 %s，实际错误：%v", tc.wantErrRe, err)
				}
				if tc.wantErrIs != nil {
					assert.ErrorIs(t, err, tc.wantErrIs)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantID, tpl.Id)
			assert.Equal(t, tc.wantKey, tpl.Key)
		})
	}
}

func TestService_UpdateTemplate_Key(t *testing.T) {
	testCases := []struct {
		name      string
		reqKey    string
		existKey  string
		needQuery bool
		setup     func(repo *repomocks.MockITemplateRepository)
		wantErrRe string
	}{
		{
			// 前端与企微同步路径普遍整体覆盖更新且不带 key，此时不得触碰 key 列，也不该产生额外读
			name: "请求不带寻址键时保持原值且不额外查库",
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().UpdateTemplate(gomock.Any(), gomock.Any()).Return(int64(1), nil)
			},
		},
		{
			name:      "存量模板首次补设寻址键被允许",
			reqKey:    "ecs-apply",
			existKey:  "",
			needQuery: true,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().UpdateTemplate(gomock.Any(), gomock.Any()).Return(int64(1), nil)
			},
		},
		{
			name:      "提交与已发布一致的寻址键视为无变更",
			reqKey:    "ecs-apply",
			existKey:  "ecs-apply",
			needQuery: true,
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().UpdateTemplate(gomock.Any(), gomock.Any()).Return(int64(1), nil)
			},
		},
		{
			name:      "已发布的寻址键禁止改名以免外部集成静默失效",
			reqKey:    "new-key",
			existKey:  "ecs-apply",
			needQuery: true,
			wantErrRe: "TEMPLATE_KEY_IMMUTABLE",
		},
		{
			name:      "非法格式的寻址键在查库前拦截",
			reqKey:    "Bad Key",
			wantErrRe: "TEMPLATE_KEY_INVALID",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			repo := repomocks.NewMockITemplateRepository(ctrl)
			if tc.needQuery {
				repo.EXPECT().DetailTemplate(gomock.Any(), int64(1001)).
					Return(domain.Template{Id: 1001, Key: tc.existKey}, nil)
			}
			if tc.setup != nil {
				tc.setup(repo)
			}
			svc := NewTemplateService(repo, nil)

			_, err := svc.UpdateTemplate(context.Background(), domain.Template{Id: 1001, Key: tc.reqKey})
			if tc.wantErrRe != "" {
				require.Error(t, err)
				assert.True(t, errs.IsReason(err, tc.wantErrRe), "期望业务代号 %s，实际错误：%v", tc.wantErrRe, err)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestService_CreateTemplate_Key(t *testing.T) {
	testCases := []struct {
		name      string
		key       string
		setup     func(repo *repomocks.MockITemplateRepository)
		wantID    int64
		wantErrRe string
	}{
		{
			name:      "未传寻址键被拒绝",
			wantErrRe: "TEMPLATE_KEY_INVALID",
		},
		{
			name: "合法寻址键创建成功",
			key:  "ecs-apply",
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().CreateTemplate(gomock.Any(), gomock.Any()).Return(int64(1002), nil)
			},
			wantID: 1002,
		},
		{
			name:      "格式非法的寻址键被拒绝",
			key:       "1-ecs",
			wantErrRe: "TEMPLATE_KEY_INVALID",
		},
		{
			name: "仓储层的唯一索引冲突原样上抛供上层转 409",
			key:  "ecs-apply",
			setup: func(repo *repomocks.MockITemplateRepository) {
				repo.EXPECT().CreateTemplate(gomock.Any(), gomock.Any()).
					Return(int64(0), repository.ErrTemplateKeyDuplicated)
			},
			wantErrRe: "TEMPLATE_KEY_DUPLICATED",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			repo := repomocks.NewMockITemplateRepository(ctrl)
			if tc.setup != nil {
				tc.setup(repo)
			}
			svc := NewTemplateService(repo, nil)

			id, err := svc.CreateTemplate(context.Background(), domain.Template{Key: tc.key})
			if tc.wantErrRe != "" {
				require.Error(t, err)
				assert.True(t, errs.IsReason(err, tc.wantErrRe), "期望业务代号 %s，实际错误：%v", tc.wantErrRe, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantID, id)
		})
	}
}
