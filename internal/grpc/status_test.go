package grpc

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestToStatus(t *testing.T) {
	testCases := []struct {
		name       string
		err        error
		wantCode   codes.Code
		wantMsg    string
		wantReason string
		wantMeta   map[string]string
	}{
		{
			name:     "空错误不产生状态",
			err:      nil,
			wantCode: codes.OK,
		},
		{
			name:       "400 参数错误映射为 InvalidArgument",
			err:        errs.BadRequest("TEMPLATE_KEY_INVALID", "模板 key 非法"),
			wantCode:   codes.InvalidArgument,
			wantMsg:    "模板 key 非法",
			wantReason: "TEMPLATE_KEY_INVALID",
		},
		{
			name:       "404 映射为 NotFound",
			err:        errs.NotFound("TEMPLATE_NOT_FOUND", "工单模板不存在或已删除"),
			wantCode:   codes.NotFound,
			wantMsg:    "工单模板不存在或已删除",
			wantReason: "TEMPLATE_NOT_FOUND",
		},
		{
			name:       "409 状态冲突映射为 FailedPrecondition 而非 AlreadyExists",
			err:        errs.Conflict("TASK_ALREADY_SUCCEEDED", "任务已审批完成"),
			wantCode:   codes.FailedPrecondition,
			wantReason: "TASK_ALREADY_SUCCEEDED",
		},
		{
			name:       "403 映射为 PermissionDenied",
			err:        errs.Forbidden("NOT_ASSIGNEE", "非当前处理人"),
			wantCode:   codes.PermissionDenied,
			wantReason: "NOT_ASSIGNEE",
		},
		{
			name:       "401 映射为 Unauthenticated",
			err:        errs.Unauthorized("MISSING_TENANT", "缺少租户上下文"),
			wantCode:   codes.Unauthenticated,
			wantReason: "MISSING_TENANT",
		},
		{
			name:       "元数据随 ErrorInfo 一并透传",
			err:        errs.BadRequest("VALUE_TOO_LONG", "字段超长").WithMetadata(map[string]string{"field": "desc"}),
			wantCode:   codes.InvalidArgument,
			wantReason: "VALUE_TOO_LONG",
			wantMeta:   map[string]string{"field": "desc"},
		},
		{
			name:     "未识别的 HTTP 码兜底为 Internal 但仍保留业务代号",
			err:      errs.New(http.StatusTeapot, "TEAPOT", "我是茶壶"),
			wantCode: codes.Internal,
			wantMsg:  "我是茶壶",
			// 代号不因兜底而丢失：调用方即便拿到 Internal，也应能按 Reason 定位是哪条规则触发的
			wantReason: "TEAPOT",
		},
		{
			name:       "被包装的结构化错误仍可萃取业务代号",
			err:        fmt.Errorf("读取工单模板失败: %w", errs.NotFound("TEMPLATE_NOT_FOUND", "工单模板不存在或已删除")),
			wantCode:   codes.NotFound,
			wantMsg:    "工单模板不存在或已删除",
			wantReason: "TEMPLATE_NOT_FOUND",
		},
		{
			name:     "非结构化错误保留原始文案便于排障",
			err:      errors.New("Error 1406: Data too long for column 'data'"),
			wantCode: codes.Internal,
			wantMsg:  "Error 1406: Data too long for column 'data'",
		},
		{
			// 领域层 Validate 只包 ErrInvalidParameter 哨兵，若不在出口纠正语义，
			// 集成方传错字段会收到 Internal，只能提工单等研发查日志
			name:       "领域参数哨兵被纠正为 InvalidArgument",
			err:        fmt.Errorf("创建工单失败: %w", fmt.Errorf("%w: 工单创建人不能为空", domain.ErrInvalidParameter)),
			wantCode:   codes.InvalidArgument,
			wantMsg:    "创建工单失败: 参数校验错误: 工单创建人不能为空",
			wantReason: "INVALID_PARAMETER",
		},
		{
			name:     "已是状态错误的下游错误原样透传不覆盖码",
			err:      status.Error(codes.Unavailable, "下游连接中断"),
			wantCode: codes.Unavailable,
			wantMsg:  "下游连接中断",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := ToStatus(tc.err)
			if tc.err == nil {
				assert.NoError(t, got)
				return
			}

			st, ok := status.FromError(got)
			require.True(t, ok)
			assert.Equal(t, tc.wantCode, st.Code())
			if tc.wantMsg != "" {
				assert.Equal(t, tc.wantMsg, st.Message())
			}

			reason, metadata := reasonFromDetails(st)
			assert.Equal(t, tc.wantReason, reason)
			if tc.wantMeta != nil {
				assert.Equal(t, tc.wantMeta, metadata)
			}
		})
	}
}

// TestToStatusFromStatusRoundTrip 锁死双向映射：SDK 侧据 Reason 分支、据 code 还原 HTTP 语义，
// 任何一侧改表而没有同步另一侧，集成方的错误分支就会静默失效
func TestToStatusFromStatusRoundTrip(t *testing.T) {
	testCases := []struct {
		name     string
		src      *errs.Error
		wantCode codes.Code
	}{
		{"模板寻址歧义", errs.BadRequest("TEMPLATE_ADDRESSING_AMBIGUOUS", "只能二选一"), codes.InvalidArgument},
		{"寻址键重名", errs.Conflict("TEMPLATE_KEY_DUPLICATED", "该模板 key 已被占用"), codes.FailedPrecondition},
		{"工单不存在", errs.NotFound("TICKET_NOT_FOUND", "工单不存在"), codes.NotFound},
		{"系统内部故障", errs.InternalServer("UNKNOWN", "系统内部错误"), codes.Internal},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			st, ok := status.FromError(ToStatus(tc.src))
			require.True(t, ok)
			assert.Equal(t, tc.wantCode, st.Code())

			restored := FromStatus(st.Err())
			biz, ok := errors.AsType[*errs.Error](restored)
			require.True(t, ok, "还原结果必须是结构化错误，实际类型 %T", restored)
			assert.Equal(t, tc.src.Reason, biz.Reason)
			assert.Equal(t, tc.src.Message, biz.Message)
			assert.Equal(t, tc.src.Code, biz.Code)
			// 根因必须保留，否则服务端日志里查不到原始状态错误
			assert.ErrorIs(t, biz, st.Err())
		})
	}
}

func TestFromStatus(t *testing.T) {
	testCases := []struct {
		name       string
		err        error
		wantErr    bool
		wantCode   int32
		wantReason string
	}{
		{
			name:    "空错误返回空",
			err:     nil,
			wantErr: false,
		},
		{
			name:     "非状态错误原样返回不伪造语义码",
			err:      errors.New("connection refused"),
			wantErr:  true,
			wantCode: http.StatusInternalServerError,
		},
		{
			name:     "OK 状态视为无错误",
			err:      status.Error(codes.OK, ""),
			wantErr:  false,
			wantCode: http.StatusOK,
		},
		{
			name:     "无 ErrorInfo 的异构服务错误以码名兜底",
			err:      status.Error(codes.NotFound, "record missing"),
			wantErr:  true,
			wantCode: http.StatusNotFound,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := FromStatus(tc.err)
			if !tc.wantErr {
				assert.NoError(t, got)
				return
			}
			require.Error(t, got)
			assert.Equal(t, tc.wantCode, errs.Code(got))
			if tc.wantReason != "" {
				assert.Equal(t, tc.wantReason, errs.Reason(got))
			}
		})
	}

	t.Run("无 ErrorInfo 时以 gRPC 码名兜底 Reason", func(t *testing.T) {
		got := FromStatus(status.Error(codes.NotFound, "record missing"))
		assert.Equal(t, "NotFound", errs.Reason(got))
		assert.Equal(t, "record missing", errs.Message(got))
	})

	t.Run("携带 ErrorInfo 时还原原始业务代号", func(t *testing.T) {
		st := status.New(codes.NotFound, "工单模板不存在或已删除")
		st, err := st.WithDetails(&errdetails.ErrorInfo{
			Reason:   "TEMPLATE_NOT_FOUND",
			Domain:   ErrorDomain,
			Metadata: map[string]string{"template_key": "ecs-apply"},
		})
		require.NoError(t, err)

		got := FromStatus(st.Err())
		require.Error(t, got)
		assert.True(t, errs.IsReason(got, "TEMPLATE_NOT_FOUND"))
		biz, ok := errors.AsType[*errs.Error](got)
		require.True(t, ok)
		assert.Equal(t, map[string]string{"template_key": "ecs-apply"}, biz.Metadata)
	})
}

func TestIsRetryable(t *testing.T) {
	testCases := []struct {
		name string
		err  error
		want bool
	}{
		{"无错误不重试", nil, false},
		{"服务不可用可重试", status.Error(codes.Unavailable, "no server"), true},
		{"限流可退避重试", status.Error(codes.ResourceExhausted, "rate limited"), true},
		{"超时可重试", status.Error(codes.DeadlineExceeded, "timeout"), true},
		{"写冲突可重试", status.Error(codes.Aborted, "concurrent"), true},
		{"参数错误重试无意义", status.Error(codes.InvalidArgument, "bad"), false},
		{"状态冲突重试无意义", status.Error(codes.FailedPrecondition, "already ended"), false},
		{"未授权重试无意义", status.Error(codes.PermissionDenied, "denied"), false},
		{"非状态错误不重试", errors.New("boom"), false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsRetryable(tc.err))
		})
	}
}
