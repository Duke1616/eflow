package identity

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/pkg/flowdsl"
	"github.com/samber/lo"
)

// ExtractStringSlice 从任意表单字段值（string / []string / []any）安全提取去重后的非空字符串列表。
func ExtractStringSlice(val any) []string {
	var raw []string
	switch v := val.(type) {
	case string:
		raw = []string{v}
	case []string:
		raw = v
	case []any:
		raw = lo.FilterMap(v, func(item any, _ int) (string, bool) {
			s, ok := item.(string)
			return s, ok
		})
	default:
		return nil
	}

	return lo.Uniq(lo.FilterMap(raw, func(s string, _ int) (string, bool) {
		trimmed := strings.TrimSpace(s)
		return trimmed, trimmed != ""
	}))
}

// ExtractTemplateFields 规范化模板规则中的字段名列表：
// 兼容前端传 [templateId, fieldName]（如 ["35", "approver"]）与直接传 [fieldName] 两种形态。
func ExtractTemplateFields(values []string) []string {
	if len(values) == 2 {
		if _, err := strconv.ParseInt(strings.TrimSpace(values[0]), 10, 64); err == nil {
			if field := strings.TrimSpace(values[1]); field != "" {
				return []string{field}
			}
		}
	}
	return lo.FilterMap(values, func(v string, _ int) (string, bool) {
		trimmed := strings.TrimSpace(v)
		return trimmed, trimmed != ""
	})
}

// ResolveUsers 根据指定的身份来源（username / feishu.union_id / wechat.user_id 等）批量查询 EIAM 内部用户实体。
func ResolveUsers(ctx context.Context, userSvc userv1.UserServiceClient, source flowdsl.IdentitySource, values []string) ([]domain.User, error) {
	validVals := lo.Uniq(lo.FilterMap(values, func(v string, _ int) (string, bool) {
		trimmed := strings.TrimSpace(v)
		return trimmed, trimmed != ""
	}))
	if len(validVals) == 0 {
		return nil, nil
	}
	if userSvc == nil {
		return nil, fmt.Errorf("用户服务未初始化，无法解析身份标识[%s]", source)
	}

	var (
		resp *userv1.QueryUsersResp
		err  error
		desc string
	)
	if source == "" || source == flowdsl.IdentitySourceUsername {
		desc = "按用户名查询用户失败"
		resp, err = userSvc.QueryByUsernames(ctx, &userv1.QueryByUsernamesReq{Usernames: validVals})
	} else {
		desc = fmt.Sprintf("按外部身份标识[%s]查询用户失败", source)
		resp, err = userSvc.QueryByIdentities(ctx, &userv1.QueryByIdentitiesReq{
			IdentityType: string(source),
			Values:       validVals,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", desc, err)
	}
	if resp == nil || resp.GetErrorCode() != userv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return nil, fmt.Errorf("%s: %s", desc, resp.GetErrorMessage())
	}

	return ToDomainUsers(resp.GetUsers()), nil
}

// ResolveApplicantUsername 结合流程全局策略从工单表单中反查真实发起人用户名；
// 未配置、未命中或 EIAM 异常时安全降级返回 fallback（即工单 CreateBy）。
func ResolveApplicantUsername(ctx context.Context, userSvc userv1.UserServiceClient, policy domain.FlowPolicy, data map[string]any, fallback string) string {
	if policy.ApplicantField == "" || userSvc == nil || data == nil {
		return fallback
	}
	vals := ExtractStringSlice(data[policy.ApplicantField])
	if len(vals) == 0 {
		return fallback
	}
	users, err := ResolveUsers(ctx, userSvc, flowdsl.IdentitySource(policy.ApplicantSource), vals)
	if err != nil || len(users) == 0 || strings.TrimSpace(users[0].Username) == "" {
		return fallback
	}
	return users[0].Username
}

// ToDomainUsers 将 EIAM gRPC User 列表转换为内部 domain.User 切片。
func ToDomainUsers(src []*userv1.User) []domain.User {
	return lo.FilterMap(src, func(user *userv1.User, _ int) (domain.User, bool) {
		if user == nil || user.GetId() <= 0 {
			return domain.User{}, false
		}
		return domain.User{
			Id: user.GetId(), DepartmentId: user.GetDepartmentId(), Username: user.GetUsername(),
			DisplayName: user.GetDisplayName(), Email: user.GetEmail(), Phone: user.GetPhone(),
			LarkUserId: user.GetLarkUserId(), WechatUserId: user.GetWechatUserId(),
		}, true
	})
}
