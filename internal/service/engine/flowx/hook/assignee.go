package hook

import (
	"context"
	"strings"
	"time"

	userv1 "github.com/Duke1616/eflow/api/proto/gen/eiam/user/v1"
	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/pkg/flowdsl"
	"github.com/Duke1616/eflow/internal/pkg/identity"
	"github.com/Duke1616/eflow/pkg/flowx"
	"github.com/samber/lo"
)

// HookResolveAssignees flowx 节点同步算人钩子名称
const HookResolveAssignees = "resolve_assignees"

// RegisterAssigneeHook 注册 flowx 节点同步动态算人钩子，将编译期的 template:<source>:<field>
// 占位符实时解析为系统内部用户名，确保待办任务落库与通知收件人保持一致。
func RegisterAssigneeHook(engine flowx.Engine, userSvc userv1.UserServiceClient) {
	engine.RegisterHook(HookResolveAssignees, func(ctx context.Context, hc *flowx.HookContext) error {
		if hc == nil || hc.Instance == nil {
			return nil
		}

		hookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()

		var resolved []string
		for _, item := range hc.Assignees() {
			if !strings.HasPrefix(item, "template:") {
				resolved = append(resolved, item)
				continue
			}

			source, field, ok := parseTemplatePlaceholder(item)
			if !ok {
				continue
			}
			rawVals := identity.ExtractStringSlice(hc.Instance.Variables[field])
			if len(rawVals) == 0 {
				continue
			}

			users, err := identity.ResolveUsers(hookCtx, userSvc, source, rawVals)
			if err != nil {
				return err
			}
			resolved = append(resolved, lo.FilterMap(users, func(u domain.User, _ int) (string, bool) {
				return u.Username, strings.TrimSpace(u.Username) != ""
			})...)
		}

		hc.SetAssignees(lo.Uniq(lo.Filter(resolved, func(u string, _ int) bool {
			return strings.TrimSpace(u) != ""
		}))...)
		return nil
	})
}

func parseTemplatePlaceholder(expr string) (flowdsl.IdentitySource, string, bool) {
	parts := strings.SplitN(strings.TrimPrefix(expr, "template:"), ":", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[1]) == "" {
		return "", "", false
	}
	return flowdsl.IdentitySource(strings.TrimSpace(parts[0])), strings.TrimSpace(parts[1]), true
}
