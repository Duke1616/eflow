package sdk

import (
	"context"

	"github.com/Duke1616/eiam/pkg/ctxutil"
)

// WithTenant 为调用上下文注入租户标识。
//
// 租户是 eflow 数据隔离的唯一口径，也是 etask gRPC 拦截器的读取点：
// 启用 JWT 时它随 claims 签发，内网明文模式下它落 metadata，两种形态都不需要调用方关心。
// 项目里已经在用 etask 客户端的调用方通常无需调用本函数——上游网关注入的 ctx 已带租户
func WithTenant(ctx context.Context, tenantID int64) context.Context {
	return ctxutil.WithTenantID(ctx, tenantID)
}

// TenantFrom 读取上下文中的租户标识，未注入时返回 0
func TenantFrom(ctx context.Context) int64 {
	return ctxutil.GetTenantID(ctx).Int64()
}

// requireTenant 本地租户闸门。
//
// 服务端同样会拒绝无租户请求，但在发出 RPC 之前先判一次有两个实际收益：
// 省掉一次必然失败的往返；以及在服务端多租户插件"写放行、读拦截"的不对称行为下，
// 避免调用方拿到一句谁也看不懂的内部拦截错误
func requireTenant(ctx context.Context) error {
	if TenantFrom(ctx) <= 0 {
		return ErrMissingTenant
	}
	return nil
}
