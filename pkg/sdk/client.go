package sdk

import (
	"context"
	"fmt"
	"io"
	"strings"

	ticketv1 "github.com/Duke1616/eflow/api/proto/gen/eflow/ticket/v1"
	servicev1 "github.com/Duke1616/eflow/api/proto/gen/eiam/service/v1"
	grpcpkg "github.com/Duke1616/etask/pkg/grpc"
	"github.com/Duke1616/etask/pkg/grpc/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

// IClient 定义 eflow 工单服务客户端契约，便于调用方在单测中 Mock 或替换实现。
type IClient interface {
	Submit(ctx context.Context, in SubmitInput) (*SubmitResult, error)
	Inspect(ctx context.Context, ref TicketRef) (*Ticket, error)
	Close() error
}

var _ IClient = (*Client)(nil)

// ClientOption 客户端行为配置选项。
type ClientOption func(*Client)

// WithDefaultTenant 为客户端设置默认租户 ID。
//
// 当调用侧传入的 ctx 未携带租户标识时，SDK 自动注入该默认租户；
// 若 ctx 中已存在租户，则优先以 ctx 为准，适用于单租户服务接入以减少重复的 WithTenant 调用。
func WithDefaultTenant(tenantID int64) ClientOption {
	return func(c *Client) {
		if tenantID > 0 {
			c.defaultTenant = tenantID
		}
	}
}

// WithBizID 为客户端设置固定业务来源 ID，适用于未接入 EIAM 的调用方。
func WithBizID(id int64) ClientOption {
	return func(c *Client) {
		c.serviceCode = ""
		c.bizSource = func(context.Context) (int64, error) {
			return id, nil
		}
	}
}

// WithService 为客户端设置 EIAM 服务编码，由 eflow 服务端按当前租户向 EIAM 解析真实业务来源 ID。
// 调用方无需直连 EIAM；与 WithBizID / WithEIAMService 同时传入时，后设置的选项生效。
func WithService(code string) ClientOption {
	return func(c *Client) {
		c.serviceCode = strings.TrimSpace(code)
		c.bizSource = nil
	}
}

// WithEIAMService 通过 EIAM gRPC 按注册服务码解析业务来源 ID。
// 连接应配置 EIAM 所需的鉴权与租户拦截器，由调用方负责关闭。
// 与 WithBizID / WithService 同时传入时，后设置的选项生效。
func WithEIAMService(conn grpc.ClientConnInterface, code string) ClientOption {
	return func(c *Client) {
		c.serviceCode = ""
		directory := servicev1.NewServiceDirectoryClient(conn)
		code := strings.TrimSpace(code)
		c.bizSource = func(ctx context.Context) (int64, error) {
			if conn == nil || code == "" {
				return 0, &Error{Code: codes.InvalidArgument, Reason: ReasonInvalidParameter,
					Message: "EIAM 业务来源需要有效的 gRPC 连接和服务码"}
			}
			reply, err := directory.ResolveService(ctx, &servicev1.ResolveServiceRequest{Code: code})
			if err != nil {
				return 0, fmt.Errorf("解析 EIAM 服务 %q 的业务来源 ID 失败: %w", code, FromStatus(err))
			}
			return reply.GetId(), nil
		}
	}
}

// WithGRPCOptions 透传 etask 的 gRPC 连接选项（如 grpcpkg.WithTimeout、grpcpkg.WithDialOption），
// 仅在 NewClientWithConfig 与 NewClientWithEtcd 等自建连接入口中生效。
func WithGRPCOptions(opts ...grpcpkg.ClientOption) ClientOption {
	return func(c *Client) {
		c.dialOpts = append(c.dialOpts, opts...)
	}
}

// Client 是 eflow 工单服务的高层入口。
//
// 它支持并发安全复用；若通过 NewClientWithRegistry、NewClientWithDirect、
// NewClientWithConfig 或 NewClientWithEtcd 创建，应在使用结束后调用 Close 释放底层连接。
// 通过 NewClient 传入外部连接时，Close 为空操作。
type Client struct {
	svc           ticketv1.TicketServiceClient
	closer        io.Closer
	defaultTenant int64
	serviceCode   string
	bizSource     func(context.Context) (int64, error)
	dialOpts      []grpcpkg.ClientOption
}

// NewClient 基于既有连接构造客户端。
//
// 连接可以来自本包的 NewConn / NewDirectConn / NewConnWithConfig，也可以是任何已配好 etask 拦截器的
// *grpc.ClientConn（如 etask/pkg/grpc/pool 创建的连接）——租户与鉴权由拦截器从 ctx 透传，外部连接的关闭由调用方自行管理。
func NewClient(cc grpc.ClientConnInterface, opts ...ClientOption) *Client {
	c := &Client{svc: ticketv1.NewTicketServiceClient(cc)}
	c.applyOptions(opts...)
	c.dialOpts = nil // 连接已由外部建好，不再保留拨号选项
	return c
}

// NewClientWithRegistry 一步完成"连服务发现 + 建客户端"，并在 Close 时释放底层连接。
//
//	client, err := sdk.NewClientWithRegistry(reg, grpcpkg.WithClientJWTAuth(cfg.AuthToken))
//	defer client.Close()
func NewClientWithRegistry(reg registry.Registry, dialOpts ...grpcpkg.ClientOption) (*Client, error) {
	cc, err := NewConn(reg, dialOpts...)
	if err != nil {
		return nil, err
	}
	c := NewClient(cc)
	c.closer = cc
	return c, nil
}

// NewClientWithDirect 一步完成直连建客户端，并在 Close 时释放底层连接，适合本地联调或无服务发现场景。
func NewClientWithDirect(address string, dialOpts ...grpcpkg.ClientOption) (*Client, error) {
	cc, err := NewDirectConn(address, dialOpts...)
	if err != nil {
		return nil, err
	}
	c := NewClient(cc)
	c.closer = cc
	return c, nil
}

// NewClientWithConfig 基于 etask 标准的 ClientConfig 与注册中心创建客户端。
//
// 自动兼容直连（cfg.Address 非空）与服务发现（默认服务名 "eflow"），并自动挂载 JWT 鉴权与租户透传管道。
func NewClientWithConfig(reg registry.Registry, cfg grpcpkg.ClientConfig, opts ...ClientOption) (*Client, error) {
	c := &Client{}
	c.applyOptions(opts...)

	cc, err := NewConnWithConfig(reg, cfg, c.dialOpts...)
	if err != nil {
		return nil, err
	}
	c.svc = ticketv1.NewTicketServiceClient(cc)
	c.closer = cc
	c.dialOpts = nil
	return c, nil
}

// NewClientWithEtcd 基于共享的 etcd 客户端与 etask 标准配置一步创建客户端。
//
// 适合内部项目共用同一套 etcd 集群且不希望手动包装 etask registry.Registry 的接入方。
func NewClientWithEtcd(etcdClient *clientv3.Client, cfg grpcpkg.ClientConfig, opts ...ClientOption) (*Client, error) {
	// 配置了直连地址时无需依赖 etcd 注册中心
	if cfg.Address != "" {
		return NewClientWithConfig(nil, cfg, opts...)
	}
	reg, err := newEtcdRegistry(etcdClient)
	if err != nil {
		return nil, err
	}
	return NewClientWithConfig(reg, cfg, opts...)
}

func (c *Client) applyOptions(opts ...ClientOption) {
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
}

// Close 释放 SDK 内部自建的底层连接；若连接由外部通过 NewClient 传入，则安全返回 nil。
func (c *Client) Close() error {
	if c == nil || c.closer == nil {
		return nil
	}
	return c.closer.Close()
}

// Submit 提交并创建工单，驱动底层流程启动。
//
// 返回的错误一律先经 FromStatus 归一化，调用方可直接用 errors.Is 比对本包哨兵或 IsReason 判定分支。
// 普通工单使用同一租户、BizID 和 Key 重复提交时会返回已有工单。
// 告警工单沿用活跃工单追加通知的语义。
func (c *Client) Submit(ctx context.Context, in SubmitInput) (*SubmitResult, error) {
	ctx, err := c.resolveContext(ctx)
	if err != nil {
		return nil, err
	}

	req, err := in.toProto()
	if err != nil {
		return nil, err
	}

	if req.GetKey() != "" {
		if err := c.applyBizSource(
			ctx,
			func(id int64) { req.BizSource = &ticketv1.SubmitRequest_BizId{BizId: id} },
			func(code string) { req.BizSource = &ticketv1.SubmitRequest_ServiceCode{ServiceCode: code} },
		); err != nil {
			return nil, err
		}
	}

	resp, err := c.svc.Submit(ctx, req)
	if err != nil {
		return nil, FromStatus(err)
	}
	return toSubmitResult(resp), nil
}

// Inspect 检视工单流转快照（状态 + 当前待办 + 表单数据）。
func (c *Client) Inspect(ctx context.Context, ref TicketRef) (*Ticket, error) {
	ctx, err := c.resolveContext(ctx)
	if err != nil {
		return nil, err
	}

	if ref.useDefaultBizID && ref.key != "" {
		if err := c.applyBizSource(ctx, func(id int64) { ref.bizID = id }, func(code string) { ref.serviceCode = code }); err != nil {
			return nil, err
		}
	}

	if err := ref.validate(); err != nil {
		return nil, err
	}

	inspectReq := &ticketv1.InspectRequest{
		TicketId: ref.id,
		Key:      ref.key,
	}
	if ref.bizID > 0 {
		inspectReq.BizSource = &ticketv1.InspectRequest_BizId{BizId: ref.bizID}
	} else if ref.serviceCode != "" {
		inspectReq.BizSource = &ticketv1.InspectRequest_ServiceCode{ServiceCode: ref.serviceCode}
	}

	resp, err := c.svc.Inspect(ctx, inspectReq)
	if err != nil {
		return nil, FromStatus(err)
	}
	return toTicket(resp.GetTicket()), nil
}

func (c *Client) applyBizSource(ctx context.Context, setBizID func(int64), setService func(string)) error {
	if c.serviceCode != "" {
		setService(c.serviceCode)
		return nil
	}
	bizID, err := c.resolveBizID(ctx)
	if err != nil {
		return err
	}
	setBizID(bizID)
	return nil
}

func (c *Client) resolveBizID(ctx context.Context) (int64, error) {
	if c.bizSource == nil {
		return 0, &Error{Code: codes.InvalidArgument, Reason: ReasonInvalidParameter,
			Message: "使用业务单号时请配置 WithService、WithEIAMService 或 WithBizID"}
	}
	id, err := c.bizSource(ctx)
	if err != nil {
		return 0, err
	}
	if id <= 0 {
		return 0, &Error{Code: codes.FailedPrecondition, Reason: "INVALID_SERVICE_ID",
			Message: "业务来源 ID 必须为正整数"}
	}
	return id, nil
}

// resolveContext 确保调用上下文包含有效租户标识，未注入时尝试使用客户端级默认租户兜底。
func (c *Client) resolveContext(ctx context.Context) (context.Context, error) {
	if TenantFrom(ctx) > 0 {
		return ctx, nil
	}
	if c.defaultTenant > 0 {
		return WithTenant(ctx, c.defaultTenant), nil
	}
	return nil, ErrMissingTenant
}
