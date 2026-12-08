// Package sdk 是 eflow 工单服务的对外 gRPC 客户端封装。
//
// 设计出发点：接入方已经在用 etask 的 grpc 封装（租户与 JWT 鉴权都在拦截器里搞定），
// 因此本包不自建 Config/Dial 机制，而是原样复用 etask/pkg/grpc 的客户端创建形态，
// 只在外面补上三件真正让人接入痛苦的事：
//  1. 不用手工构造 structpb.Struct 传表单；
//  2. 不用对错误文案做字符串匹配（错误以 Reason 分支）；
//  3. 不用把模板数字 ID 硬编码进自己的配置（改用模板 key 寻址）。
package sdk

import (
	"fmt"

	grpcpkg "github.com/Duke1616/etask/pkg/grpc"
	"github.com/Duke1616/etask/pkg/grpc/registry"
	"github.com/Duke1616/etask/pkg/grpc/registry/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// ServiceName eflow 在注册中心的服务名，与 eflow 侧 config.yaml 的 grpc.server.eflow.name 对齐。
// 换名属于部署契约变更，必须两侧同步改，故在此单点声明。
const ServiceName = "eflow"

// NewConn 通过注册中心创建到 eflow 的连接，用法与项目里创建 etask/eiam 客户端完全一致。
//
//	registry := ... // etask 的 etcd registry
//	cc, err := sdk.NewConn(reg, grpcpkg.WithClientJWTAuth(cfg.AuthToken))
//	client := sdk.NewClient(cc)
//
// 服务名已预置为 eflow，一般无需再传 WithServiceName；确有灰度命名的场景传入即可覆盖。
func NewConn(reg registry.Registry, opts ...grpcpkg.ClientOption) (*grpc.ClientConn, error) {
	return grpcpkg.NewClientConn(reg, withDefaultServiceName(opts)...)
}

// NewDirectConn 创建不经过注册中心的直连，用于本地联调与无服务发现的部署形态。
// 鉴权与租户透传口径与 NewConn 完全一致（同一套拦截器管道）。
func NewDirectConn(address string, opts ...grpcpkg.ClientOption) (*grpc.ClientConn, error) {
	return grpcpkg.NewDirectClientConn(address, opts...)
}

// NewConnWithConfig 基于 etask 标准的 ClientConfig 创建连接，自动兼容注册中心寻址与直连模式：
//   - 当 cfg.Address 非空时走直连（不依赖 reg）；
//   - 否则走注册中心寻址，cfg.Name 为空时自动兜底使用 ServiceName（"eflow"）；
//   - 当 cfg.AuthToken 非空时自动启用 JWT 鉴权拦截器。
func NewConnWithConfig(reg registry.Registry, cfg grpcpkg.ClientConfig, opts ...grpcpkg.ClientOption) (*grpc.ClientConn, error) {
	dialOpts := make([]grpcpkg.ClientOption, 0, len(opts)+2)
	if cfg.AuthToken != "" {
		dialOpts = append(dialOpts, grpcpkg.WithClientJWTAuth(cfg.AuthToken))
	}

	if cfg.Address != "" {
		dialOpts = append(dialOpts, opts...)
		return NewDirectConn(cfg.Address, dialOpts...)
	}

	if reg == nil {
		return nil, fmt.Errorf("eflow sdk: 未配置 Address 时 registry 不能为空")
	}
	if cfg.Name != "" {
		dialOpts = append(dialOpts, grpcpkg.WithServiceName(cfg.Name))
	}
	dialOpts = append(dialOpts, opts...)
	return NewConn(reg, dialOpts...)
}

// newEtcdRegistry 基于共享的 etcd 客户端构造 etask 服务发现句柄。
func newEtcdRegistry(etcdClient *clientv3.Client) (registry.Registry, error) {
	if etcdClient == nil {
		return nil, fmt.Errorf("eflow sdk: etcdClient 不能为空")
	}
	return etcd.NewRegistry(etcdClient)
}

// withDefaultServiceName 把 WithServiceName 放在最前面，让调用方显式传入的同名选项按后写覆盖生效。
func withDefaultServiceName(opts []grpcpkg.ClientOption) []grpcpkg.ClientOption {
	return append([]grpcpkg.ClientOption{grpcpkg.WithServiceName(ServiceName)}, opts...)
}
