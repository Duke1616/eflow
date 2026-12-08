package example

import (
	"log"
	"time"

	"github.com/Duke1616/eflow/pkg/sdk"
	grpcpkg "github.com/Duke1616/etask/pkg/grpc"
	"github.com/Duke1616/etask/pkg/grpc/pool"
	"github.com/Duke1616/etask/pkg/grpc/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// ConnectWithExistingConn 方式一（最推荐）：直接复用项目里已通过 etask/pkg/grpc 建好的 *grpc.ClientConn。
// 内部微服务通常在 ioc 中统一管理连接与优雅关闭，SDK 只做业务门面包装（client.Close() 为安全空操作）。
func ConnectWithExistingConn(reg registry.Registry, authToken string, eiamConn grpc.ClientConnInterface, serviceCode string) sdk.IClient {
	cc, err := grpcpkg.NewClientConn(
		reg,
		grpcpkg.WithServiceName(sdk.ServiceName),
		grpcpkg.WithClientJWTAuth(authToken),
	)
	if err != nil {
		log.Fatal(err)
	}
	return sdk.NewClient(cc, sdk.WithEIAMService(eiamConn, serviceCode))
}

// ConnectWithPool 方式二（推荐）：配合 etask/pkg/grpc/pool 客户端池统一管理多服务连接。
func ConnectWithPool(reg registry.Registry, authToken string, eiamConn grpc.ClientConnInterface, serviceCode string) sdk.IClient {
	clients := pool.NewClients(reg, 5*time.Second, authToken, func(cc *grpc.ClientConn) sdk.IClient {
		return sdk.NewClient(cc, sdk.WithEIAMService(eiamConn, serviceCode))
	})
	return clients.Get(sdk.ServiceName)
}

// ConnectWithConfig 方式三：基于 etask 标准配置与注册中心一步建连（适合未统一初始化连接的新服务或独立脚本）。
// 自动兼容直连（Address 非空）与服务发现（默认服务名 "eflow"），并自动挂载 JWT 鉴权与租户拦截器。
func ConnectWithConfig(reg registry.Registry, cfg grpcpkg.ClientConfig, bizID int64) sdk.IClient {
	client, err := sdk.NewClientWithConfig(reg, cfg,
		sdk.WithDefaultTenant(7),
		sdk.WithBizID(bizID),
		sdk.WithGRPCOptions(grpcpkg.WithTimeout(5*time.Second)),
	)
	if err != nil {
		log.Fatal(err)
	}
	return client
}

// ConnectWithEtcd 方式四：多个项目共用同一个 etcd 客户端时，无需手动包装 etask registry.Registry。
func ConnectWithEtcd(etcdClient *clientv3.Client, cfg grpcpkg.ClientConfig, bizID int64) sdk.IClient {
	client, err := sdk.NewClientWithEtcd(etcdClient, cfg, sdk.WithBizID(bizID))
	if err != nil {
		log.Fatal(err)
	}
	return client
}

// ConnectDirect 方式五：无注册中心时使用直连地址（适合本地联调）。
func ConnectDirect(address, authToken string, bizID int64) sdk.IClient {
	client, err := sdk.NewClientWithConfig(nil, grpcpkg.ClientConfig{Address: address, AuthToken: authToken}, sdk.WithBizID(bizID))
	if err != nil {
		log.Fatal(err)
	}
	return client
}
