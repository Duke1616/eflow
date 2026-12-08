package grpc

import (
	"errors"
	"net/http"

	"github.com/Duke1616/eflow/internal/domain"
	"github.com/Duke1616/eflow/internal/errs"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorDomain 写入 ErrorInfo 的来源域标识。
// 客户端拿到 FailedPrecondition 时需要立刻分清"eFlow 业务规则拒绝"还是"链路/下游故障"，
// 没有这个域标识就只能靠猜或靠文案匹配
const ErrorDomain = "eflow.api"

// grpcCodeByHTTP 业务错误的 HTTP 语义码到 gRPC 标准码的映射。
//
// 唯一一处刻意偏离 Google 官方 HTTP↔gRPC 对照表的地方是 409：官方表把它映射到 ALREADY_EXISTS，
// 而本仓的 Conflict 绝大多数是"工单已终结/任务已处理/撤回进行中"这类状态前置条件不满足，
// 真正的"资源已存在"只有模板寻址键重名一例，且该语义已经由 ErrorInfo.Reason 精确表达。
// 若按官方表整类压成 AlreadyExists，调用方会把"单据已办结"误读成"我重复提交了"。
var grpcCodeByHTTP = map[int]codes.Code{
	http.StatusBadRequest:          codes.InvalidArgument,
	http.StatusUnauthorized:        codes.Unauthenticated,
	http.StatusForbidden:           codes.PermissionDenied,
	http.StatusNotFound:            codes.NotFound,
	http.StatusConflict:            codes.FailedPrecondition,
	http.StatusNotImplemented:      codes.Unimplemented,
	http.StatusTooManyRequests:     codes.ResourceExhausted,
	http.StatusInternalServerError: codes.Internal,
	http.StatusServiceUnavailable:  codes.Unavailable,
	http.StatusGatewayTimeout:      codes.DeadlineExceeded,
}

// codeByGRPC 反向映射，供 eflow 作为客户端消费下游 gRPC 错误时还原 HTTP 语义
var codeByGRPC = map[codes.Code]int32{
	codes.OK:                 http.StatusOK,
	codes.InvalidArgument:    http.StatusBadRequest,
	codes.DeadlineExceeded:   http.StatusGatewayTimeout,
	codes.NotFound:           http.StatusNotFound,
	codes.AlreadyExists:      http.StatusConflict,
	codes.PermissionDenied:   http.StatusForbidden,
	codes.Unauthenticated:    http.StatusUnauthorized,
	codes.ResourceExhausted:  http.StatusTooManyRequests,
	codes.FailedPrecondition: http.StatusConflict,
	codes.Unimplemented:      http.StatusNotImplemented,
	codes.Internal:           http.StatusInternalServerError,
	codes.Unavailable:        http.StatusServiceUnavailable,
}

// ToStatus 把服务层错误翻译为结构化 gRPC 状态错误。
//
// 未做这层翻译前，handler 返回的裸 error 会被 gRPC 统一压成 codes.Unknown + 一段拼接文案，
// 调用方只能对字符串做包含判断来决定是否重试——而文案正是最容易在迭代中悄悄改掉的部分。
// 翻译后对外暴露三重稳定契约：标准码（是否可重试）、Reason（该改哪个字段）、Message（给用户看）。
func ToStatus(err error) error {
	if err == nil {
		return nil
	}
	// 已是状态错误（多为下游透传）原样返回，二次包装会把对端真实码覆盖成 Internal
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}

	grpcCode, reason, message, metadata := classify(err)
	st := status.New(grpcCode, message)
	withInfo, detailErr := st.WithDetails(&errdetails.ErrorInfo{
		Reason:   reason,
		Domain:   ErrorDomain,
		Metadata: metadata,
	})
	// ErrorInfo 只是增益信息，构造失败绝不能把错误本身吞掉
	if detailErr != nil {
		return st.Err()
	}
	return withInfo.Err()
}

// classify 归一化出对外错误契约的四元组
func classify(err error) (codes.Code, string, string, map[string]string) {
	if bizErr, ok := errors.AsType[*errs.Error](err); ok {
		grpcCode, mapped := grpcCodeByHTTP[int(bizErr.Code)]
		if !mapped {
			grpcCode = codes.Internal
		}
		return grpcCode, bizErr.Reason, bizErr.Message, bizErr.Metadata
	}

	// 领域哨兵是 domain 包对外承诺的稳定契约，必须据此纠正语义码：
	// 否则"参数非法"这类调用方自己的错误会以 Internal 呈现，把集成方引向完全错误的排查方向
	if errors.Is(err, domain.ErrInvalidParameter) {
		return codes.InvalidArgument, "INVALID_PARAMETER", err.Error(), nil
	}

	// 非结构化错误（驱动异常、第三方 SDK 报错等）落到 Internal，并保留原始文案：
	// 存量调用方已依赖可见的原始文案排障，此处收口错误码而不削弱可诊断性，
	// 真正需要对外暴露语义的错误应在源头用 errs.Error 包裹
	return codes.Internal, "", err.Error(), nil
}

// FromStatus 把下游 gRPC 状态错误还原为 *errs.Error，使跨服务调用链上的错误语义不中断。
//
// 没有这一层时，下游返回的 NotFound 经 eflow 转成 HTTP 响应会退化成 500，
// 前端与更上游的调用方都无法区分"目标不存在"与"服务炸了"
func FromStatus(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		// 本地错误（连接失败、context 取消等）没有对端语义码，原样保留根因
		return err
	}
	if st.Code() == codes.OK {
		return nil
	}

	httpCode, mapped := codeByGRPC[st.Code()]
	if !mapped {
		httpCode = http.StatusInternalServerError
	}
	reason, metadata := reasonFromDetails(st)
	if reason == "" {
		// 对端未携带 ErrorInfo（非 eflow 服务），以 gRPC 码名兜底，保证调用方仍有可分支的判别式
		reason = st.Code().String()
	}
	return errs.New(httpCode, reason, st.Message()).WithMetadata(metadata).WithCause(err)
}

// reasonFromDetails 从状态错误附件中提取 ErrorInfo 的业务代号与元数据
func reasonFromDetails(st *status.Status) (string, map[string]string) {
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason(), info.GetMetadata()
		}
	}
	return "", nil
}

// IsRetryable 判定错误是否值得原样重试（不改变入参的前提下重发即可收敛）。
//
// 供 eflow 内部消费下游错误，也是 SDK 侧重试策略的同一套口径：
// 只有链路抖动与限流属于可重试，业务规则冲突重试一万次也不会变
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.Aborted:
		return true
	default:
		return false
	}
}
