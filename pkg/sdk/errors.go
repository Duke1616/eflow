package sdk

import (
	"errors"
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 业务错误代号：服务端 internal/errs 的 Reason 原样透传，是 SDK 对外承诺的稳定判别式。
// 集成方应当用 Reason（或 errors.Is + 下方哨兵）分支，而不是匹配 Message——
// 文案会随产品措辞调整，代号不会。
const (
	// ReasonMissingTenant 调用上下文没有租户，请求在触达业务逻辑前就被拒绝
	ReasonMissingTenant = "MISSING_TENANT"
	// ReasonInvalidParameter 字段校验未通过
	ReasonInvalidParameter = "INVALID_PARAMETER"

	// ReasonTemplateNotFound 模板不存在或不属于当前租户
	ReasonTemplateNotFound = "TEMPLATE_NOT_FOUND"
	// ReasonTemplateKeyInvalid 模板寻址键格式不合法
	ReasonTemplateKeyInvalid = "TEMPLATE_KEY_INVALID"
	// ReasonTemplateKeyDuplicated 模板寻址键在本租户已被其它模板占用
	ReasonTemplateKeyDuplicated = "TEMPLATE_KEY_DUPLICATED"
	// ReasonTemplateKeyImmutable 模板寻址键已发布，不允许改名
	ReasonTemplateKeyImmutable = "TEMPLATE_KEY_IMMUTABLE"
	// ReasonTemplateAddressingAmbiguous 同时传了 template_id 与 template_key
	ReasonTemplateAddressingAmbiguous = "TEMPLATE_ADDRESSING_AMBIGUOUS"
	// ReasonTemplateAddressingRequired 两个模板寻址参数都没传
	ReasonTemplateAddressingRequired = "TEMPLATE_ADDRESSING_REQUIRED"
	// ReasonTemplateWorkflowUnbound 模板存在但没绑定可用流程，建单必然失败
	ReasonTemplateWorkflowUnbound = "TEMPLATE_WORKFLOW_UNBOUND"

	// ReasonTicketNotFound 工单不存在或不属于当前租户
	ReasonTicketNotFound = "TICKET_NOT_FOUND"
	// ReasonTicketAddressingAmbiguous 同时传了 ticket_id 与 biz_id+key
	ReasonTicketAddressingAmbiguous = "TICKET_ADDRESSING_AMBIGUOUS"
	// ReasonTicketAddressingIncomplete 只传了 key 或 biz_id，无法唯一定位工单
	ReasonTicketAddressingIncomplete = "TICKET_ADDRESSING_INCOMPLETE"
	// ReasonTicketAddressingRequired 没有任何寻址参数
	ReasonTicketAddressingRequired = "TICKET_ADDRESSING_REQUIRED"
)

// Error 承载服务端翻译过来的结构化业务错误。
//
// 它与原生 status error 的区别在于"可判定"：Code 决定该不该重试，Reason 决定该改哪个字段，
// Message 是给用户看的文案。
type Error struct {
	// Code gRPC 标准码，由服务端的 HTTP 语义码映射而来
	Code codes.Code
	// Reason 业务代号，取值见本文件常量表；非 eflow 产生的错误可能为空或标准码名
	Reason string
	// Message 面向终端用户的提示文案，可直接展示
	Message string
	// Metadata 服务端附带的上下文（如出错的字段名）
	Metadata map[string]string

	cause error
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Reason != "" {
		return fmt.Sprintf("eflow: code = %s reason = %s message = %s", e.Code, e.Reason, e.Message)
	}
	return fmt.Sprintf("eflow: code = %s message = %s", e.Code, e.Message)
}

// Unwrap 保留原始状态错误，保证 errors.Is/As 链路不断。
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is 支持按 Reason 做语义比对，使 errors.Is(err, ErrTemplateNotFound) 对任意同代号错误成立。
func (e *Error) Is(target error) bool {
	if target == nil {
		return e == nil
	}
	if e == nil {
		return false
	}
	biz, ok := target.(*Error)
	if !ok || biz == nil || biz.Reason == "" {
		return false
	}
	return e.Reason == biz.Reason
}

// 常用错误哨兵，配合 errors.Is 使用。
// 服务端返回的同代号错误会被 Is 判定相等，调用方无需记忆 Reason 字符串。
var (
	ErrMissingTenant = &Error{
		Code:    codes.Unauthenticated,
		Reason:  ReasonMissingTenant,
		Message: "缺少租户上下文：请用 sdk.WithTenant(ctx, 租户ID) 注入，并确认上游网关已透传租户声明",
	}
	ErrInvalidParameter            = &Error{Code: codes.InvalidArgument, Reason: ReasonInvalidParameter}
	ErrTemplateNotFound            = &Error{Code: codes.NotFound, Reason: ReasonTemplateNotFound}
	ErrTemplateKeyInvalid          = &Error{Code: codes.InvalidArgument, Reason: ReasonTemplateKeyInvalid}
	ErrTemplateKeyDuplicated       = &Error{Code: codes.FailedPrecondition, Reason: ReasonTemplateKeyDuplicated}
	ErrTemplateKeyImmutable        = &Error{Code: codes.FailedPrecondition, Reason: ReasonTemplateKeyImmutable}
	ErrTemplateAddressingAmbiguous = &Error{Code: codes.InvalidArgument, Reason: ReasonTemplateAddressingAmbiguous}
	ErrTemplateAddressingRequired  = &Error{Code: codes.InvalidArgument, Reason: ReasonTemplateAddressingRequired}
	ErrTemplateWorkflowUnbound     = &Error{Code: codes.InvalidArgument, Reason: ReasonTemplateWorkflowUnbound}
	ErrTicketNotFound              = &Error{Code: codes.NotFound, Reason: ReasonTicketNotFound}
	ErrTicketAddressingAmbiguous   = &Error{Code: codes.InvalidArgument, Reason: ReasonTicketAddressingAmbiguous}
	ErrTicketAddressingIncomplete  = &Error{Code: codes.InvalidArgument, Reason: ReasonTicketAddressingIncomplete}
	ErrTicketAddressingRequired    = &Error{Code: codes.InvalidArgument, Reason: ReasonTicketAddressingRequired}
)

// FromStatus 把 gRPC 错误归一化为 *Error。
//
// 非状态错误（本地网络失败、ctx 取消等）没有服务端语义码，原样返回，
// 让调用方仍能对 context.DeadlineExceeded 一类做标准判定，不被伪造成业务错误。
func FromStatus(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	reason, metadata := reasonFromStatus(st)
	return &Error{
		Code:     st.Code(),
		Reason:   reason,
		Message:  st.Message(),
		Metadata: metadata,
		cause:    err,
	}
}

// AsError 萃取错误中的 *Error，供需要直接读取 Code/Reason/Metadata 的调用方使用。
func AsError(err error) (*Error, bool) {
	var biz *Error
	ok := errors.As(err, &biz)
	return biz, ok
}

// IsReason 判定错误是否命中指定业务代号。
func IsReason(err error, reason string) bool {
	biz, ok := AsError(err)
	return ok && biz.Reason == reason
}

// IsRetryable 判断错误是否属于可能恢复的 RPC 故障。
// Submit 遇到这类错误时可能已经落库，重试前应先按业务单号查单。
//
// 只覆盖链路类失败：Unavailable（无可用实例）、ResourceExhausted（限流）、DeadlineExceeded、Aborted。
// 业务规则类失败重试一万次也不会变，把它当成可重试只会放大故障。
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	code := status.Code(err)
	if biz, ok := AsError(err); ok && biz.Code != codes.OK {
		code = biz.Code
	}
	switch code {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.Aborted:
		return true
	default:
		return false
	}
}

// reasonFromStatus 从状态附件中提取服务端写入的 ErrorInfo。
//
// 取不到代号时以 gRPC 标准码名兜底：鉴权拦截器、注册中心故障等错误不经过业务层，本身就没有 ErrorInfo。
func reasonFromStatus(st *status.Status) (string, map[string]string) {
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() != "" {
			return info.GetReason(), info.GetMetadata()
		}
	}
	return st.Code().String(), nil
}
