// Package logic 实现 im 的 HTTP API：健康检查、推送消息、拉取历史。
package logic

import (
	"crypto/subtle"
	"net/http"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/rest/httpx"

	"gogoim/app/im/internal/api/svc"
	"gogoim/app/im/internal/api/types"
	"gogoim/app/im/internal/engine"
	impb "gogoim/app/im/rpc/pb"
	"gogoim/internal/config"
	"gogoim/internal/conv"
	"gogoim/internal/errs"
	"gogoim/internal/media"
	"gogoim/internal/protocol"
	"gogoim/internal/xjwt"
)

// Service 是 im API 业务门面。
type Service struct {
	cfg    *config.Config
	engine *engine.Engine
	media  *media.Service
	jwt    *xjwt.Manager
	start  time.Time
}

// New 创建 API 服务实例。
func New(svcCtx *svc.ServiceContext) *Service {
	return &Service{
		cfg:    svcCtx.Deps.Config,
		engine: svcCtx.Engine,
		media:  svcCtx.Media,
		jwt:    svcCtx.Deps.JWT,
		start:  time.Now(),
	}
}

// fail 统一输出业务错误。
func (s *Service) fail(w http.ResponseWriter, r *http.Request, err error) {
	httpx.ErrorCtx(r.Context(), w, errs.FromGRPC(err))
}

// caller 解析调用方身份：管理密钥优先，其次是 Bearer token。
func (s *Service) caller(r *http.Request) (uid string, admin bool, err error) {
	if key := r.Header.Get("X-Admin-Key"); key != "" &&
		subtle.ConstantTimeCompare([]byte(key), []byte(s.cfg.AdminKey)) == 1 {
		return "", true, nil
	}
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, "Bearer ") {
		return "", false, errs.New(errs.ErrUnauthorized, "缺少 Bearer token 或管理密钥")
	}
	claims, err := s.jwt.VerifyAccess(strings.TrimSpace(strings.TrimPrefix(header, "Bearer ")))
	if err != nil {
		if err == xjwt.ErrExpired {
			return "", false, errs.New(errs.ErrTokenExpired, "")
		}
		return "", false, errs.New(errs.ErrUnauthorized, "token 非法")
	}
	return claims.UID, false, nil
}

// Health 返回健康检查结果。
func (s *Service) Health(w http.ResponseWriter, r *http.Request) {
	httpx.OkJsonCtx(r.Context(), w, types.HealthResp{
		Status:  "ok",
		Service: "im-api",
		Uptime:  int64(time.Since(s.start).Seconds()),
	})
}

// Push 推送消息：管理方可指定任意 from（默认 system），普通用户 from 强制为自身 UID。
func (s *Service) Push(w http.ResponseWriter, r *http.Request) {
	uid, admin, err := s.caller(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var req types.PushReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	from := req.From
	if admin {
		if from == "" {
			from = "system"
		}
	} else {
		from = uid
	}
	msgType := req.MsgType
	if msgType == 0 {
		// 未显式指定时默认文本消息，便于 CLI/管理接口简化调用。
		msgType = protocol.MsgTypeText
	}
	resp, err := s.engine.Push(r.Context(), &impb.PushReq{
		From:    from,
		To:      req.To,
		MsgType: msgType,
		Data:    req.Data,
		ReqId:   req.Reqid,
		Wait:    req.Wait,
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	failed := make([]types.FailedTarget, 0, len(resp.GetFailed()))
	for _, f := range resp.GetFailed() {
		failed = append(failed, types.FailedTarget{Uid: f.GetUid(), Reason: f.GetReason()})
	}
	httpx.OkJsonCtx(r.Context(), w, types.PushResp{
		MsgId:     resp.GetMsgId(),
		ConvId:    resp.GetConvId(),
		Seq:       resp.GetSeq(),
		Accepted:  resp.GetAccepted(),
		Pending:   resp.GetPending(),
		Duplicate: resp.GetDuplicate(),
		Failed:    failed,
	})
}

// History 拉取历史消息：支持 conv、peer、group 三种定位方式。
func (s *Service) History(w http.ResponseWriter, r *http.Request) {
	uid, admin, err := s.caller(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if admin || uid == "" {
		s.fail(w, r, errs.New(errs.ErrForbidden, "历史拉取需要用户 token"))
		return
	}
	var req types.HistoryReq
	if err := httpx.Parse(r, &req); err != nil {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "请求参数错误"))
		return
	}
	var convID string
	switch {
	case req.Conv != "":
		convID = req.Conv
	case req.Peer != "":
		convID = conv.Private(uid, req.Peer)
	case req.Group != "":
		convID = conv.Group(req.Group)
	default:
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "conv/peer/group 至少提供一个"))
		return
	}
	resp, err := s.engine.Pull(r.Context(), &impb.PullReq{
		Uid: uid, ConvId: convID, AfterId: req.After, Limit: int32(req.Limit),
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	msgs := make([]types.StoredMsg, 0, len(resp.GetMsgs()))
	for _, m := range resp.GetMsgs() {
		msgs = append(msgs, types.StoredMsg{
			Id:      m.GetId(),
			MsgId:   m.GetMsgId(),
			ConvId:  m.GetConvId(),
			From:    m.GetFrom(),
			To:      m.GetTo(),
			MsgType: m.GetMsgType(),
			Data:    m.GetData(),
			Ts:      m.GetTs(),
		})
	}
	httpx.OkJsonCtx(r.Context(), w, types.HistoryResp{Msgs: msgs})
}

// UploadMedia 代理上传媒体文件（multipart/form-data，字段名 file）。
//
// 用户上传时对象归属当前用户；管理密钥上传归属 system。上传成功后返回：
// key（发送消息时引用）、带有效期的 url、name/size/mime 以及建议的 msgType。
func (s *Service) UploadMedia(w http.ResponseWriter, r *http.Request) {
	uid, admin, err := s.caller(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if s.media == nil {
		s.fail(w, r, errs.New(errs.ErrMediaUnavailable, "对象存储未初始化"))
		return
	}
	owner := uid
	if admin {
		owner = "system"
	}
	limit := s.media.MaxUploadBytes()
	// 预留 1MB 给 multipart 头部等开销。
	r.Body = http.MaxBytesReader(w, r.Body, limit+1024*1024)
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		s.fail(w, r, errs.New(errs.ErrMediaInvalid, "请使用 multipart/form-data 上传 file 字段"))
		return
	}
	if r.MultipartForm != nil {
		defer func() { _ = r.MultipartForm.RemoveAll() }()
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		s.fail(w, r, errs.New(errs.ErrMediaInvalid, "缺少 file 字段"))
		return
	}
	defer func() { _ = file.Close() }()
	res, err := s.media.Upload(r.Context(), owner, header.Filename, header.Header.Get("Content-Type"), file)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.UploadMediaResp{
		Key:      res.Key,
		URL:      res.URL,
		Name:     res.Name,
		Mime:     res.Mime,
		Size:     res.Size,
		MsgType:  int32(res.MsgType),
		ExpireAt: res.ExpireAt,
	})
}

// MediaURL 为媒体对象生成带有效期的签名 URL（客户端可用来刷新历史消息里的链接）。
func (s *Service) MediaURL(w http.ResponseWriter, r *http.Request) {
	if _, _, err := s.caller(r); err != nil {
		s.fail(w, r, err)
		return
	}
	if s.media == nil {
		s.fail(w, r, errs.New(errs.ErrMediaUnavailable, "对象存储未初始化"))
		return
	}
	var req types.MediaURLReq
	if err := httpx.Parse(r, &req); err != nil || req.Key == "" {
		s.fail(w, r, errs.New(errs.ErrInvalidParam, "key 不能为空"))
		return
	}
	url, expireAt, err := s.media.Sign(r.Context(), req.Key)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	httpx.OkJsonCtx(r.Context(), w, types.MediaURLResp{Key: req.Key, URL: url, ExpireAt: expireAt})
}
