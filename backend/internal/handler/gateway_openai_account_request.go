package handler

import (
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// Cross-family routes share the same OpenAI registry and authoritative gate.
// Other providers retain their existing lifecycle. Register before queueing,
// recheck after acquiring the slot, and acknowledge only after forwarding ends.
type gatewayOpenAIAccountRequest struct {
	gateway       *service.OpenAIGatewayService
	c             *gin.Context
	finishRequest func()
}

func (r *gatewayOpenAIAccountRequest) begin(account *service.Account) error {
	r.finish()
	if account.Platform != service.PlatformOpenAI {
		return nil
	}
	finish, err := beginOpenAIAccountHTTPRequest(r.gateway, r.c, account.ID)
	r.finishRequest = finish
	return err
}

func (r *gatewayOpenAIAccountRequest) check(account *service.Account) error {
	if account.Platform != service.PlatformOpenAI {
		return nil
	}
	return r.gateway.CheckAccountScheduling(r.c.Request.Context(), account.ID)
}

func (r *gatewayOpenAIAccountRequest) finish() {
	if r.finishRequest != nil {
		r.finishRequest()
		r.finishRequest = nil
	}
}
