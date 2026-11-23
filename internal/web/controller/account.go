package controller

import (
	"errors"
	"io"
	"strconv"

	"github.com/TingChieh/FluxPanel/internal/util/common"
	"github.com/TingChieh/FluxPanel/internal/web/service"

	"github.com/gin-gonic/gin"
)

// AccountController exposes CRUD, binding, reset, and atomic split routes for logical accounts.
type AccountController struct {
	accountService service.AccountService
	clientService  service.ClientService
	inboundService service.InboundService
	xrayService    service.XrayService
}

func NewAccountController(g *gin.RouterGroup) *AccountController {
	a := &AccountController{}
	a.initRouter(g)
	return a
}

func (a *AccountController) initRouter(g *gin.RouterGroup) {
	g.GET("/list", a.list)
	g.GET("/get/:id", a.get)
	g.POST("/add", a.add)
	g.POST("/update/:id", a.update)
	g.POST("/del/:id", a.del)
	g.POST("/:id/bind", a.bind)
	g.POST("/:id/unbind", a.unbind)
	g.POST("/:id/resetTraffic", a.resetTraffic)
	g.POST("/splitFromInbound", a.splitFromInbound)
}

func parseAccountIDParam(c *gin.Context) (int, error) {
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil || id <= 0 {
		return 0, common.NewError("invalid account id")
	}
	return id, nil
}

func (a *AccountController) list(c *gin.Context) {
	rows, err := a.accountService.List()
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	jsonObj(c, rows, nil)
}

func (a *AccountController) get(c *gin.Context) {
	id, err := parseAccountIDParam(c)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	row, err := a.accountService.Get(id)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	jsonObj(c, row, nil)
}

func (a *AccountController) add(c *gin.Context) {
	var req service.ClientAccountMutation
	if err := c.ShouldBindJSON(&req); err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	acc, err := a.accountService.Create(req)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	jsonObj(c, acc, nil)
	notifyClientsChanged()
}

func (a *AccountController) update(c *gin.Context) {
	id, err := parseAccountIDParam(c)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	var req service.ClientAccountMutation
	if err := c.ShouldBindJSON(&req); err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	acc, needRestart, err := a.accountService.Update(&a.inboundService, &a.clientService, id, req)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	if needRestart {
		a.xrayService.SetToNeedRestart()
	}
	jsonObj(c, acc, nil)
	notifyClientsChanged()
}

func (a *AccountController) del(c *gin.Context) {
	id, err := parseAccountIDParam(c)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	var req service.ClientAccountDeleteRequest
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	deleteChildren := true
	if req.DeleteChildren != nil {
		deleteChildren = *req.DeleteChildren
	}
	affected, needRestart, err := a.accountService.Delete(&a.inboundService, &a.clientService, id, deleteChildren, req.KeepTraffic)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	if needRestart {
		a.xrayService.SetToNeedRestart()
	}
	jsonObj(c, service.ClientAccountActionResult{AccountId: id, Affected: affected}, nil)
	notifyClientsChanged()
}

func (a *AccountController) bind(c *gin.Context) {
	id, err := parseAccountIDParam(c)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	var req service.ClientAccountBindRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	affected, needRestart, err := a.accountService.BindClients(&a.inboundService, &a.clientService, id, req)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	if needRestart {
		a.xrayService.SetToNeedRestart()
	}
	jsonObj(c, service.ClientAccountActionResult{AccountId: id, Affected: affected}, nil)
	notifyClientsChanged()
}

func (a *AccountController) unbind(c *gin.Context) {
	id, err := parseAccountIDParam(c)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	var req service.ClientAccountUnbindRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	affected, err := a.accountService.UnbindClients(id, req)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	jsonObj(c, service.ClientAccountActionResult{AccountId: id, Affected: affected}, nil)
	notifyClientsChanged()
}

func (a *AccountController) resetTraffic(c *gin.Context) {
	id, err := parseAccountIDParam(c)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	affected, needRestart, err := a.accountService.ResetTraffic(&a.inboundService, &a.clientService, id)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	if needRestart {
		a.xrayService.SetToNeedRestart()
	}
	jsonObj(c, service.ClientAccountActionResult{AccountId: id, Affected: affected}, nil)
	notifyClientsChanged()
}

func (a *AccountController) splitFromInbound(c *gin.Context) {
	var req service.ClientAccountSplitRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	res, err := a.accountService.SplitInboundClient(&a.inboundService, &a.xrayService, req)
	if err != nil {
		jsonMsg(c, I18nWeb(c, "somethingWentWrong"), err)
		return
	}
	jsonObj(c, res, nil)
	notifyClientsChanged()
}
