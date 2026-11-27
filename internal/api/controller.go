package api

import (
	"errors"
	"net/http"

	"github.com/dionysia-dev/dionysia/internal/db"
	"github.com/dionysia-dev/dionysia/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type InputController struct {
	inputHandler service.InputHandler
}

type NotificationController struct {
	notificationHandler service.NotificationHandler
}

type OriginController struct {
	originHandler service.OriginHandler
}

func NewInputController(inputHandler service.InputHandler) *InputController {
	return &InputController{inputHandler: inputHandler}
}

// @Summary Create an input
// @Description Create an input ready to be ingested
// @Accept json
// @Produce json
// @Param input body api.InputData true "Input data"
// @Success 201 {object} api.SuccessResponse
// @Failure 400 {object} api.ErrorResponse "Invalid input data"
// @Failure 500 {object} api.ErrorResponse "Internal server error"
// @Router /inputs [post]
func (c *InputController) CreateInput(ctx *gin.Context) {
	var inputData InputData
	if err := ctx.BindJSON(&inputData); err != nil {
		statusCode, response := HandleValidationError(err)
		if statusCode == 0 && response == nil {
			ctx.JSON(http.StatusInternalServerError, ErrorResponse{
				Error: Error{Message: "InternalServerError: handle validation failed"},
			})

			return
		}

		ctx.JSON(int(statusCode), response)

		return
	}

	input, err := c.inputHandler.CreateInput(ctx, inputData.ToInput())
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed creating input"},
		})

		return
	}

	responseData := FromInput(input)
	ctx.JSON(http.StatusCreated, SuccessResponse{
		Message: "Input created successfully",
		Data:    responseData,
	})
}

// @Summary Get input
// @Description Get input information by ID
// @Produce json
// @Param id path string true "Input ID"
// @Success 200 {object} api.SuccessResponse
// @Failure 400 {object} api.ErrorResponse "Invalid UUID format"
// @Failure 500 {object} api.ErrorResponse "Internal server error"
// @Router /inputs/{id} [get]
func (c *InputController) GetInput(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Param("id"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, ErrorResponse{
			Error: Error{Message: "BadRequest: invalid UUID format"},
		})

		return
	}

	input, err := c.inputHandler.GetInput(ctx, id)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed creating input"},
		})

		return
	}

	responseData := FromInput(input)
	ctx.JSON(http.StatusOK, SuccessResponse{
		Data: responseData,
	})
}

// @Summary Delete input
// @Description Delete input by ID
// @Produce json
// @Param id path string true "Input ID"
// @Success 200 {object} api.SuccessResponse
// @Failure 400 {object} api.ErrorResponse "Invalid UUID format"
// @Failure 500 {object} api.ErrorResponse "Internal server error"
// @Router /inputs/{id} [delete]
func (c *InputController) DeleteInput(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Param("id"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, ErrorResponse{
			Error: Error{Message: "BadRequest: invalid UUID format"},
		})

		return
	}

	if err := c.inputHandler.DeleteInput(ctx, id); err != nil {
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed deleting input"},
		})

		return
	}

	ctx.JSON(http.StatusOK, SuccessResponse{
		Message: "Input deleted successfully",
	})
}

func (c *InputController) Authenticate(ctx *gin.Context) {
	var authData IngestAuthData
	if err := ctx.BindJSON(&authData); err != nil {
		statusCode, response := HandleValidationError(err)
		if statusCode == 0 && response == nil {
			ctx.JSON(http.StatusInternalServerError, ErrorResponse{
				Error: Error{Message: "InternalServerError: failed to authenticate"},
			})

			return
		}

		ctx.JSON(int(statusCode), response)

		return
	}

	err := c.inputHandler.Authenticate(ctx, service.IngestAuth{
		Path:   authData.Path,
		Action: authData.Action,
	})

	switch {
	case err == service.ErrFailedAuth:
		ctx.JSON(http.StatusBadRequest, ErrorResponse{
			Error: Error{Message: "BadRequest: invalid credentials"},
		})

		return
	case err != nil:
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed to authenticate"},
		})

		return
	}

	ctx.JSON(http.StatusOK, SuccessResponse{
		Message: "Ingest authenticated successfully",
	})
}

func NewNotificationController(nh service.NotificationHandler) *NotificationController {
	return &NotificationController{
		notificationHandler: nh,
	}
}

// @Summary Enqueue packing job
// @Description Enqueue a packaging job for the given input.
// @Description When a packaging job for the same input is already queued or
// @Description running, the request is merged into it and 202 is returned; no
// @Description second job is created. 201 is returned only when a new job was
// @Description reliably accepted by the queue.
// @Produce json
// @Param id query string true "Input ID"
// @Success 201 {object} api.SuccessResponse "Packaging job accepted"
// @Success 202 {object} api.SuccessResponse "Merged into an in-flight packaging job"
// @Failure 400 {object} api.ErrorResponse "Invalid UUID format"
// @Failure 404 {object} api.ErrorResponse "Input not found"
// @Failure 500 {object} api.ErrorResponse "Failed to accept the packaging job"
// @Router /notifications/package [post]
func (n *NotificationController) EnqueuePackaging(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Query("id"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, ErrorResponse{
			Error: Error{Message: "BadRequest: invalid UUID format"},
		})

		return
	}

	err = n.notificationHandler.PackageStream(ctx, id)
	switch {
	case errors.Is(err, service.ErrPackagingInProgress):
		ctx.JSON(http.StatusAccepted, SuccessResponse{
			Message: "Packaging job already in progress, request merged",
		})

		return
	case errors.Is(err, db.ErrNotFound):
		ctx.JSON(http.StatusNotFound, ErrorResponse{
			Error: Error{Message: "NotFound: input does not exist"},
		})

		return
	case err != nil:
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed to enqueue packaging job"},
		})

		return
	}

	ctx.JSON(http.StatusCreated, SuccessResponse{
		Message: "Packaging job enqueued successfully",
	})
}

// @Summary Get packaging status
// @Description Get the last known packaging status of an input.
// @Produce json
// @Param id path string true "Input ID"
// @Success 200 {object} api.SuccessResponse
// @Failure 400 {object} api.ErrorResponse "Invalid UUID format"
// @Failure 500 {object} api.ErrorResponse "Internal server error"
// @Router /notifications/package/{id} [get]
func (n *NotificationController) GetPackagingStatus(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Param("id"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, ErrorResponse{
			Error: Error{Message: "BadRequest: invalid UUID format"},
		})

		return
	}

	status, detail, err := n.notificationHandler.PackagingStatus(ctx, id)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed to get packaging status"},
		})

		return
	}

	ctx.JSON(http.StatusOK, SuccessResponse{
		Data: PackagingStatusData{Status: string(status), Detail: detail},
	})
}

func NewOriginController(oh service.OriginHandler) *OriginController {
	return &OriginController{originHandler: oh}
}

func (o *OriginController) UpdateOrigin(ctx *gin.Context) {
	var originData OriginData
	if err := ctx.BindJSON(&originData); err != nil {
		statusCode, response := HandleValidationError(err)
		if statusCode == 0 && response == nil {
			ctx.JSON(http.StatusInternalServerError, ErrorResponse{
				Error: Error{Message: "InternalServerError: failed to update origin"},
			})

			return
		}

		ctx.JSON(int(statusCode), response)

		return
	}

	origin := originData.ToOrigin()
	if err := o.originHandler.Update(ctx, origin); err != nil {
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed to update origin"},
		})

		return
	}

	ctx.JSON(http.StatusOK, SuccessResponse{
		Message: "Origin updated successfully",
	})
}

func (o *OriginController) GetOrigin(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Param("id"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, ErrorResponse{
			Error: Error{Message: "BadRequest: invalid UUID format"},
		})

		return
	}

	origin, err := o.originHandler.Get(ctx, id)
	if err != nil {
		ctx.JSON(http.StatusInternalServerError, ErrorResponse{
			Error: Error{Message: "InternalServerError: failed to get origin"},
		})

		return
	}

	ctx.JSON(http.StatusOK, SuccessResponse{
		Data: FromOrigin(origin),
	})
}
