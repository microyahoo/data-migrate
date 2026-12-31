package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func taskSupportsPublicVisibility(task *model.Task) bool {
	return task != nil && (task.TaskType == "" || task.TaskType == model.TaskTypeSync || task.TaskType == model.TaskTypeLanding)
}

func taskIsPubliclyVisible(task *model.Task) bool {
	return taskSupportsPublicVisibility(task) && task.IsPublic
}

// taskReadAccess applies the same visibility rules to task details and history.
func taskReadAccess(t *model.Task, u *auth.User, token string) (shared, allowed bool) {
	if u.IsAdmin || (taskSupportsPublicVisibility(t) && u.Owns(t.Owner)) {
		return false, true
	}
	if taskIsPubliclyVisible(t) || shareTokenMatches(t.ShareToken, token) {
		return true, true
	}
	return false, false
}

type taskVisibilityInput struct {
	ID   string `path:"id"`
	Body struct {
		IsPublic *bool `json:"is_public" doc:"Required and must be an explicit true or false. An absent, empty or null value is rejected with 400 rather than treated as false, so a typo cannot silently unpublish a task."`
	}
}

type taskVisibilityOutput struct {
	Body struct {
		IsPublic bool `json:"is_public" doc:"The task's public visibility after the update."`
	}
}

func (s *Server) humaSetTaskVisibility(ctx context.Context, input *taskVisibilityInput) (*taskVisibilityOutput, error) {
	user, authError := userFromCtx(ctx)
	if authError != nil {
		return nil, authError
	}
	if input.Body.IsPublic == nil {
		return nil, badRequest("is_public is required")
	}
	isPublic := *input.Body.IsPublic
	notFound := &apiError{status: http.StatusNotFound, Message: fmt.Sprintf("task %s not found", input.ID)}
	var current bool
	var owner string
	var updateError error
	task, lookupError := s.lookupTask(ctx, input.ID)
	if lookupError != nil {
		return nil, &apiError{status: http.StatusInternalServerError, Message: "query task failed", cause: logging.WithErrorStage("lookup_task", lookupError)}
	}
	if task != nil {
		if task.Owner == "" || !user.Owns(task.Owner) {
			return nil, notFound
		}
		if isPublic && !taskSupportsPublicVisibility(task) {
			return nil, badRequest("only sync and landing tasks can be made public")
		}
		current = task.IsPublic
		owner = task.Owner
		updateError = s.Store.SetTaskPublic(input.ID, isPublic)
	} else {
		task, lookupError := s.lookupDiffManifestTask(ctx, input.ID)
		if lookupError != nil {
			return nil, &apiError{status: http.StatusInternalServerError, Message: "query manifest task failed", cause: logging.WithErrorStage("lookup_diff_manifest", lookupError)}
		}
		if task == nil {
			return nil, notFound
		}
		if task.Owner == "" || !user.Owns(task.Owner) || strings.HasPrefix(task.Name, "internal precheck:") || task.ParentTaskID != "" {
			return nil, notFound
		}
		if isPublic {
			return nil, badRequest("insight tasks cannot be made public")
		}
		current = task.IsPublic
		owner = task.Owner
		updateError = s.Store.SetDiffManifestTaskPublic(input.ID, isPublic)
	}
	if updateError != nil {
		if errors.Is(updateError, store.ErrTaskNotFound) {
			return nil, notFound
		}
		return nil, &apiError{status: http.StatusInternalServerError, Message: updateError.Error(), cause: updateError}
	}
	if current != isPublic && s.Hub != nil {
		s.Hub.Publish(EventTaskVisibilityChanged, map[string]any{"id": input.ID, "owner": owner, "is_public": isPublic})
	}
	output := &taskVisibilityOutput{}
	output.Body.IsPublic = isPublic
	return output, nil
}
