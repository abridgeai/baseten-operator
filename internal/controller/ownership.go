package controller

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	modelsv1alpha1 "github.com/abridgeai/baseten-operator/api/v1alpha1"
	"github.com/abridgeai/baseten-operator/internal/baseten"
)

const mlProfile = "ml-v1"

var mlModelName = regexp.MustCompile(`^ml-v1-[a-z0-9]([a-z0-9-]*[a-z0-9])?-[0-9a-f]{16}$`)

var errSiblingPush = errors.New("waiting for a sibling environment's truss push")

func (r *BasetenModelReconciler) ownsName(name string) bool {
	switch r.BasetenProfile {
	case "":
		return !strings.HasPrefix(name, mlProfile+"-")
	case mlProfile:
		return len(name) <= 83 && mlModelName.MatchString(name)
	default:
		return false
	}
}

func (r *BasetenModelReconciler) blockOwnership(ctx context.Context, model *modelsv1alpha1.BasetenModel, reason string) (ctrl.Result, error) {
	status := baseten.DeploymentStatusFailed
	if !model.DeletionTimestamp.IsZero() {
		status = statusDeleteBlocked
	}
	return ctrl.Result{RequeueAfter: 30 * time.Second}, r.updateStatus(ctx, model, statusUpdate{
		deploymentStatus: status, message: reason,
	})
}

// A bound ML CR must never follow a replacement with the same name. Keep the
// original pin on failure, including 404s on individual deployment endpoints.
func (r *BasetenModelReconciler) verifyBinding(ctx context.Context, model *modelsv1alpha1.BasetenModel) (gone bool, err error) {
	id, err := r.BasetenClient.FindModelIDByName(ctx, model.Spec.ModelName, model.Spec.Team)
	if err != nil {
		return false, fmt.Errorf("cannot verify model %q: %w", model.Spec.ModelName, err)
	}
	pin := model.Status.ModelID
	if id == "" && !model.DeletionTimestamp.IsZero() {
		// A sibling finalizer may already have deleted the whole model.
		if _, err := r.BasetenClient.ListEnvironments(ctx, pin); baseten.IsNotFoundError(err) {
			return true, nil
		}
	}
	if id != pin {
		return false, fmt.Errorf("model %q resolved to %q, expected pinned ID %q; refusing to retarget", model.Spec.ModelName, id, pin)
	}
	return false, nil
}

type modelBinding struct {
	team, name string
}

func bindingFor(model *modelsv1alpha1.BasetenModel) modelBinding {
	return modelBinding{team: model.Spec.Team, name: model.Spec.ModelName}
}

func pushInFlight(model *modelsv1alpha1.BasetenModel) bool {
	return model.Status.TrussPushStatus == statusTrussPushing && model.Status.TrussPushTime != nil &&
		time.Since(model.Status.TrussPushTime.Time) < trussPushStaleTimeout
}

// Environment CRs share one Baseten model. Read through the API server on first
// binding and teardown: the informer can lag a sibling's push reservation.
// During deletion, the strongest policy on any terminating sibling protects the whole model.
func (r *BasetenModelReconciler) checkSiblings(ctx context.Context, model *modelsv1alpha1.BasetenModel, id string) (guarded bool, err error) {
	var models modelsv1alpha1.BasetenModelList
	if err := r.APIReader.List(ctx, &models); err != nil {
		return false, fmt.Errorf("cannot verify sibling environments: %w", err)
	}
	for i := range models.Items {
		other := &models.Items[i]
		if other.UID == model.UID || other.Spec.ModelName != model.Spec.ModelName {
			continue
		}
		if other.Spec.Team != model.Spec.Team {
			// A team may be set after first binding. A conflicting team
			// cannot release another resource's hold on the same pin.
			if id != "" && other.Status.ModelID == id {
				return false, fmt.Errorf("sibling %s pins model ID %q under another team", other.Name, id)
			}
			if other.Spec.Team == "" || model.Spec.Team == "" {
				return false, fmt.Errorf("cannot distinguish model %q from sibling %s without an explicit team on both", model.Spec.ModelName, other.Name)
			}
			continue
		}
		if id == "" && !model.DeletionTimestamp.IsZero() {
			// Two unbound resources cannot delete the vendor model. Only wait
			// for a terminating sibling capable of deleting it.
			if !other.DeletionTimestamp.IsZero() && deletesModel(other) && (other.Status.ModelID != "" || pushInFlight(other)) {
				return false, fmt.Errorf("waiting for terminating sibling %s to finish guarded deletion", other.Name)
			}
			continue
		}
		if pushInFlight(other) {
			return false, errSiblingPush
		}
		if other.Status.ModelID != "" && other.Status.ModelID != id {
			return false, fmt.Errorf("sibling %s is pinned to a different model ID %q", other.Name, other.Status.ModelID)
		}
		if !model.DeletionTimestamp.IsZero() {
			if other.DeletionTimestamp.IsZero() || !deletesModel(other) {
				return false, fmt.Errorf("sibling %s still retains this model", other.Name)
			}
			guarded = guarded || other.Spec.DeletionPolicy == modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
		}
	}
	return guarded, nil
}

func deletesModel(model *modelsv1alpha1.BasetenModel) bool {
	policy := model.Spec.DeletionPolicy
	return effectiveMode(model) == modelsv1alpha1.ModeReconcile &&
		(policy == modelsv1alpha1.DeletionPolicyDelete || policy == modelsv1alpha1.DeletionPolicyDeleteWithGuardrails)
}
