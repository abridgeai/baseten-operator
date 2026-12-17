/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modelsv1alpha1 "github.com/abridgeai/baseten-operator/api/v1alpha1"
	"github.com/abridgeai/baseten-operator/internal/baseten"
	"github.com/abridgeai/baseten-operator/internal/truss"
)

const (
	statusPromoting           = "PROMOTING"
	statusPromotingDeployment = "PROMOTING_DEPLOYMENT"
	statusPending             = "PENDING"
	statusTrussPushing        = "TRUSS_PUSHING"
	statusTrussPushDone       = "TRUSS_PUSH_DONE"
	statusTrussPushFailed     = "TRUSS_PUSH_FAILED"
	statusPaused              = "PAUSED"
	statusDeleting            = "DELETING"
	statusDeleteFailed        = "DELETE_FAILED"
	statusDeleteBlocked       = "DELETE_BLOCKED"

	conditionReady       = "Ready"
	conditionProgressing = "Progressing"

	// trussPushStaleTimeout is the safety net for clearing stale TRUSS_PUSHING state
	// if the goroutine is killed before it can write back (e.g., pod restart).
	trussPushStaleTimeout = 5 * time.Minute
	pushResultTimeout     = 10 * time.Second

	maxPushErrorLen = 512

	// deploymentRetryDeadline is how long the operator retries failed deployments
	// before giving up with a TerminalError. After this, the resource stops requeueing
	// until the spec changes.
	deploymentRetryDeadline = 2 * time.Hour

	// retryBaseInterval is the initial backoff interval for deployment retries.
	retryBaseInterval = 2 * time.Minute

	// retryMaxInterval is the maximum backoff interval for deployment retries.
	retryMaxInterval = 30 * time.Minute

	// reconcileTimeout bounds one pass, so a hung Baseten API cannot hold a worker. It stays
	// above the worst chain that still succeeds: about 6 calls at the 30 s client timeout.
	reconcileTimeout = 4 * time.Minute

	// retryJitterFraction is the maximum fraction of jitter added to retry intervals (0-50%).
	retryJitterFraction = 0.5
)

// BasetenModelReconciler reconciles a BasetenModel object
type BasetenModelReconciler struct {
	client.Client
	// APIReader bypasses the informer for setup scripts and push coordination.
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	BasetenClient           baseten.ClientInterface
	TrussPusher             truss.PusherInterface
	Recorder                record.EventRecorder
	BasetenProfile          string
	ObserveOnly             bool
	MaxConcurrentReconciles int           // concurrent reconcile workers (default 1)
	PushSemaphore           chan struct{} // bounds concurrent async truss push goroutines

	pollState sync.Map // client.ObjectKey -> pollState; one key never reconciles concurrently
	binding   sync.Map // modelBinding -> in-progress first binding or teardown on this leader
}

type pollState struct {
	token string
	wait  time.Duration
}

type statusUpdate struct {
	deploymentStatus           string
	message                    string
	modelID                    string
	sourceDeploymentID         string
	sourceDeploymentName       string
	activeDeploymentName       string
	candidateDeploymentID      string
	candidateDeploymentName    string
	clearCandidate             bool
	pushStarted                bool
	replicaCount               int32
	firstDeploymentFailureTime *metav1.Time
}

// +kubebuilder:rbac:groups=models.baseten.com,resources=basetenmodels,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=models.baseten.com,resources=basetenmodels/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=models.baseten.com,resources=basetenmodels/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get

func (r *BasetenModelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Reconciling BasetenModel", "name", req.Name, "namespace", req.Namespace)

	model := &modelsv1alpha1.BasetenModel{}
	if err := r.Get(ctx, req.NamespacedName, model); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	mode := effectiveMode(model)
	if mode != modelsv1alpha1.ModePause && (model.DeletionTimestamp.IsZero() || deletesModel(model)) {
		if !r.ownsName(model.Spec.ModelName) {
			return r.blockOwnership(ctx, model, fmt.Sprintf("model %q is outside this operator's ownership profile", model.Spec.ModelName))
		}
		if r.ObserveOnly && mode != modelsv1alpha1.ModeObserve {
			return r.blockOwnership(ctx, model, "this operator is observe-only")
		}
	}
	// Serialize the lookup through persistence of TRUSS_PUSHING, not just
	// goroutine launch. The live sibling check covers the async part.
	if r.BasetenProfile == mlProfile && mode == modelsv1alpha1.ModeReconcile && (model.Status.ModelID == "" || !model.DeletionTimestamp.IsZero()) {
		key := bindingFor(model)
		if _, busy := r.binding.LoadOrStore(key, struct{}{}); busy {
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		defer r.binding.Delete(key)
	}
	if handled, result, err := r.reconcileLifecycle(ctx, model); handled {
		return result, err
	}

	if r.BasetenProfile == mlProfile {
		if mode == modelsv1alpha1.ModeReconcile && pushInFlight(model) {
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		if model.Status.ModelID != "" {
			if _, err := r.verifyBinding(ctx, model); err != nil {
				return r.blockOwnership(ctx, model, err.Error())
			}
		} else if model.Status.ModelIDResolvedTime != nil {
			return r.blockOwnership(ctx, model, "previously bound model has lost its ID; refusing to retarget")
		}
	}

	// Observe mode short-circuits normal reconciliation with a read-only path.
	if mode == modelsv1alpha1.ModeObserve {
		return r.reconcileObserve(ctx, model)
	}

	return r.reconcileWriter(ctx, model)
}

func (r *BasetenModelReconciler) reconcileWriter(ctx context.Context, model *modelsv1alpha1.BasetenModel) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	// Step 1: Resolve model ID (cached in status after first lookup)
	modelID, result, err := r.resolveModelID(ctx, model)
	if err != nil || result != nil {
		return *result, err
	}

	envName := model.Spec.Environment.Name

	// Step 1.5: Determine source deployment (either from spec or via truss push)
	sourceDeploymentName, depResult, err := r.resolveSourceDeployment(ctx, model, modelID)
	if err != nil || depResult != nil {
		if r.invalidateModelID(ctx, model, err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return *depResult, err
	}

	// Model not yet created — push launched or in flight, wait for it
	if modelID == "" {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	// Step 2: Reconcile environment (create if needed, fix autoscaling drift)
	env, envResult, err := r.reconcileEnvironment(ctx, model, modelID, envName)
	if err != nil || envResult != nil {
		if r.invalidateModelID(ctx, model, err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return *envResult, err
	}

	logger.Info("Environment reconciled", "environment", envName)
	autoscalingWait := autoscalingWaitSuffix(model, env)

	if currentServesSource(model, env, sourceDeploymentName) && (r.BasetenProfile != mlProfile || env.CandidateDeployment == nil) {
		logger.V(1).Info("Current deployment matches source prefix",
			"currentDeployment", env.CurrentDeployment.Name,
			"sourceDeploymentName", sourceDeploymentName,
			"status", env.CurrentDeployment.Status)

		if env.CurrentDeployment.Status == baseten.DeploymentStatusInactive {
			logger.Info("Reactivating inactive current deployment",
				"deploymentID", env.CurrentDeployment.ID,
				"deploymentName", env.CurrentDeployment.Name)
			if err := r.BasetenClient.ActivateDeployment(ctx, modelID, env.CurrentDeployment.ID); err != nil {
				logger.Error(err, "Failed to reactivate current deployment")
				r.logUpdateStatus(ctx, model, statusUpdate{
					deploymentStatus:     baseten.DeploymentStatusFailed,
					message:              fmt.Sprintf("failed to reactivate deployment %s in %s environment: %v", env.CurrentDeployment.Name, envName, err),
					modelID:              modelID,
					activeDeploymentName: env.CurrentDeployment.Name,
					replicaCount:         env.CurrentDeployment.ActiveReplicaCount,
				})
				if r.invalidateModelID(ctx, model, err) {
					return ctrl.Result{RequeueAfter: time.Second}, nil
				}
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
			r.Recorder.Eventf(model, corev1.EventTypeNormal, EventDeploymentReactivated, "Reactivating inactive deployment %s in %s environment", env.CurrentDeployment.Name, envName)
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus:     baseten.DeploymentStatusActivating,
				message:              fmt.Sprintf("reactivating inactive deployment %s in %s environment", env.CurrentDeployment.Name, envName),
				modelID:              modelID,
				activeDeploymentName: env.CurrentDeployment.Name,
				replicaCount:         env.CurrentDeployment.ActiveReplicaCount,
			})
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}

		su := statusUpdate{
			deploymentStatus:     steadyStateStatus(env.CurrentDeployment.Status, autoscalingWait),
			message:              steadyStateMessage(env.CurrentDeployment, envName, env.AutoscalingSettings) + autoscalingWait,
			modelID:              modelID,
			activeDeploymentName: env.CurrentDeployment.Name,
			replicaCount:         env.CurrentDeployment.ActiveReplicaCount,
		}

		if r.BasetenProfile == mlProfile {
			// A writer can adopt an existing deployment without ever promoting it.
			su.sourceDeploymentName = sourceDeploymentName
		}

		if model.Status.CandidateDeploymentID != "" || model.Status.CandidateDeploymentName != "" {
			logger.Info("Promotion complete, clearing candidate fields")
			su.clearCandidate = true
			r.Recorder.Eventf(model, corev1.EventTypeNormal, EventDeploymentActive, "Deployment %s is now active in %s", env.CurrentDeployment.Name, envName)
		}

		if err := r.updateStatus(ctx, model, su); err != nil {
			logger.Error(err, "Failed to update status")
			return ctrl.Result{}, err
		}

		// Orphan cleanup: only when opted in and in steady state
		if model.Spec.OrphanDeploymentCleanup != nil {
			r.reconcileOrphanCleanup(ctx, model, modelID)
		}

		r.resetWait(model)
		if autoscalingWait != "" {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
	}

	if env.CandidateDeployment != nil && baseten.DeploymentNameMatchesPrefix(env.CandidateDeployment.Name, sourceDeploymentName) {
		logger.Info("Candidate deployment matches source prefix, promotion in progress",
			"candidateDeployment", env.CandidateDeployment.Name,
			"candidateStatus", env.CandidateDeployment.Status)

		su := statusUpdate{
			deploymentStatus:        statusPromoting,
			message:                 promotionMessage(env.CurrentDeployment, env.CandidateDeployment) + autoscalingWait,
			modelID:                 modelID,
			candidateDeploymentName: env.CandidateDeployment.Name,
			replicaCount:            env.CandidateDeployment.ActiveReplicaCount,
		}
		if env.CurrentDeployment != nil {
			su.activeDeploymentName = env.CurrentDeployment.Name
		}
		if model.Status.CandidateDeploymentID != "" {
			su.candidateDeploymentID = model.Status.CandidateDeploymentID
		}

		if baseten.IsTerminalFailure(env.CandidateDeployment.Status) {
			return r.handleCandidateFailure(ctx, model, modelID, env, su)
		}

		r.logUpdateStatus(ctx, model, su)
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	logger.Info("No matching deployment in environment, checking promotion eligibility",
		"sourceDeploymentName", sourceDeploymentName)

	if result := r.checkDoublePromoteGuard(ctx, model, env, modelID, sourceDeploymentName); result != nil {
		return *result, nil
	}

	sourceDeploymentID, result, err := r.validateSourceDeployment(ctx, model, modelID, sourceDeploymentName, env.CurrentDeployment)
	if err != nil || result != nil {
		if r.invalidateModelID(ctx, model, err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return *result, err
	}

	logger.Info("Promoting source deployment to target environment",
		"sourceDeploymentID", sourceDeploymentID,
		"sourceDeploymentName", sourceDeploymentName,
		"targetEnvironment", envName)

	r.logUpdateStatus(ctx, model, statusUpdate{
		deploymentStatus:   statusPromotingDeployment,
		message:            fmt.Sprintf("%spromoting %s to %s", activePrefix(env.CurrentDeployment), sourceDeploymentName, envName),
		modelID:            modelID,
		sourceDeploymentID: sourceDeploymentID,
	})

	targetDep, err := r.BasetenClient.Promote(ctx, modelID, sourceDeploymentID, envName, model.Spec.Environment.PromotionSettings)
	if err != nil {
		logger.Error(err, "Failed to promote source deployment")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventPromotionFailed, "Failed to promote %s to %s: %v", sourceDeploymentName, envName, err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus:   baseten.DeploymentStatusFailed,
			message:            fmt.Sprintf("%spromotion of '%s' to %s failed: %v", activePrefix(env.CurrentDeployment), sourceDeploymentName, envName, err),
			modelID:            modelID,
			sourceDeploymentID: sourceDeploymentID,
		})
		if r.invalidateModelID(ctx, model, err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	logger.Info("Source deployment promoted successfully",
		"sourceDeploymentID", sourceDeploymentID,
		"sourceDeploymentName", sourceDeploymentName,
		"targetDeploymentID", targetDep.ID,
		"targetDeploymentName", targetDep.Name,
		"targetStatus", targetDep.Status)

	r.Recorder.Eventf(model, corev1.EventTypeNormal, EventDeploymentPromoted, "Promoted %s to %s environment", sourceDeploymentName, envName)

	su := statusUpdate{
		deploymentStatus:        statusPromoting,
		message:                 fmt.Sprintf("%spromoted %s to %s (%s)", activePrefix(env.CurrentDeployment), sourceDeploymentName, envName, targetDep.Status),
		modelID:                 modelID,
		sourceDeploymentID:      sourceDeploymentID,
		sourceDeploymentName:    sourceDeploymentName,
		candidateDeploymentID:   targetDep.ID,
		candidateDeploymentName: targetDep.Name,
		replicaCount:            targetDep.ActiveReplicaCount,
	}
	if env.CurrentDeployment != nil {
		su.activeDeploymentName = env.CurrentDeployment.Name
	}

	if err := r.updateStatus(ctx, model, su); err != nil {
		logger.Error(err, "Failed to update status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

// checkDoublePromoteGuard prevents re-promoting when a promotion is already in progress.
// Returns a non-nil result if the guard is active (caller should return immediately).
func (r *BasetenModelReconciler) checkDoublePromoteGuard(ctx context.Context, model *modelsv1alpha1.BasetenModel, env *baseten.Environment, modelID, sourceDeploymentName string) *ctrl.Result {
	logger := log.FromContext(ctx)

	// Clear stale candidate if source changed or promotion completed
	if model.Status.CandidateDeploymentID != "" {
		if env.CandidateDeployment == nil || !baseten.DeploymentNameMatchesPrefix(env.CandidateDeployment.Name, sourceDeploymentName) {
			logger.Info("Clearing stale candidateDeploymentID (source changed or promotion completed)",
				"staleCandidateDeploymentID", model.Status.CandidateDeploymentID)
			model.Status.CandidateDeploymentID = ""
			model.Status.CandidateDeploymentName = ""
		}
	}

	if model.Status.CandidateDeploymentID == "" && env.CandidateDeployment == nil {
		return nil
	}

	candidateName := ""
	candidateStatus := ""
	if env.CandidateDeployment != nil {
		candidateName = env.CandidateDeployment.Name
		candidateStatus = env.CandidateDeployment.Status
	}
	logger.Info("Another promotion already in progress, waiting",
		"candidateDeploymentID", model.Status.CandidateDeploymentID,
		"envCandidateName", candidateName)

	r.Recorder.Eventf(model, corev1.EventTypeWarning, EventPromotionBlocked, "Waiting for existing promotion to complete (candidate: %s)", candidateName)

	msg := fmt.Sprintf("%swaiting for existing promotion to complete (candidate: %s, status: %s)", activePrefix(env.CurrentDeployment), candidateName, candidateStatus)
	if env.CandidateDeployment != nil {
		msg = promotionMessage(env.CurrentDeployment, env.CandidateDeployment) + " — waiting for completion before promoting " + sourceDeploymentName
	}

	su := statusUpdate{
		deploymentStatus:        statusPromoting,
		message:                 msg + autoscalingWaitSuffix(model, env),
		modelID:                 modelID,
		candidateDeploymentID:   model.Status.CandidateDeploymentID,
		candidateDeploymentName: candidateName,
	}
	if env.CurrentDeployment != nil {
		su.activeDeploymentName = env.CurrentDeployment.Name
	}

	r.logUpdateStatus(ctx, model, su)
	result := ctrl.Result{RequeueAfter: 30 * time.Second}
	return &result
}

func (r *BasetenModelReconciler) reconcileOrphanCleanup(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string) {
	logger := log.FromContext(ctx)
	cleanup := model.Spec.OrphanDeploymentCleanup

	// Skip cleanup if interval not configured (feature disabled)
	if cleanup.IntervalMinutes == nil {
		return
	}
	// Skip cleanup if interval hasn't elapsed (rate limiting to avoid API churn)
	if model.Status.LastCleanupTime != nil && time.Since(model.Status.LastCleanupTime.Time) < time.Duration(*cleanup.IntervalMinutes)*time.Minute {
		return
	}

	scaleIn := cleanup.ScaleToZero != nil && *cleanup.ScaleToZero
	deleteStale := cleanup.Delete != nil && *cleanup.Delete
	// Skip cleanup if neither action is enabled (nothing to do)
	if !scaleIn && !deleteStale {
		return
	}

	orphans, err := r.findOrphanDeployments(ctx, model, modelID)
	if err != nil {
		logger.Error(err, "Failed to find orphan deployments")
		return
	}

	logger.Info("Orphan cleanup: found orphan deployments", "count", len(orphans))

	scaledIn := 0
	var scaledNames []string
	if scaleIn {
		scaledIn, scaledNames = r.scaleInOrphans(ctx, modelID, orphans)
	}

	deleted := 0
	var deletedNames []string
	if deleteStale {
		deleted, deletedNames = r.deleteStaleOrphans(ctx, model, modelID, orphans, cleanup)
	}

	if scaledIn > 0 {
		r.Recorder.Eventf(model, corev1.EventTypeNormal, EventOrphanDeploymentsScaledIn, "Scaled in %d orphan deployments: %s", scaledIn, strings.Join(scaledNames, ", "))
	}
	if deleted > 0 {
		r.Recorder.Eventf(model, corev1.EventTypeNormal, EventOrphanDeploymentsDeleted, "Deleted %d stale orphan deployments: %s", deleted, strings.Join(deletedNames, ", "))
	}

	now := metav1.Now()
	model.Status.LastCleanupTime = &now
	if err := r.Status().Update(ctx, model); err != nil {
		logger.Error(err, "Failed to update lastCleanupTime")
	}
}

func (r *BasetenModelReconciler) findOrphanDeployments(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string) ([]baseten.DeploymentDetail, error) {
	deployments, err := r.BasetenClient.ListDeployments(ctx, modelID)
	if err != nil {
		return nil, fmt.Errorf("listing deployments: %w", err)
	}

	environments, err := r.BasetenClient.ListEnvironments(ctx, modelID)
	if err != nil {
		return nil, fmt.Errorf("listing environments: %w", err)
	}

	protected := make(map[string]bool)
	for _, env := range environments {
		if env.CurrentDeployment != nil {
			protected[env.CurrentDeployment.ID] = true
		}
		if env.CandidateDeployment != nil {
			protected[env.CandidateDeployment.ID] = true
		}
	}

	orphans := make([]baseten.DeploymentDetail, 0, len(deployments))
	for _, dep := range deployments {
		// Skip deployments actively serving traffic in any environment
		if protected[dep.ID] {
			continue
		}
		// Skip production and development deployments (always protected regardless of environment status)
		if dep.IsProduction || dep.IsDevelopment {
			continue
		}
		// Same-source variants are protected if reusable OR env-attached;
		// INACTIVE / terminal-failure with env=null fall through as candidates.
		sourceDepName := model.Spec.SourceDeploymentName
		if sourceDepName == "" {
			sourceDepName = model.Status.SourceDeploymentName
		}
		if sourceDepName != "" &&
			baseten.DeploymentNameMatchesPrefix(dep.Name, sourceDepName) &&
			(dep.Environment != nil ||
				(dep.Status != baseten.DeploymentStatusInactive && !baseten.IsTerminalFailure(dep.Status))) {
			continue
		}
		orphans = append(orphans, dep)
	}
	return orphans, nil
}

func (r *BasetenModelReconciler) scaleInOrphans(ctx context.Context, modelID string, orphans []baseten.DeploymentDetail) (int, []string) {
	logger := log.FromContext(ctx)
	scaledIn := 0
	names := make([]string, 0, len(orphans))
	for _, dep := range orphans {
		// Skip if already scaled to zero (no API call needed)
		if dep.AutoscalingSettings != nil && dep.AutoscalingSettings.MinReplica == 0 {
			continue
		}
		if err := r.BasetenClient.UpdateDeploymentAutoscaling(ctx, modelID, dep.ID, 0); err != nil {
			logger.Error(err, "Failed to scale in orphan deployment", "deploymentID", dep.ID, "deploymentName", dep.Name)
			continue
		}
		logger.Info("Scaled in orphan deployment", "deploymentID", dep.ID, "deploymentName", dep.Name)
		scaledIn++
		names = append(names, dep.Name)
	}
	return scaledIn, names
}

func (r *BasetenModelReconciler) deleteStaleOrphans(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string, orphans []baseten.DeploymentDetail, cleanup *modelsv1alpha1.OrphanDeploymentCleanupConfig) (int, []string) {
	logger := log.FromContext(ctx)

	// Skip deletion if safety parameters not configured (prevents accidental mass deletion)
	if cleanup.DeleteAfterDays == nil || cleanup.MinToKeep == nil {
		logger.Info("Skipping stale orphan deletion: deleteAfterDays and minToKeep must be set")
		return 0, nil
	}
	staleDays := *cleanup.DeleteAfterDays
	minKeep := *cleanup.MinToKeep

	sourceDepName := model.Spec.SourceDeploymentName
	if sourceDepName == "" {
		sourceDepName = model.Status.SourceDeploymentName
	}

	// Protect the top minKeep newest orphans across all categories.
	sort.Slice(orphans, func(i, j int) bool {
		return orphans[i].CreatedAt > orphans[j].CreatedAt
	})
	protectedCount := int(minKeep)
	if protectedCount > len(orphans) {
		protectedCount = len(orphans)
	}
	candidates := orphans[protectedCount:]

	// Non-prefix orphans delete first; prefix-match same-source variants after.
	// (findOrphanDeployments has already filtered out env-attached prefix-match
	// variants, so no env check is needed here.)
	var nonPrefix, prefixMatched []baseten.DeploymentDetail
	for _, dep := range candidates {
		if sourceDepName != "" && baseten.DeploymentNameMatchesPrefix(dep.Name, sourceDepName) {
			prefixMatched = append(prefixMatched, dep)
			continue
		}
		nonPrefix = append(nonPrefix, dep)
	}

	oldestFirst := func(slice []baseten.DeploymentDetail) {
		sort.Slice(slice, func(i, j int) bool {
			return slice[i].CreatedAt < slice[j].CreatedAt
		})
	}
	oldestFirst(nonPrefix)
	oldestFirst(prefixMatched)

	cutoff := time.Now().AddDate(0, 0, -int(staleDays))
	deleted := 0
	names := make([]string, 0, len(candidates))

	tryDelete := func(dep baseten.DeploymentDetail) {
		if dep.Status != baseten.DeploymentStatusInactive && !baseten.IsTerminalFailure(dep.Status) {
			return
		}
		createdAt, err := time.Parse(time.RFC3339, dep.CreatedAt)
		if err != nil {
			logger.Error(err, "Failed to parse deployment created_at", "deploymentID", dep.ID, "createdAt", dep.CreatedAt)
			return
		}
		if createdAt.After(cutoff) {
			return
		}
		if err := r.BasetenClient.DeleteDeployment(ctx, modelID, dep.ID); err != nil {
			logger.Error(err, "Failed to delete stale orphan deployment", "deploymentID", dep.ID, "deploymentName", dep.Name)
			return
		}
		logger.Info("Deleted stale orphan deployment", "deploymentID", dep.ID, "deploymentName", dep.Name)
		deleted++
		names = append(names, dep.Name)
	}

	for _, dep := range nonPrefix {
		tryDelete(dep)
	}
	for _, dep := range prefixMatched {
		tryDelete(dep)
	}

	return deleted, names
}

// reconcileLifecycle handles the pre-reconcile lifecycle for a BasetenModel:
// deletion handling, paused short-circuit, and finalizer add. Deletion is
// always allowed to proceed regardless of mode (so a paused or observe CR can
// be cleanly removed); reconcileDeletion is mode-aware and only calls
// DeleteModel in Reconcile mode with deletionPolicy: Delete.
// Returns handled=true when reconciliation should stop and let the next watch
// event drive things; handled=false means the CR is in steady state and normal
// reconciliation can continue.
func (r *BasetenModelReconciler) reconcileLifecycle(ctx context.Context, model *modelsv1alpha1.BasetenModel) (bool, ctrl.Result, error) {
	if !model.DeletionTimestamp.IsZero() {
		result, err := r.reconcileDeletion(ctx, model)
		return true, result, err
	}
	if effectiveMode(model) == modelsv1alpha1.ModePause {
		r.reconcilePaused(ctx, model)
		return true, ctrl.Result{}, nil
	}
	if !controllerutil.AddFinalizer(model, modelsv1alpha1.FinalizerName) {
		return false, ctrl.Result{}, nil
	}
	if err := r.Update(ctx, model); err != nil && !errors.IsConflict(err) {
		return true, ctrl.Result{}, err
	}
	return true, ctrl.Result{}, nil
}

// reconcileDeletion handles the CR's termination when DeletionTimestamp is set.
// DeleteModel is only called for CRs that are simultaneously in Reconcile mode
// AND have deletionPolicy: Delete; every other combination (Pause, Observe, or
// Reconcile + Retain) just releases the finalizer so k8s can GC the CR without
// mutating Baseten. This matters when a CR's mode is flipped mid-flight (e.g.,
// Reconcile → Observe to decommission a secondary region): the prior Reconcile
// state should not cause DeleteModel to fire on the eventual delete.
// On Reconcile + Delete, the operator calls DeleteModel against the cached
// status.modelID; on success the finalizer is released, on non-404 error
// reconcile requeues 30s and retries forever (the lingering Terminating CR is
// the signal that something needs attention).
func (r *BasetenModelReconciler) reconcileDeletion(ctx context.Context, model *modelsv1alpha1.BasetenModel) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	if !controllerutil.ContainsFinalizer(model, modelsv1alpha1.FinalizerName) {
		return ctrl.Result{}, nil
	}

	mode := effectiveMode(model)
	policy := model.Spec.DeletionPolicy
	if policy == "" {
		policy = modelsv1alpha1.DeletionPolicyRetain
	}

	// The CR holds the sibling-visible reservation even if the mode or policy changes mid-push.
	modelID := model.Status.ModelID
	if (r.BasetenProfile == mlProfile || (modelID == "" && deletesModel(model))) && pushInFlight(model) {
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	// Only Reconcile + (Delete | DeleteWithGuardrails) actually mutates Baseten.
	if !deletesModel(model) {
		logger.Info("Releasing finalizer (no Baseten mutation)",
			"model", model.Name, "mode", mode, "deletionPolicy", policy)
		return r.releaseFinalizer(ctx, model)
	}

	if modelID == "" {
		if r.BasetenProfile == mlProfile && (model.Status.ModelIDResolvedTime != nil || model.Status.TrussPushStatus != "") {
			// The first push may have committed without reporting its ID.
			id, err := r.BasetenClient.FindModelIDByName(ctx, model.Spec.ModelName, model.Spec.Team)
			if err != nil || id != "" {
				return r.blockOwnership(ctx, model, "no pinned model ID after push or prior binding; cannot confirm deletion")
			}
		}
		if r.BasetenProfile == mlProfile && policy == modelsv1alpha1.DeletionPolicyDeleteWithGuardrails {
			// Keep the stronger policy visible until any pinned deleter has finished.
			if _, err := r.checkSiblings(ctx, model, ""); err != nil {
				return r.blockOwnership(ctx, model, err.Error())
			}
		}
		logger.Info("Releasing finalizer (deletionPolicy Delete but status.modelID empty)", "model", model.Name)
		return r.releaseFinalizer(ctx, model)
	}
	if r.BasetenProfile == mlProfile {
		gone, err := r.verifyBinding(ctx, model)
		if err != nil {
			return r.blockOwnership(ctx, model, err.Error())
		}
		if gone {
			return r.releaseFinalizer(ctx, model)
		}
		guarded, err := r.checkSiblings(ctx, model, modelID)
		if err != nil {
			return r.blockOwnership(ctx, model, err.Error())
		}
		if guarded {
			policy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
		}
	}

	// Guardrails: refuse to delete a model with any environment still serving.
	if policy == modelsv1alpha1.DeletionPolicyDeleteWithGuardrails {
		blockers, envs, err := r.checkDeleteGuardrails(ctx, modelID)
		if err != nil {
			logger.Error(err, "Failed to evaluate delete guardrails", "modelID", modelID)
			msg := fmt.Sprintf("deletion blocked: failed to list environments for model %s: %v", modelID, err)
			if model.Status.DeploymentStatus != statusDeleteBlocked {
				r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelDeleteBlocked, "%s", msg)
			}
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: statusDeleteBlocked,
				message:          msg,
				modelID:          modelID,
			})
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		if len(blockers) > 0 {
			r.pushOwnFloorWhileDeleteBlocked(ctx, model, modelID, envs)
			msg := fmt.Sprintf("deletion blocked: %s must be scaled to min_replicas: 0 and idle before model can be deleted", strings.Join(blockers, ", "))
			if model.Status.DeploymentStatus != statusDeleteBlocked {
				r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelDeleteBlocked, "%s", msg)
			}
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: statusDeleteBlocked,
				message:          msg,
				modelID:          modelID,
			})
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}

	r.logUpdateStatus(ctx, model, statusUpdate{
		deploymentStatus: statusDeleting,
		message:          fmt.Sprintf("deleting Baseten model %s", modelID),
		modelID:          modelID,
	})

	if err := r.BasetenClient.DeleteModel(ctx, modelID); err != nil {
		if baseten.IsNotFoundError(err) {
			logger.Info("Baseten model already deleted (404), releasing finalizer", "modelID", modelID)
			r.Recorder.Eventf(model, corev1.EventTypeNormal, EventModelDeleted, "Baseten model %s already deleted (404)", modelID)
			return r.releaseFinalizer(ctx, model)
		}
		logger.Error(err, "Failed to delete Baseten model", "modelID", modelID)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelDeleteFailed, "Failed to delete Baseten model %s: %v", modelID, err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: statusDeleteFailed,
			message:          fmt.Sprintf("failed to delete Baseten model %s: %v", modelID, err),
			modelID:          modelID,
		})
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	logger.Info("Deleted Baseten model, releasing finalizer", "modelID", modelID)
	r.Recorder.Eventf(model, corev1.EventTypeNormal, EventModelDeleted, "Deleted Baseten model %s", modelID)
	return r.releaseFinalizer(ctx, model)
}

// checkDeleteGuardrails inspects every environment under the model and returns
// a sorted list of human-readable "name (min=N, active=M)" entries for any
// environment that is not fully idle. An environment is considered serving if
// its env-level autoscaling MinReplica > 0, any of its current/candidate
// deployments has ActiveReplicaCount > 0, or an enabled autoscaling schedule
// sets MinReplica above 0 (window not checked; adds ", schedule S min=K").
// Undecodable schedules also block (fail safe; adds ", schedules unreadable").
// Returns an empty slice when the model is safe to delete, plus the listed
// environments.
//
// A 404 on ListEnvironments means the upstream model is already gone (e.g.,
// deleted out-of-band). Treat as "no envs blocking" so the deletion path can
// fall through to DeleteModel, which handles 404 idempotently. All other
// errors (5xx, network failures, etc.) are surfaced and block deletion.
func (r *BasetenModelReconciler) checkDeleteGuardrails(ctx context.Context, modelID string) ([]string, []baseten.Environment, error) {
	envs, err := r.BasetenClient.ListEnvironments(ctx, modelID)
	if err != nil {
		if baseten.IsNotFoundError(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	var blockers []string
	for _, env := range envs {
		minReplica := int32(0)
		if env.AutoscalingSettings != nil {
			minReplica = env.AutoscalingSettings.MinReplica
		}
		activeReplica := int32(0)
		if env.CurrentDeployment != nil && env.CurrentDeployment.ActiveReplicaCount > activeReplica {
			activeReplica = env.CurrentDeployment.ActiveReplicaCount
		}
		if env.CandidateDeployment != nil && env.CandidateDeployment.ActiveReplicaCount > activeReplica {
			activeReplica = env.CandidateDeployment.ActiveReplicaCount
		}
		schedules := ""
		if env.AutoscalingSchedules != nil {
			for _, s := range env.AutoscalingSchedules.Schedules {
				if s.Enabled && s.AutoscalingSettings.MinReplica > 0 {
					schedules += fmt.Sprintf(", schedule %s min=%d", s.Name, s.AutoscalingSettings.MinReplica)
				}
			}
		}
		if env.ScheduleDecodeErr != nil {
			schedules += ", schedules unreadable"
		}
		if minReplica > 0 || activeReplica > 0 || schedules != "" {
			blockers = append(blockers, fmt.Sprintf("%s (min=%d, active=%d%s)", env.Name, minReplica, activeReplica, schedules))
		}
	}
	sort.Strings(blockers)
	return blockers, envs, nil
}

func (r *BasetenModelReconciler) pushOwnFloorWhileDeleteBlocked(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string, envs []baseten.Environment) {
	floor := loweredFloorForOwnEnv(model, envs)
	if floor == nil {
		return
	}
	envName := model.Spec.Environment.Name
	if err := r.BasetenClient.UpdateEnvironmentSettings(ctx, modelID, envName, &modelsv1alpha1.AutoscalingConfig{MinReplicas: floor}, nil); err != nil {
		log.FromContext(ctx).Error(err, "Failed to push the spec floor while deletion is blocked", "environment", envName)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventAutoscalingUpdateFailed, "Failed to update autoscaling for %s: %v", envName, err)
		return
	}
	r.Recorder.Eventf(model, corev1.EventTypeNormal, EventAutoscalingUpdated, "updating autoscaling: min_replica -> %d while deletion is blocked", *floor)
}

func loweredFloorForOwnEnv(model *modelsv1alpha1.BasetenModel, envs []baseten.Environment) *int32 {
	want := model.Spec.Environment.Autoscaling
	if want == nil || want.MinReplicas == nil {
		return nil
	}
	for _, env := range envs {
		if env.Name == model.Spec.Environment.Name && env.AutoscalingSettings != nil && env.AutoscalingSettings.MinReplica > *want.MinReplicas {
			return want.MinReplicas
		}
	}
	return nil
}

// releaseFinalizer removes the operator's finalizer and persists the change.
// Swallows NotFound errors that arise when controller-runtime fires a second
// reconcile after the CR has already been GC'd by a prior reconcile's
// finalizer-clear — the cleanup goal is achieved either way.
func (r *BasetenModelReconciler) releaseFinalizer(ctx context.Context, model *modelsv1alpha1.BasetenModel) (ctrl.Result, error) {
	controllerutil.RemoveFinalizer(model, modelsv1alpha1.FinalizerName)
	r.resetWait(model)
	return ctrl.Result{}, client.IgnoreNotFound(r.Update(ctx, model))
}

func (r *BasetenModelReconciler) reconcilePaused(ctx context.Context, model *modelsv1alpha1.BasetenModel) {
	logger := log.FromContext(ctx)
	logger.Info("Reconciliation paused", "name", model.Name)

	msg := "reconciliation paused"
	if model.Status.Message != "" && !strings.HasPrefix(model.Status.Message, "reconciliation paused") {
		msg = fmt.Sprintf("reconciliation paused | last status: %s", model.Status.Message)
	} else if model.Status.Message != "" {
		msg = model.Status.Message
	}

	if model.Status.DeploymentStatus != statusPaused {
		r.Recorder.Eventf(model, corev1.EventTypeNormal, EventReconciliationPaused, "Reconciliation paused for %s", model.Spec.ModelName)
	}

	r.logUpdateStatus(ctx, model, statusUpdate{
		deploymentStatus: statusPaused,
		message:          msg,
	})
}

// effectiveMode returns the operative mode for a CR. spec.paused: true is
// honored as Pause for back-compat, regardless of spec.mode. Empty mode
// defaults to Reconcile.
func effectiveMode(model *modelsv1alpha1.BasetenModel) modelsv1alpha1.ReconcileMode {
	if model.Spec.Paused { //nolint:staticcheck // back-compat for the deprecated field
		return modelsv1alpha1.ModePause
	}
	if model.Spec.Mode == "" {
		return modelsv1alpha1.ModeReconcile
	}
	return model.Spec.Mode
}

// reconcileObserve runs a read-only reconcile cycle. It refreshes status from
// Baseten state and surfaces drift, but never mutates anything in Baseten:
// no creates, promotions, updates, deletes, retries, or truss pushes. Used by
// secondary regions in a multi-region setup so they keep an up-to-date view
// without dual-writing alongside the primary region.
func (r *BasetenModelReconciler) reconcileObserve(ctx context.Context, model *modelsv1alpha1.BasetenModel) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Observing BasetenModel (read-only)", "name", model.Name)

	// Resolve modelID (cached if available; otherwise lookup by name). Never creates.
	modelID := model.Status.ModelID
	if modelID == "" {
		var err error
		modelID, err = r.BasetenClient.FindModelIDByName(ctx, model.Spec.ModelName, model.Spec.Team)
		if err != nil {
			logger.Error(err, "Failed to lookup model")
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusFailed,
				message:          fmt.Sprintf("failed to lookup model %q: %v", model.Spec.ModelName, err),
			})
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}
	if modelID == "" {
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("model %q not found in Baseten; observe mode does not create", model.Spec.ModelName),
		})
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// Compute expected source deployment name without any API or push calls.
	sourceDeploymentName, err := r.expectedSourceDeploymentName(ctx, model)
	if err != nil {
		logger.Error(err, "Failed to compute expected source deployment name")
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("failed to compute expected source deployment name: %v", err),
			modelID:          modelID,
		})
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	envName := model.Spec.Environment.Name

	// Fetch environment. Never creates.
	env, err := r.BasetenClient.GetEnvironment(ctx, modelID, envName)
	if err != nil {
		if baseten.IsNotFoundError(err) {
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusFailed,
				message:          fmt.Sprintf("environment %q does not exist; observe mode does not create", envName),
				modelID:          modelID,
			})
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		logger.Error(err, "Failed to get environment")
		if r.BasetenProfile == mlProfile {
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusFailed,
				message:          fmt.Sprintf("cannot observe environment %q: %v", envName, err),
				modelID:          modelID,
			})
		}
		return ctrl.Result{}, err
	}

	// Compose status from observed environment state.
	su := r.composeObserveStatus(model, env, sourceDeploymentName, modelID)
	if r.BasetenProfile == mlProfile && env.CandidateDeployment == nil &&
		(su.deploymentStatus == baseten.DeploymentStatusActive || su.deploymentStatus == baseten.DeploymentStatusScaledToZero) {
		su.sourceDeploymentName = sourceDeploymentName
	}
	if r.BasetenProfile == mlProfile && env.CandidateDeployment != nil {
		su.clearCandidate = false
		su.candidateDeploymentID = env.CandidateDeployment.ID
		su.candidateDeploymentName = env.CandidateDeployment.Name
		if su.deploymentStatus == baseten.DeploymentStatusActive || su.deploymentStatus == baseten.DeploymentStatusScaledToZero {
			su.deploymentStatus = statusPromoting
			su.message = promotionMessage(env.CurrentDeployment, env.CandidateDeployment)
		}
	}
	if err := r.updateStatus(ctx, model, su); err != nil {
		logger.Error(err, "Failed to update status")
		return ctrl.Result{}, err
	}

	if cur := env.CurrentDeployment; cur != nil && baseten.DeploymentNameMatchesPrefix(cur.Name, sourceDeploymentName) &&
		(su.deploymentStatus == baseten.DeploymentStatusActive || su.deploymentStatus == baseten.DeploymentStatusScaledToZero) {
		r.resetWait(model)
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
	}
	return ctrl.Result{RequeueAfter: r.waitInterval(model, su.message)}, nil
}

// expectedSourceDeploymentName returns the deployment name this CR's spec
// declares, without any API or push calls. For sourceDeploymentName workflow
// the spec value is returned as-is. For trussConfig workflow the name is
// derived from the same hash function used by the Reconcile path so the
// observer matches what the primary would produce.
func (r *BasetenModelReconciler) expectedSourceDeploymentName(ctx context.Context, model *modelsv1alpha1.BasetenModel) (string, error) {
	if model.Spec.SourceDeploymentName != "" {
		return model.Spec.SourceDeploymentName, nil
	}
	if model.Spec.TrussConfig == nil {
		return "", fmt.Errorf("neither sourceDeploymentName nor trussConfig set")
	}
	setupScript, err := r.readSetupScript(ctx, model.Spec.TrussConfig, model.Namespace)
	if err != nil {
		return "", err
	}
	hash := truss.HashTrussConfig(model.Spec.TrussConfig, setupScript)
	return truss.DeploymentName(hash, model.Spec.TrussConfig.BaseImage.Image), nil
}

// currentServesSource reports whether current is the promotion of source. "p-1.3" matches
// both "p-1.3" and "p-1" (Baseten copies are "<name>.<N>"), so after a spec change a live
// name that also matches the last promoted source belongs to that source, and while our own
// promotion of source is the candidate, the live name is the old copy.
func currentServesSource(model *modelsv1alpha1.BasetenModel, env *baseten.Environment, source string) bool {
	current, cand := env.CurrentDeployment, env.CandidateDeployment
	if current == nil || !baseten.DeploymentNameMatchesPrefix(current.Name, source) {
		return false
	}
	if cand != nil && cand.ID != current.ID && cand.ID == model.Status.CandidateDeploymentID &&
		baseten.DeploymentNameMatchesPrefix(cand.Name, source) {
		return false
	}
	last := model.Status.SourceDeploymentName
	return last == source || !baseten.DeploymentNameMatchesPrefix(current.Name, last)
}

// composeObserveStatus builds a statusUpdate that reflects observed Baseten
// state. ML observers must use the writer's rollback tie-break on every poll.
func (r *BasetenModelReconciler) composeObserveStatus(model *modelsv1alpha1.BasetenModel, env *baseten.Environment, sourceDeploymentName, modelID string) statusUpdate {
	envName := model.Spec.Environment.Name

	// Current deployment matches spec source: steady state (possibly with drift).
	matches := env.CurrentDeployment != nil && baseten.DeploymentNameMatchesPrefix(env.CurrentDeployment.Name, sourceDeploymentName)
	if r.BasetenProfile == mlProfile {
		matches = currentServesSource(model, env, sourceDeploymentName)
	}
	if matches {
		msg := steadyStateMessage(env.CurrentDeployment, envName, env.AutoscalingSettings)
		msg += observeDriftSuffix(model, env)
		if baseten.IsTerminalFailure(env.CurrentDeployment.Status) {
			msg += "; awaiting reconciliation"
		}
		return statusUpdate{
			deploymentStatus:     env.CurrentDeployment.Status,
			message:              msg,
			modelID:              modelID,
			activeDeploymentName: env.CurrentDeployment.Name,
			replicaCount:         env.CurrentDeployment.ActiveReplicaCount,
			clearCandidate:       true,
		}
	}

	// Candidate matches spec source: promotion in progress.
	if env.CandidateDeployment != nil && baseten.DeploymentNameMatchesPrefix(env.CandidateDeployment.Name, sourceDeploymentName) {
		su := statusUpdate{
			deploymentStatus:        env.CandidateDeployment.Status,
			message:                 promotionMessage(env.CurrentDeployment, env.CandidateDeployment),
			modelID:                 modelID,
			candidateDeploymentName: env.CandidateDeployment.Name,
			replicaCount:            env.CandidateDeployment.ActiveReplicaCount,
		}
		if env.CurrentDeployment != nil {
			su.activeDeploymentName = env.CurrentDeployment.Name
		}
		return su
	}

	// Neither current nor candidate matches: spec source not yet promoted.
	var msg string
	if env.CurrentDeployment != nil {
		msg = fmt.Sprintf("active: %s (%d replicas) | spec source: %s (not yet promoted; awaiting reconciliation)",
			env.CurrentDeployment.Name, env.CurrentDeployment.ActiveReplicaCount, sourceDeploymentName)
	} else {
		msg = fmt.Sprintf("no active deployment | spec source: %s (not yet promoted; awaiting reconciliation)", sourceDeploymentName)
	}
	su := statusUpdate{
		deploymentStatus: statusPending,
		message:          msg,
		modelID:          modelID,
	}
	if env.CurrentDeployment != nil {
		su.activeDeploymentName = env.CurrentDeployment.Name
		su.replicaCount = env.CurrentDeployment.ActiveReplicaCount
	}
	return su
}

// observeDriftSuffix returns the drift phrase to append to a steady-state
// status message when spec settings diverge from observed environment
// settings. Returns "" when there is no drift.
func observeDriftSuffix(model *modelsv1alpha1.BasetenModel, env *baseten.Environment) string {
	_, autoscalingChanges := baselineAutoscalingDrift(model, env)
	_, promotionChanges := baseten.HasPromotionSettingsDrift(model.Spec.Environment.PromotionSettings, env.PromotionSettings)
	_, scheduleChanges := baseten.HasScheduleDrift(model.Spec.Environment.AutoscalingSchedule, env.AutoscalingSchedules)
	if model.Spec.Environment.AutoscalingSchedule != nil && env.ScheduleDecodeErr != nil {
		scheduleChanges = []string{"autoscaling schedules unreadable"}
	}
	changes := append([]string{}, autoscalingChanges...)
	changes = append(changes, promotionChanges...)
	changes = append(changes, scheduleChanges...)
	if len(changes) == 0 {
		return ""
	}
	return fmt.Sprintf(" | drift: %s; awaiting reconciliation", strings.Join(changes, ", "))
}

// baselineAutoscalingDrift skips baseline comparison while a spec-managed schedule window is applied so the
// operator never fights a schedule, in case the API reports applied settings as the baseline.
func baselineAutoscalingDrift(model *modelsv1alpha1.BasetenModel, env *baseten.Environment) (bool, []string) {
	if model.Spec.Environment.AutoscalingSchedule != nil && baseten.ScheduleActive(env) {
		return false, nil
	}
	return baseten.HasAutoscalingDrift(model.Spec.Environment.Autoscaling, env.AutoscalingSettings)
}

// promotionInProgress reports a live candidate in the environment. Baseten rejects autoscaling
// updates until that promotion finishes.
func promotionInProgress(env *baseten.Environment) bool {
	return env.CandidateDeployment != nil && !baseten.IsTerminalFailure(env.CandidateDeployment.Status)
}

// autoscalingWaitSuffix returns the phrase to append to a status message while baseline
// autoscaling drift is held back for an in-progress promotion. Returns "" otherwise.
func autoscalingWaitSuffix(model *modelsv1alpha1.BasetenModel, env *baseten.Environment) string {
	drift, changes := baselineAutoscalingDrift(model, env)
	if !drift || !promotionInProgress(env) {
		return ""
	}
	return fmt.Sprintf(" | autoscaling update waiting for promotion to finish: %s", strings.Join(changes, ", "))
}

// steadyStateStatus keeps the model out of Ready until a held autoscaling update has been sent.
func steadyStateStatus(status, autoscalingWait string) string {
	if autoscalingWait != "" {
		return statusPromoting
	}
	return status
}

// handleCandidateFailure handles a candidate deployment in terminal failure state.
// For retryable failures (FAILED, DEPLOY_FAILED, BUILD_FAILED), it attempts retry via the Baseten API.
// For non-retryable failures (BUILD_STOPPED), it reports the error directly.
func (r *BasetenModelReconciler) handleCandidateFailure(
	ctx context.Context,
	model *modelsv1alpha1.BasetenModel,
	modelID string,
	env *baseten.Environment,
	su statusUpdate,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	candidate := env.CandidateDeployment

	if baseten.IsRetryableFailure(candidate.Status) {
		candidateID := candidate.ID
		if candidateID == "" {
			candidateID = model.Status.CandidateDeploymentID
		}
		if r.BasetenProfile == mlProfile {
			// Retry can exit on backoff or a declined API call. Revoke readiness first.
			su.candidateDeploymentID = candidateID
			su.message = candidateFailedMessage(env.CurrentDeployment, candidate)
			if err := r.updateStatus(ctx, model, su); err != nil {
				return ctrl.Result{}, err
			}
		}
		if candidateID != "" {
			if result, shouldReturn := r.tryRetryDeployment(ctx, model, modelID, candidateID, candidate.Name, candidate.Status); shouldReturn {
				return *result, nil
			}
		}
		// Past deadline — terminal error
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventPromotionFailed, "Candidate deployment %s failed with status %s (retries exhausted)", candidate.Name, candidate.Status)
		r.logUpdateStatus(ctx, model, su)
		return ctrl.Result{}, reconcile.TerminalError(fmt.Errorf("candidate deployment %s failed with status %s (retries exhausted after %s)", candidate.Name, candidate.Status, deploymentRetryDeadline))
	}

	// Non-retryable terminal failure (BUILD_STOPPED)
	su.deploymentStatus = candidate.Status
	su.message = candidateFailedMessage(env.CurrentDeployment, candidate)
	logger.Info("Candidate deployment in terminal failure state", "status", candidate.Status)
	r.Recorder.Eventf(model, corev1.EventTypeWarning, EventPromotionFailed, "Candidate deployment %s failed with status %s", candidate.Name, candidate.Status)
	r.logUpdateStatus(ctx, model, su)
	return ctrl.Result{}, fmt.Errorf("candidate deployment %s failed with status %s", candidate.Name, candidate.Status)
}

// tryRetryDeployment attempts to retry a failed deployment via the Baseten retry API.
// Uses exponential backoff (2m base, doubling, capped at 30m) with 0-50% jitter.
// Returns (result, true) if the caller should return the result (retry scheduled or in progress).
// Returns (nil, false) if retries are exhausted (past 2h deadline) — caller should handle as permanent failure.
func (r *BasetenModelReconciler) tryRetryDeployment(
	ctx context.Context,
	model *modelsv1alpha1.BasetenModel,
	modelID, deploymentID, deploymentName, failedStatus string,
) (*ctrl.Result, bool) {
	logger := log.FromContext(ctx)

	// Set firstDeploymentFailureTime on first detection
	firstFailure := model.Status.FirstDeploymentFailureTime
	if firstFailure == nil {
		now := metav1.Now()
		firstFailure = &now
		model.Status.FirstDeploymentFailureTime = firstFailure
		if err := r.Status().Update(ctx, model); err != nil {
			logger.Error(err, "Failed to set firstDeploymentFailureTime")
		}
	}

	// Check 2h deadline
	if time.Since(firstFailure.Time) > deploymentRetryDeadline {
		logger.Info("Deployment retry deadline exceeded", "deploymentName", deploymentName, "firstFailure", firstFailure.Time)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventDeploymentRetryExhausted,
			"Deployment %s has been failing for over %s, giving up retries", deploymentName, deploymentRetryDeadline)
		return nil, false
	}

	// Check backoff: skip retry if nextRetryTime hasn't elapsed
	if model.Status.NextRetryTime != nil && time.Now().Before(model.Status.NextRetryTime.Time) {
		remaining := time.Until(model.Status.NextRetryTime.Time)
		logger.Info("Retry backoff not elapsed, waiting", "deploymentName", deploymentName,
			"nextRetryTime", model.Status.NextRetryTime.Time, "remaining", remaining,
			"retryCount", model.Status.DeploymentRetryCount)
		result := ctrl.Result{RequeueAfter: remaining}
		return &result, true
	}

	// Concurrency guard: re-check deployment status before retrying.
	// Another CR managing the same model may have already retried this deployment.
	currentStatus := failedStatus
	_, freshStatus, err := r.BasetenClient.FindDeploymentIDByName(ctx, modelID, deploymentName)
	if err != nil {
		logger.Error(err, "Failed to re-check deployment status before retry", "deploymentName", deploymentName)
		// Proceed with the status we have — the retry API is idempotent
	} else if freshStatus != "" {
		currentStatus = freshStatus
	}
	if !baseten.IsRetryableFailure(currentStatus) {
		logger.Info("Deployment no longer in retryable state, skipping retry",
			"deploymentName", deploymentName, "currentStatus", currentStatus)
		result := ctrl.Result{RequeueAfter: 30 * time.Second}
		return &result, true
	}

	// Call retry API
	retryResp, err := r.BasetenClient.RetryDeployment(ctx, modelID, deploymentID)
	if err != nil {
		logger.Error(err, "Failed to call retry API", "deploymentID", deploymentID)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventDeploymentRetryFailed,
			"Failed to retry deployment %s: %v", deploymentName, err)
		r.scheduleNextRetry(ctx, model)
		result := ctrl.Result{RequeueAfter: 30 * time.Second}
		return &result, true
	}

	if !retryResp.Retried {
		logger.Info("Retry API declined", "deploymentName", deploymentName, "reason", retryResp.Reason)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventDeploymentRetryFailed,
			"Retry declined for deployment %s: %s", deploymentName, retryResp.Reason)
		r.scheduleNextRetry(ctx, model)
		result := ctrl.Result{RequeueAfter: 30 * time.Second}
		return &result, true
	}

	logger.Info("Deployment retry initiated", "deploymentName", deploymentName, "deploymentID", deploymentID,
		"retryCount", model.Status.DeploymentRetryCount+1)
	r.Recorder.Eventf(model, corev1.EventTypeNormal, EventDeploymentRetried,
		"Retried deployment %s (was %s, attempt %d)", deploymentName, failedStatus, model.Status.DeploymentRetryCount+1)

	r.scheduleNextRetry(ctx, model)

	r.logUpdateStatus(ctx, model, statusUpdate{
		deploymentStatus: baseten.DeploymentStatusBuilding,
		message:          fmt.Sprintf("retrying deployment %s (was %s, attempt %d)", deploymentName, failedStatus, model.Status.DeploymentRetryCount),
		modelID:          modelID,
	})

	result := ctrl.Result{RequeueAfter: 30 * time.Second}
	return &result, true
}

// scheduleNextRetry increments the retry count and computes the next retry time
// using exponential backoff (2m base, doubling, capped at 30m) with 0-50% jitter.
func (r *BasetenModelReconciler) scheduleNextRetry(ctx context.Context, model *modelsv1alpha1.BasetenModel) {
	model.Status.DeploymentRetryCount++
	backoff := retryBackoff(model.Status.DeploymentRetryCount)
	nextRetry := metav1.NewTime(time.Now().Add(backoff))
	model.Status.NextRetryTime = &nextRetry
	if err := r.Status().Update(ctx, model); err != nil {
		log.FromContext(ctx).Error(err, "Failed to update retry status")
	}
}

// retryBackoff computes the backoff duration for a given retry count.
// Formula: min(2m * 2^(count-1), 30m) + 0-50% jitter
func retryBackoff(retryCount int32) time.Duration {
	base := retryBaseInterval
	for i := int32(1); i < retryCount; i++ {
		base *= 2
		if base > retryMaxInterval {
			base = retryMaxInterval
			break
		}
	}
	jitter := time.Duration(float64(base) * retryJitterFraction * rand.Float64())
	return base + jitter
}

func (r *BasetenModelReconciler) resolveModelID(ctx context.Context, model *modelsv1alpha1.BasetenModel) (string, *ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Use cached model ID from status if available (persisted in API server across reconciles)
	if model.Status.ModelID != "" {
		logger.V(1).Info("Using cached model ID", "modelID", model.Status.ModelID)
		return model.Status.ModelID, nil, nil
	}

	modelID, err := r.BasetenClient.FindModelIDByName(ctx, model.Spec.ModelName, model.Spec.Team)
	if err != nil {
		logger.Error(err, "Failed to lookup model in Baseten")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelNotFound, "Failed to lookup model %q: %v", model.Spec.ModelName, err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("Failed to lookup model '%s': %v", model.Spec.ModelName, err),
		})
		return "", &ctrl.Result{}, err
	}

	if r.BasetenProfile == mlProfile {
		if _, err := r.checkSiblings(ctx, model, modelID); err != nil {
			if err == errSiblingPush {
				return "", &ctrl.Result{RequeueAfter: 10 * time.Second}, r.updateStatus(ctx, model, statusUpdate{
					deploymentStatus: statusPending, message: err.Error(),
				})
			}
			result, updateErr := r.blockOwnership(ctx, model, err.Error())
			return "", &result, updateErr
		}
	}
	if modelID == "" {
		// Delete and DeleteWithGuardrails claim sole ownership of the model
		// lifecycle, so the operator must not auto-create the model via truss push
		// once it has previously existed. status.ModelIDResolvedTime != nil means
		// we've resolved this model before, so a current "not found" is a regression
		// (deleted externally, e.g. by a sibling cluster sharing the same Baseten
		// account) rather than a first-create. First-create (timestamp nil) is
		// allowed regardless of policy. User recovers by recreating the model in
		// Baseten (we re-resolve by name on the next reconcile) or relaxes the policy
		// to Retain.
		if (model.Spec.DeletionPolicy == modelsv1alpha1.DeletionPolicyDelete ||
			model.Spec.DeletionPolicy == modelsv1alpha1.DeletionPolicyDeleteWithGuardrails) &&
			model.Status.ModelIDResolvedTime != nil {
			msg := fmt.Sprintf("Baseten model %q missing; deletionPolicy: %s blocks recreation",
				model.Spec.ModelName, model.Spec.DeletionPolicy)
			logger.Info(msg)
			r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelNotFound,
				"%s. Recreate the model in Baseten or set deletionPolicy: Retain to recover.", msg)
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusFailed,
				message:          msg,
			})
			return "", &ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
		}
		// trussConfig workflow: model will be created by truss push
		if model.Spec.TrussConfig != nil {
			logger.Info("Model not found, will be created by truss push", "modelName", model.Spec.ModelName)
			return "", nil, nil
		}
		// sourceDeploymentName workflow: model must already exist
		msg := fmt.Sprintf("model '%s' not found", model.Spec.ModelName)
		logger.Info(msg)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelNotFound, "Model %q not found", model.Spec.ModelName)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          msg,
		})
		return "", &ctrl.Result{}, fmt.Errorf("model '%s' not found", model.Spec.ModelName)
	}

	logger.Info("Resolved model ID from API", "modelID", modelID)
	return modelID, nil, nil
}

func (r *BasetenModelReconciler) resolveSourceDeployment(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string) (string, *ctrl.Result, error) {
	if model.Spec.TrussConfig != nil {
		return r.reconcileTrussDeployment(ctx, model, modelID)
	}
	return model.Spec.SourceDeploymentName, nil, nil
}

func (r *BasetenModelReconciler) reconcileTrussDeployment(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string) (string, *ctrl.Result, error) {
	logger := log.FromContext(ctx)
	tc := model.Spec.TrussConfig

	// Use cached active deployment name from previous reconcile (env not yet available at Step 1.5)
	ap := ""
	if model.Status.ActiveDeploymentName != "" {
		ap = fmt.Sprintf("active: %s | ", model.Status.ActiveDeploymentName)
	}

	// Read setup script from ConfigMap if referenced
	setupScript, err := r.readSetupScript(ctx, tc, model.Namespace)
	if err != nil {
		logger.Error(err, "Failed to read setup script")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventSetupScriptNotFound, "%v", err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("%struss push failed: %v", ap, err),
			modelID:          modelID,
		})
		return "", &ctrl.Result{}, err
	}

	// Compute hash and deployment name
	configHash := truss.HashTrussConfig(tc, setupScript)
	deploymentName := truss.DeploymentName(configHash, tc.BaseImage.Image)

	// Only check for existing deployment if we have a modelID.
	// When modelID is empty (model doesn't exist yet), skip straight to push logic —
	// the truss-go SDK will create both the model and deployment.
	if modelID != "" {
		// Fast path: if hash unchanged and push was previously completed, trust the cache.
		// The downstream environment/promotion checks (Steps 3-5) will catch any issues
		// if the deployment was deleted from Baseten.
		if model.Status.TrussConfigHash == configHash && model.Status.TrussPushStatus == statusTrussPushDone {
			logger.V(1).Info("TrussConfig unchanged, using cached deployment", "deploymentName", model.Status.SourceDeploymentName)
			return model.Status.SourceDeploymentName, nil, nil
		}

		// Hash changed or first reconcile — verify deployment exists in Baseten
		existingID, _, err := r.BasetenClient.FindDeploymentIDByName(ctx, modelID, deploymentName)
		if err != nil {
			logger.Error(err, "Failed to check for existing deployment")
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: statusPending,
				message:          fmt.Sprintf("%sunable to check deployment %s: %v", ap, deploymentName, err),
				modelID:          modelID,
			})
			// Propagate the error so the top-level Reconcile can invalidate a stale
			// cached model ID on 404. Baseten's list-deployments endpoint 404s when
			// the model ID itself is no longer valid (model recreated / migrated),
			// which should trigger a re-resolution by name rather than infinitely
			// retrying against a dead ID.
			return "", &ctrl.Result{}, err
		}

		if existingID != "" {
			logger.Info("Deployment exists in Baseten", "deploymentName", deploymentName)
			if model.Status.TrussPushStatus == statusTrussPushing {
				r.Recorder.Eventf(model, corev1.EventTypeNormal, EventTrussPushCompleted, "Deployment '%s' created successfully via truss push", deploymentName)
			}
			model.Status.TrussConfigHash = configHash
			model.Status.SourceDeploymentName = deploymentName
			model.Status.TrussPushStatus = statusTrussPushDone
			clearPushFailure(&model.Status)
			if err := r.Status().Update(ctx, model); err != nil {
				logger.Error(err, "Failed to update status after finding existing deployment")
			}
			return deploymentName, nil, nil
		}
	}

	// Deployment doesn't exist — need to create it.
	// If already creating (async push in flight), wait unless the push is stale.
	if model.Status.TrussPushStatus == statusTrussPushing && model.Status.SourceDeploymentName == deploymentName {
		// Check if the push has been running too long (goroutine likely died)
		if model.Status.TrussPushTime != nil && time.Since(model.Status.TrussPushTime.Time) > trussPushStaleTimeout {
			elapsed := time.Since(model.Status.TrussPushTime.Time)
			logger.Info("Stale truss push detected, clearing state to retry",
				"deploymentName", deploymentName,
				"lastPushTime", model.Status.TrussPushTime.Time,
				"elapsed", elapsed)
			r.Recorder.Eventf(model, corev1.EventTypeWarning, EventTrussPushFailed, "Truss push for '%s' timed out after %s, retrying", deploymentName, elapsed.Truncate(time.Second))
			model.Status.TrussPushStatus = ""
			model.Status.TrussPushTime = nil
			if err := r.Status().Update(ctx, model); err != nil {
				logger.Error(err, "Failed to clear stale push status")
			}
			// Fall through to launch a new push below
		} else {
			logger.Info("Deployment creation in progress, waiting", "deploymentName", deploymentName)
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusDeploying,
				message:          fmt.Sprintf("%struss push in progress for %s", ap, deploymentName),
				modelID:          modelID,
			})
			result := ctrl.Result{RequeueAfter: 10 * time.Second}
			return "", &result, nil
		}
	}

	// Back off after a failed push. Without this, the failure's status write
	// triggers an immediate reconcile and a fast-failing push (e.g. auth) hot-loops.
	if model.Status.TrussPushStatus == statusTrussPushFailed {
		next := model.Status.TrussPushNextRetryTime
		switch {
		case model.Status.SourceDeploymentName != deploymentName:
			// Config changed since the failure: push the new config now.
			clearPushFailure(&model.Status)
		case next != nil && time.Now().Before(next.Time):
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusFailed,
				message: fmt.Sprintf("%struss push failed for %s (attempt %d): %s; next retry at %s", ap, deploymentName,
					model.Status.TrussPushFailureCount, model.Status.TrussPushLastError, next.UTC().Format(time.RFC3339)),
				modelID: modelID,
			})
			result := ctrl.Result{RequeueAfter: time.Until(next.Time)}
			return "", &result, nil
		}
	}

	// Generate config.yaml
	configYAML, err := truss.GenerateConfigYAML(tc, model.Spec.ModelName)
	if err != nil {
		logger.Error(err, "Failed to generate truss config")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventTrussPushFailed, "Failed to prepare truss push for '%s': %v", deploymentName, err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("%struss push failed for %s: %v", ap, deploymentName, err),
			modelID:          modelID,
		})
		return "", &ctrl.Result{}, err
	}

	pushEnvironment := r.pushEnvironment(ctx, model, modelID)

	// Try to acquire push semaphore — if full, requeue instead of spawning unbounded goroutines
	if r.PushSemaphore != nil {
		select {
		case r.PushSemaphore <- struct{}{}:
			// Acquired — will be released in asyncPush
		default:
			logger.Info("Push semaphore full, requeuing", "deploymentName", deploymentName)
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: statusPending,
				message:          fmt.Sprintf("%swaiting for push capacity for %s", ap, deploymentName),
				modelID:          modelID,
			})
			result := ctrl.Result{RequeueAfter: 10 * time.Second}
			return "", &result, nil
		}
	}

	// Reserve the push and pin a known model ID atomically. A conflicting
	// write (including a changed mode or deletion) must stop the push.
	now := metav1.Now()
	model.Status.TrussConfigHash = configHash
	model.Status.TrussPushStatus = statusTrussPushing
	model.Status.TrussPushTime = &now
	if err := r.updateStatus(ctx, model, statusUpdate{
		deploymentStatus:     baseten.DeploymentStatusDeploying,
		message:              fmt.Sprintf("%struss push started for %s", ap, deploymentName),
		modelID:              modelID,
		sourceDeploymentName: deploymentName,
		pushStarted:          true,
	}); err != nil {
		if r.PushSemaphore != nil {
			<-r.PushSemaphore
		}
		return "", &ctrl.Result{}, err
	}

	// Launch push in background goroutine — does NOT block the reconcile loop
	if modelID == "" {
		r.Recorder.Eventf(model, corev1.EventTypeNormal, EventTrussPushStarted, "Creating model '%s' and deployment '%s' via truss push", model.Spec.ModelName, deploymentName)
	} else {
		r.Recorder.Eventf(model, corev1.EventTypeNormal, EventTrussPushStarted, "Creating deployment '%s' via truss push", deploymentName)
	}
	go r.asyncPush(model, configYAML, []byte(setupScript), pushEnvironment)
	result := ctrl.Result{RequeueAfter: 10 * time.Second}
	return "", &result, nil
}

// pushEnvironment returns the environment a truss push should deploy straight into,
// or "" for a standalone push that Step 5 promotes later. Baseten builds a standalone
// deployment in its default region and only copies it into the environment's region on
// promotion, so pushing into the environment avoids that detour. A push into an
// environment that does not exist yet fails, and the environment is only created after
// the first push (Step 2), so that case keeps the standalone path.
func (r *BasetenModelReconciler) pushEnvironment(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID string) string {
	// A name-based push into an environment can promote before we check the returned ID.
	// Stage ML builds standalone. The next reconcile verifies the pin before promotion.
	if modelID == "" || r.BasetenProfile == mlProfile {
		return ""
	}
	envName := model.Spec.Environment.Name
	if _, err := r.BasetenClient.GetEnvironment(ctx, modelID, envName); err != nil {
		log.FromContext(ctx).Info("Environment not available for truss push, pushing standalone deployment", "environment", envName, "reason", err.Error())
		return ""
	}
	return envName
}

// asyncPush runs truss push in the background and writes result back to CR status.
func (r *BasetenModelReconciler) asyncPush(model *modelsv1alpha1.BasetenModel, configYAML, setupScript []byte, environment string) {
	if r.PushSemaphore != nil {
		defer func() { <-r.PushSemaphore }()
	}

	deadline := time.Now().Add(trussPushStaleTimeout)
	if r.BasetenProfile == mlProfile {
		// A slow reservation write consumes push time. Leave room for the callback
		// before a sibling can reclaim this reservation.
		deadline = model.Status.TrussPushTime.Add(trussPushStaleTimeout - pushResultTimeout)
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		r.updatePushStatus(model, nil, err)
		return
	}

	result, err := r.TrussPusher.PushFromConfig(ctx, configYAML, setupScript, model.Spec.ModelName, model.Spec.Team, model.Status.SourceDeploymentName, environment)
	r.updatePushStatus(model, result, err)
}

func (r *BasetenModelReconciler) updatePushStatus(started *modelsv1alpha1.BasetenModel, result *truss.PushResult, pushErr error) {
	deadline := time.Now().Add(pushResultTimeout)
	if r.BasetenProfile == mlProfile && started.Status.TrussPushTime != nil {
		if expiry := started.Status.TrussPushTime.Add(trussPushStaleTimeout); expiry.Before(deadline) {
			deadline = expiry
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	logger := log.FromContext(ctx).WithValues("model", started.Name, "deploymentName", started.Status.SourceDeploymentName)
	var model *modelsv1alpha1.BasetenModel
	var backoff time.Duration
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		model = &modelsv1alpha1.BasetenModel{}
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(started), model); err != nil {
			return err
		}
		// A CR name can be reused and an earlier attempt can finish late.
		if model.UID != started.UID || model.Spec.ModelName != started.Spec.ModelName || model.Spec.Team != started.Spec.Team ||
			model.Status.TrussPushStatus != statusTrussPushing || model.Status.SourceDeploymentName != started.Status.SourceDeploymentName ||
			!model.Status.TrussPushTime.Equal(started.Status.TrussPushTime) {
			return fmt.Errorf("push no longer belongs to this resource or attempt")
		}
		if pushErr == nil && r.BasetenProfile == mlProfile &&
			(result.ModelID == "" || (model.Status.ModelID != "" && result.ModelID != model.Status.ModelID)) {
			pushErr = fmt.Errorf("truss returned unexpected model ID %q for %q", result.ModelID, model.Spec.ModelName)
		}
		model.Status.TrussPushTime = nil
		if pushErr != nil {
			model.Status.TrussPushStatus = statusTrussPushFailed
			model.Status.TrussPushFailureCount++
			backoff = retryBackoff(model.Status.TrussPushFailureCount)
			next := metav1.NewTime(time.Now().Add(backoff))
			model.Status.TrussPushNextRetryTime = &next
			model.Status.TrussPushLastError = truncateString(pushErr.Error(), maxPushErrorLen)
		} else {
			model.Status.TrussPushStatus = statusTrussPushDone
			clearPushFailure(&model.Status)
			if result.ModelID != "" {
				model.Status.ModelID = result.ModelID
				now := metav1.Now()
				model.Status.ModelIDResolvedTime = &now
			}
		}
		return r.Status().Update(ctx, model)
	})
	if err != nil {
		logger.Error(err, "Failed to update push status")
	} else if pushErr != nil {
		logger.Error(pushErr, "Create deployment failed")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventTrussPushFailed, "Truss push for '%s' failed (attempt %d), retrying in %s: %v",
			started.Status.SourceDeploymentName, model.Status.TrussPushFailureCount, backoff.Truncate(time.Second), pushErr)
	} else {
		logger.Info("Deployment created successfully", "deploymentID", result.DeploymentID, "modelID", result.ModelID)
	}
}

func clearPushFailure(s *modelsv1alpha1.BasetenModelStatus) {
	s.TrussPushFailureCount = 0
	s.TrussPushNextRetryTime = nil
	s.TrussPushLastError = ""
}

func truncateString(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// readSetupScript reads the setup script from a ConfigMap or inline spec.
func (r *BasetenModelReconciler) readSetupScript(ctx context.Context, tc *modelsv1alpha1.TrussConfig, namespace string) (string, error) {
	if tc.SetupScript != nil && tc.SetupScript.ConfigMapRef != nil {
		ref := tc.SetupScript.ConfigMapRef
		cm := &corev1.ConfigMap{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Name: ref.Name, Namespace: namespace}, cm); err != nil {
			return "", fmt.Errorf("ConfigMap '%s' not found: %w", ref.Name, err)
		}
		script, ok := cm.Data[ref.Key]
		if !ok {
			return "", fmt.Errorf("key '%s' not found in ConfigMap '%s'", ref.Key, ref.Name)
		}
		return script, nil
	}
	if tc.SetupScript != nil && tc.SetupScript.Inline != nil {
		return *tc.SetupScript.Inline, nil
	}
	return "", nil
}

func (r *BasetenModelReconciler) reconcileEnvironment(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID, envName string) (*baseten.Environment, *ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Reconciling environment", "environment", envName)

	env, err := r.BasetenClient.GetEnvironment(ctx, modelID, envName)
	if err != nil {
		if baseten.IsNotFoundError(err) {
			logger.Info("Creating environment with settings", "environment", envName)

			if err := r.BasetenClient.CreateEnvironment(ctx, modelID, &model.Spec.Environment); err != nil {
				logger.Error(err, "Failed to create environment")
				r.Recorder.Eventf(model, corev1.EventTypeWarning, EventEnvironmentCreateFailed, "Failed to create environment %s: %v", envName, err)
				r.logUpdateStatus(ctx, model, statusUpdate{
					deploymentStatus: baseten.DeploymentStatusFailed,
					message:          fmt.Sprintf("Failed to create environment '%s': %v", envName, err),
					modelID:          modelID,
				})
				return nil, &ctrl.Result{}, err
			}

			logger.Info("Environment created successfully", "environment", envName)
			r.Recorder.Eventf(model, corev1.EventTypeNormal, EventEnvironmentCreated, "Created environment %s with autoscaling settings", envName)
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: statusPending,
				message:          fmt.Sprintf("Created environment %s", envName),
				modelID:          modelID,
			})
			result := ctrl.Result{RequeueAfter: 10 * time.Second}
			return nil, &result, nil
		}

		logger.Error(err, "Failed to get environment")
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("Failed to get environment '%s': %v", envName, err),
			modelID:          modelID,
		})
		return nil, &ctrl.Result{}, err
	}

	if model.Spec.Environment.AutoscalingSchedule != nil && env.ScheduleDecodeErr != nil {
		err := env.ScheduleDecodeErr
		logger.Error(err, "Failed to read autoscaling schedules")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventAutoscalingScheduleUpdateFailed, "Failed to read autoscaling schedules for %s: %v", envName, err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("failed to read autoscaling schedules for %s: %v", envName, err),
			modelID:          modelID,
		})
		return nil, &ctrl.Result{}, err
	}

	autoscalingDrift, autoscalingChanges := baselineAutoscalingDrift(model, env)
	promotionDrift, promotionChanges := baseten.HasPromotionSettingsDrift(model.Spec.Environment.PromotionSettings, env.PromotionSettings)
	scheduleDrift, scheduleChanges := baseten.HasScheduleDrift(model.Spec.Environment.AutoscalingSchedule, env.AutoscalingSchedules)

	if autoscalingDrift && promotionInProgress(env) {
		logger.Info("Promotion in progress, holding autoscaling update until it finishes",
			"environment", envName,
			"changes", autoscalingChanges)
		autoscalingDrift, autoscalingChanges = false, nil
	}

	if autoscalingDrift || promotionDrift || scheduleDrift {
		allChanges := append(autoscalingChanges, promotionChanges...)
		allChanges = append(allChanges, scheduleChanges...)
		logger.Info("Environment settings drift detected, updating",
			"environment", envName,
			"changes", allChanges)

		activeMsg := ""
		if env.CurrentDeployment != nil {
			activeMsg = steadyStateMessage(env.CurrentDeployment, envName, env.AutoscalingSettings) + " | "
		}

		// Only pass configs that have drift (nil = skip in PATCH)
		var autoscalingConfig *modelsv1alpha1.AutoscalingConfig
		if autoscalingDrift {
			autoscalingConfig = model.Spec.Environment.Autoscaling
		}
		var promotionConfig *modelsv1alpha1.PromotionSettingsConfig
		if promotionDrift {
			promotionConfig = model.Spec.Environment.PromotionSettings
		}

		if autoscalingDrift || promotionDrift {
			if err := r.BasetenClient.UpdateEnvironmentSettings(ctx, modelID, envName, autoscalingConfig, promotionConfig); err != nil {
				logger.Error(err, "Failed to update environment settings")
				if autoscalingDrift {
					r.Recorder.Eventf(model, corev1.EventTypeWarning, EventAutoscalingUpdateFailed, "Failed to update autoscaling for %s: %v", envName, err)
				}
				if promotionDrift {
					r.Recorder.Eventf(model, corev1.EventTypeWarning, EventPromotionSettingsUpdateFailed, "Failed to update promotion settings for %s: %v", envName, err)
				}
				if baseten.IsRollingDeployInProgressError(err) {
					if env.CandidateDeployment != nil {
						// Only a failed candidate gets this far, and it still needs the retry handling in Reconcile.
						return env, nil, nil
					}
					r.logUpdateStatus(ctx, model, statusUpdate{
						deploymentStatus: statusPromoting,
						message:          fmt.Sprintf("%sautoscaling update for %s waiting for the rolling deploy to finish: %v", activeMsg, envName, err),
						modelID:          modelID,
					})
					result := ctrl.Result{RequeueAfter: 30 * time.Second}
					return nil, &result, nil
				}
				if baseten.IsPermanentClientError(err) {
					r.logUpdateStatus(ctx, model, statusUpdate{
						deploymentStatus: baseten.DeploymentStatusFailed,
						message:          fmt.Sprintf("Baseten rejected the settings update for %s; fix the spec: %v", envName, err),
						modelID:          modelID,
					})
					return nil, &ctrl.Result{}, reconcile.TerminalError(err)
				}
				r.logUpdateStatus(ctx, model, statusUpdate{
					deploymentStatus: baseten.DeploymentStatusFailed,
					message:          fmt.Sprintf("%sfailed to update settings for %s: %v", activeMsg, envName, err),
					modelID:          modelID,
				})
				return nil, &ctrl.Result{}, err
			}
		}
		if scheduleDrift {
			if err := r.BasetenClient.UpdateAutoscalingSchedules(ctx, modelID, envName, model.Spec.Environment.AutoscalingSchedule, env.AutoscalingSchedules); err != nil {
				logger.Error(err, "Failed to update autoscaling schedules")
				r.Recorder.Eventf(model, corev1.EventTypeWarning, EventAutoscalingScheduleUpdateFailed, "Failed to update autoscaling schedules for %s: %v", envName, err)
				r.logUpdateStatus(ctx, model, statusUpdate{
					deploymentStatus: baseten.DeploymentStatusFailed,
					message:          fmt.Sprintf("%sfailed to update autoscaling schedules for %s: %v", activeMsg, envName, err),
					modelID:          modelID,
				})
				return nil, &ctrl.Result{}, err
			}
		}

		logger.Info("Environment settings updated successfully", "environment", envName)

		// Emit specific events for each type of drift
		if autoscalingDrift {
			driftMsg := fmt.Sprintf("updating autoscaling: %s", autoscalingChanges[0])
			if len(autoscalingChanges) > 1 {
				driftMsg = fmt.Sprintf("updating autoscaling: %d changes", len(autoscalingChanges))
			}
			r.Recorder.Event(model, corev1.EventTypeNormal, EventAutoscalingUpdated, driftMsg)
		}
		if promotionDrift {
			driftMsg := fmt.Sprintf("updating promotion settings: %s", promotionChanges[0])
			if len(promotionChanges) > 1 {
				driftMsg = fmt.Sprintf("updating promotion settings: %d changes", len(promotionChanges))
			}
			r.Recorder.Event(model, corev1.EventTypeNormal, EventPromotionSettingsUpdated, driftMsg)
		}
		if scheduleDrift {
			driftMsg := fmt.Sprintf("updating autoscaling schedules: %s", scheduleChanges[0])
			if len(scheduleChanges) > 1 {
				driftMsg = fmt.Sprintf("updating autoscaling schedules: %d changes", len(scheduleChanges))
			}
			r.Recorder.Event(model, corev1.EventTypeNormal, EventAutoscalingScheduleUpdated, driftMsg)
		}

		statusMsg := fmt.Sprintf("updating settings: %d changes", len(allChanges))
		if len(allChanges) == 1 {
			statusMsg = fmt.Sprintf("updating settings: %s", allChanges[0])
		}
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: statusPending,
			message:          fmt.Sprintf("%s%s", activeMsg, statusMsg),
			modelID:          modelID,
		})
		result := ctrl.Result{RequeueAfter: 10 * time.Second}
		return nil, &result, nil
	}

	return env, nil, nil
}

func (r *BasetenModelReconciler) validateSourceDeployment(ctx context.Context, model *modelsv1alpha1.BasetenModel, modelID, sourceDeploymentName string, activeDep *baseten.Deployment) (string, *ctrl.Result, error) {
	logger := log.FromContext(ctx)
	ap := activePrefix(activeDep)

	// Get source deployment ID and status by name (created by CI/CD via truss push, or by operator via trussConfig)
	sourceDeploymentID, sourceDeploymentStatus, err := r.BasetenClient.FindDeploymentIDByName(ctx, modelID, sourceDeploymentName)
	if err != nil {
		logger.Error(err, "Failed to lookup source deployment")
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventSourceDeploymentNotFound, "Failed to lookup source deployment %q: %v", sourceDeploymentName, err)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("%sunable to promote: source deployment %s not found", ap, sourceDeploymentName),
			modelID:          modelID,
		})
		return "", &ctrl.Result{}, err
	}

	if sourceDeploymentID == "" {
		logger.Info("Source deployment not found", "sourceDeploymentName", sourceDeploymentName)
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventSourceDeploymentNotFound, "Source deployment %q not found for model %q", sourceDeploymentName, model.Spec.ModelName)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusFailed,
			message:          fmt.Sprintf("%sunable to promote: source deployment %s not found", ap, sourceDeploymentName),
			modelID:          modelID,
		})
		return "", &ctrl.Result{}, fmt.Errorf("source deployment '%s' not found for model '%s'", sourceDeploymentName, model.Spec.ModelName)
	}

	logger.Info("Found source deployment in Baseten", "sourceDeploymentID", sourceDeploymentID, "sourceDeploymentName", sourceDeploymentName, "status", sourceDeploymentStatus)

	pollToken := sourceDeploymentName + "|" + sourceDeploymentStatus
	switch sourceDeploymentStatus {
	case baseten.DeploymentStatusFailed, baseten.DeploymentStatusDeployFailed, baseten.DeploymentStatusBuildFailed:
		logger.Info("Source deployment failed", "sourceDeploymentName", sourceDeploymentName, "status", sourceDeploymentStatus)
		if result, shouldReturn := r.tryRetryDeployment(ctx, model, modelID, sourceDeploymentID, sourceDeploymentName, sourceDeploymentStatus); shouldReturn {
			return "", result, nil
		}
		// Retries exhausted — terminal error
		r.Recorder.Eventf(model, corev1.EventTypeWarning, EventSourceDeploymentFailed, "Source deployment %q is in %s state (retries exhausted)", sourceDeploymentName, sourceDeploymentStatus)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: sourceDeploymentStatus,
			message:          fmt.Sprintf("%sunable to promote: source deployment %s is %s (retries exhausted after %s)", ap, sourceDeploymentName, sourceDeploymentStatus, deploymentRetryDeadline),
			modelID:          modelID,
		})
		return "", &ctrl.Result{}, reconcile.TerminalError(fmt.Errorf("source deployment '%s' is %s (retries exhausted after %s)", sourceDeploymentName, sourceDeploymentStatus, deploymentRetryDeadline))

	case baseten.DeploymentStatusInactive:
		logger.Info("Activating source deployment", "sourceDeploymentID", sourceDeploymentID, "currentStatus", sourceDeploymentStatus)
		if err := r.BasetenClient.ActivateDeployment(ctx, modelID, sourceDeploymentID); err != nil {
			logger.Error(err, "Failed to activate source deployment")
			r.logUpdateStatus(ctx, model, statusUpdate{
				deploymentStatus: baseten.DeploymentStatusFailed,
				message:          fmt.Sprintf("%sunable to promote: failed to activate source deployment %s: %v", ap, sourceDeploymentName, err),
				modelID:          modelID,
			})
			result := ctrl.Result{RequeueAfter: 30 * time.Second}
			return "", &result, nil
		}
		logger.Info("Source deployment activation initiated", "sourceDeploymentID", sourceDeploymentID)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: baseten.DeploymentStatusActivating,
			message:          fmt.Sprintf("%swaiting to promote: source deployment %s is ACTIVATING", ap, sourceDeploymentName),
			modelID:          modelID,
		})
		result := ctrl.Result{RequeueAfter: 30 * time.Second}
		return "", &result, nil

	case baseten.DeploymentStatusScaledToZero:
		logger.Info("Source deployment is SCALED_TO_ZERO, proceeding with promotion")

	case baseten.DeploymentStatusDeploying, baseten.DeploymentStatusBuilding, baseten.DeploymentStatusWakingUp, baseten.DeploymentStatusActivating, baseten.DeploymentStatusUpdating:
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: sourceDeploymentStatus,
			message:          fmt.Sprintf("%swaiting to promote: source deployment %s is %s", ap, sourceDeploymentName, sourceDeploymentStatus),
			modelID:          modelID,
		})
		logger.Info("Source deployment not ready for promotion yet", "status", sourceDeploymentStatus)
		result := ctrl.Result{RequeueAfter: r.waitInterval(model, pollToken)}
		return "", &result, nil

	case baseten.DeploymentStatusActive:
		logger.Info("Source deployment is ACTIVE, proceeding with promotion")

	default:
		logger.Info("Source deployment has unknown status, waiting", "status", sourceDeploymentStatus)
		r.logUpdateStatus(ctx, model, statusUpdate{
			deploymentStatus: sourceDeploymentStatus,
			message:          fmt.Sprintf("%swaiting to promote: source deployment %s has status %s", ap, sourceDeploymentName, sourceDeploymentStatus),
			modelID:          modelID,
		})
		result := ctrl.Result{RequeueAfter: r.waitInterval(model, pollToken)}
		return "", &result, nil
	}

	return sourceDeploymentID, nil, nil
}

// waitInterval returns 30s for a new token, then doubles per unchanged poll up
// to 5m, plus up to 20% jitter. State is in memory only.
func (r *BasetenModelReconciler) waitInterval(model *modelsv1alpha1.BasetenModel, token string) time.Duration {
	key := client.ObjectKeyFromObject(model)
	v, _ := r.pollState.Load(key)
	st, _ := v.(pollState)
	if st.token != token {
		r.pollState.Store(key, pollState{token: token, wait: 30 * time.Second})
		return 30 * time.Second
	}
	st.wait = min(2*st.wait, 5*time.Minute)
	r.pollState.Store(key, st)
	return st.wait + time.Duration(float64(st.wait)*0.2*rand.Float64())
}

func (r *BasetenModelReconciler) resetWait(model *modelsv1alpha1.BasetenModel) {
	r.pollState.Delete(client.ObjectKeyFromObject(model))
}

// activePrefix returns "active: {name} ({replicas} replicas) | " when there's
// an active deployment, or "" when there isn't. Used to consistently prefix
// all promotion-phase messages with the current live deployment info.
func activePrefix(active *baseten.Deployment) string {
	if active == nil {
		return ""
	}
	return fmt.Sprintf("active: %s (%d replicas) | ", active.Name, active.ActiveReplicaCount)
}

func promotionMessage(active, candidate *baseten.Deployment) string {
	return fmt.Sprintf("%spromoting: %s (%s, %d replicas)",
		activePrefix(active),
		candidate.Name, candidate.Status, candidate.ActiveReplicaCount)
}

func candidateFailedMessage(active, candidate *baseten.Deployment) string {
	return fmt.Sprintf("%scandidate %s failed: %s",
		activePrefix(active),
		candidate.Name, candidate.Status)
}

func steadyStateMessage(dep *baseten.Deployment, envName string, autoscaling *baseten.AutoscalingSettings) string {
	msg := fmt.Sprintf("active: %s (%d replicas", dep.Name, dep.ActiveReplicaCount)
	if autoscaling != nil {
		msg += fmt.Sprintf(", min:%d max:%d", autoscaling.MinReplica, autoscaling.MaxReplica)
	}
	if dep.Status != baseten.DeploymentStatusActive {
		msg += fmt.Sprintf(", %s", dep.Status)
	}
	msg += fmt.Sprintf(") in %s environment", envName)
	return msg
}

func isProgressingStatus(status string) bool {
	switch status {
	case statusPromoting, statusPromotingDeployment, statusPending, statusDeleting,
		baseten.DeploymentStatusActivating,
		baseten.DeploymentStatusBuilding,
		baseten.DeploymentStatusDeploying,
		baseten.DeploymentStatusWakingUp,
		baseten.DeploymentStatusUpdating,
		baseten.DeploymentStatusLoadingModel:
		return true
	}
	return false
}

// invalidateModelID clears the cached model ID when an API call returns a not-found error,
// so the next reconcile re-resolves it from the model name. status.ModelIDResolvedTime
// is intentionally preserved so the deletionPolicy Delete guard can distinguish
// "first create" (timestamp nil) from "model previously existed and is now missing".
// Returns true if the model ID was invalidated (caller should requeue).
func (r *BasetenModelReconciler) invalidateModelID(ctx context.Context, model *modelsv1alpha1.BasetenModel, err error) bool {
	if r.BasetenProfile == mlProfile || !baseten.IsNotFoundError(err) || model.Status.ModelID == "" {
		return false
	}
	// A 404 from a deployment or environment call does not prove the model is gone:
	// keep the ID (and let the error back off) while the name still resolves to it.
	if id, lerr := r.BasetenClient.FindModelIDByName(ctx, model.Spec.ModelName, model.Spec.Team); lerr != nil || id == model.Status.ModelID {
		return false
	}
	logger := log.FromContext(ctx)
	logger.Info("Invalidating cached model ID", "modelID", model.Status.ModelID)
	r.Recorder.Eventf(model, corev1.EventTypeWarning, EventModelNotFound, "Invalidating cached model ID %s, will re-resolve", model.Status.ModelID)
	model.Status.ModelID = ""
	if updateErr := r.Status().Update(ctx, model); updateErr != nil {
		logger.Error(updateErr, "Failed to invalidate model ID in status")
	}
	return true
}

func (r *BasetenModelReconciler) logUpdateStatus(ctx context.Context, model *modelsv1alpha1.BasetenModel, s statusUpdate) {
	if err := r.updateStatus(ctx, model, s); err != nil {
		log.FromContext(ctx).Error(err, "Failed to update status")
	}
}

func (r *BasetenModelReconciler) updateStatus(ctx context.Context, model *modelsv1alpha1.BasetenModel, s statusUpdate) error {
	// Snapshot fields that determine whether an update is needed.
	// modelIDResolvedTimeSet is included so a nil → non-nil transition (e.g.,
	// when an upgraded operator first reconciles a pre-existing CR whose
	// modelID is already cached) triggers an API server write. Without this,
	// the timestamp would never persist for existing CRs and the recreation
	// guard for Delete / DeleteWithGuardrails policies would silently stay disabled.
	prev := statusSnapshot{
		deploymentStatus:        model.Status.DeploymentStatus,
		message:                 model.Status.Message,
		activeReplicaCount:      model.Status.ActiveReplicaCount,
		modelID:                 model.Status.ModelID,
		modelIDResolvedTimeSet:  model.Status.ModelIDResolvedTime != nil,
		sourceDeploymentID:      model.Status.SourceDeploymentID,
		sourceDeploymentName:    model.Status.SourceDeploymentName,
		activeDeploymentName:    model.Status.ActiveDeploymentName,
		candidateDeploymentID:   model.Status.CandidateDeploymentID,
		candidateDeploymentName: model.Status.CandidateDeploymentName,
	}

	model.Status.DeploymentStatus = s.deploymentStatus
	model.Status.Message = s.message
	model.Status.ActiveReplicaCount = s.replicaCount

	if s.modelID != "" {
		model.Status.ModelID = s.modelID
		now := metav1.Now()
		model.Status.ModelIDResolvedTime = &now
	}
	if s.sourceDeploymentID != "" {
		model.Status.SourceDeploymentID = s.sourceDeploymentID
	}
	if s.sourceDeploymentName != "" {
		model.Status.SourceDeploymentName = s.sourceDeploymentName
	}

	if s.activeDeploymentName != "" {
		model.Status.ActiveDeploymentName = s.activeDeploymentName
	}
	if s.clearCandidate {
		model.Status.CandidateDeploymentID = ""
		model.Status.CandidateDeploymentName = ""
	} else {
		if s.candidateDeploymentID != "" {
			model.Status.CandidateDeploymentID = s.candidateDeploymentID
		}
		if s.candidateDeploymentName != "" {
			model.Status.CandidateDeploymentName = s.candidateDeploymentName
		}
	}

	// Auto-clear deployment retry tracking on healthy status
	if s.deploymentStatus == baseten.DeploymentStatusActive || s.deploymentStatus == baseten.DeploymentStatusScaledToZero {
		model.Status.FirstDeploymentFailureTime = nil
		model.Status.DeploymentRetryCount = 0
		model.Status.NextRetryTime = nil
	} else if s.firstDeploymentFailureTime != nil {
		model.Status.FirstDeploymentFailureTime = s.firstDeploymentFailureTime
	}

	previousConditions := slices.Clone(model.Status.Conditions)
	readyStatus := metav1.ConditionFalse
	if s.deploymentStatus == baseten.DeploymentStatusActive || s.deploymentStatus == baseten.DeploymentStatusScaledToZero {
		readyStatus = metav1.ConditionTrue
	}
	setCondition(&model.Status.Conditions, metav1.Condition{
		Type:               conditionReady,
		Status:             readyStatus,
		ObservedGeneration: model.Generation,
		Reason:             s.deploymentStatus,
		Message:            s.message,
	})

	progressingStatus := metav1.ConditionFalse
	if isProgressingStatus(s.deploymentStatus) {
		progressingStatus = metav1.ConditionTrue
	}
	setCondition(&model.Status.Conditions, metav1.Condition{
		Type:               conditionProgressing,
		Status:             progressingStatus,
		ObservedGeneration: model.Generation,
		Reason:             s.deploymentStatus,
		Message:            s.message,
	})

	// Skip the API call if nothing meaningful changed (avoids triggering a watch event → extra reconcile)
	curr := statusSnapshot{
		deploymentStatus:        model.Status.DeploymentStatus,
		message:                 model.Status.Message,
		activeReplicaCount:      model.Status.ActiveReplicaCount,
		modelID:                 model.Status.ModelID,
		modelIDResolvedTimeSet:  model.Status.ModelIDResolvedTime != nil,
		sourceDeploymentID:      model.Status.SourceDeploymentID,
		sourceDeploymentName:    model.Status.SourceDeploymentName,
		activeDeploymentName:    model.Status.ActiveDeploymentName,
		candidateDeploymentID:   model.Status.CandidateDeploymentID,
		candidateDeploymentName: model.Status.CandidateDeploymentName,
	}
	if !s.pushStarted && curr == prev && slices.Equal(previousConditions, model.Status.Conditions) {
		return nil
	}

	return r.Status().Update(ctx, model)
}

type statusSnapshot struct {
	deploymentStatus        string
	message                 string
	activeReplicaCount      int32
	modelID                 string
	modelIDResolvedTimeSet  bool
	sourceDeploymentID      string
	sourceDeploymentName    string
	activeDeploymentName    string
	candidateDeploymentID   string
	candidateDeploymentName string
}

func setCondition(conditions *[]metav1.Condition, condition metav1.Condition) {
	for i, c := range *conditions {
		if c.Type == condition.Type {
			// Only update LastTransitionTime when the status actually changes (K8s convention)
			if c.Status == condition.Status {
				condition.LastTransitionTime = c.LastTransitionTime
			} else {
				condition.LastTransitionTime = metav1.Now()
			}
			(*conditions)[i] = condition
			return
		}
	}
	condition.LastTransitionTime = metav1.Now()
	*conditions = append(*conditions, condition)
}

func (r *BasetenModelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.BasetenProfile != "" && r.BasetenProfile != mlProfile {
		return fmt.Errorf("unknown Baseten profile %q", r.BasetenProfile)
	}
	maxConcurrent := r.MaxConcurrentReconciles
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&modelsv1alpha1.BasetenModel{}).
		Named("basetenmodel").
		WithOptions(controller.Options{MaxConcurrentReconciles: maxConcurrent, ReconciliationTimeout: reconcileTimeout}).
		Complete(r)
}
