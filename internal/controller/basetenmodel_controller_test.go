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
	"strings"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	corev1 "k8s.io/api/core/v1"

	modelsv1alpha1 "github.com/abridgeai/baseten-operator/api/v1alpha1"
	"github.com/abridgeai/baseten-operator/internal/baseten"
	"github.com/abridgeai/baseten-operator/internal/truss"
)

func ptr[T any](v T) *T {
	return &v
}

func getCondition(conditions []metav1.Condition, condType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == condType {
			return &conditions[i]
		}
	}
	return nil
}

func testAutoscalingSettings() *baseten.AutoscalingSettings {
	return &baseten.AutoscalingSettings{
		MinReplica:        0,
		MaxReplica:        5,
		ConcurrencyTarget: 10,
	}
}

var _ = Describe("BasetenModel Controller", func() {
	Context("When reconciling a resource", func() {
		const resourceName = "test-resource"

		ctx := context.Background()

		typeNamespacedName := types.NamespacedName{
			Name:      resourceName,
			Namespace: "default",
		}
		basetenmodel := &modelsv1alpha1.BasetenModel{}

		BeforeEach(func() {
			By("creating the custom resource for the Kind BasetenModel")
			err := k8sClient.Get(ctx, typeNamespacedName, basetenmodel)
			if err != nil && errors.IsNotFound(err) {
				resource := &modelsv1alpha1.BasetenModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:      resourceName,
						Namespace: "default",
					},
					Spec: modelsv1alpha1.BasetenModelSpec{
						ModelName:            "test-model",
						SourceDeploymentName: "test-deployment-v1",
						Environment: modelsv1alpha1.EnvironmentConfig{
							Name: "dev",
							Autoscaling: &modelsv1alpha1.AutoscalingConfig{
								MinReplicas:       ptr(int32(0)),
								MaxReplicas:       ptr(int32(5)),
								ConcurrencyTarget: ptr(int32(10)),
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, resource)).To(Succeed())
			}
		})

		AfterEach(func() {
			resource := &modelsv1alpha1.BasetenModel{}
			err := k8sClient.Get(ctx, typeNamespacedName, resource)
			Expect(err).NotTo(HaveOccurred())

			By("Cleanup the specific resource instance BasetenModel")
			Expect(k8sClient.Delete(ctx, resource)).To(Succeed())
		})

		It("should successfully create the resource", func() {
			By("Verifying the created resource exists")
			found := &modelsv1alpha1.BasetenModel{}
			err := k8sClient.Get(ctx, typeNamespacedName, found)
			Expect(err).NotTo(HaveOccurred())

			By("Verifying the spec fields")
			Expect(found.Spec.ModelName).To(Equal("test-model"))
			Expect(found.Spec.SourceDeploymentName).To(Equal("test-deployment-v1"))
			Expect(found.Spec.Environment.Name).To(Equal("dev"))
			Expect(found.Spec.Environment.Autoscaling).NotTo(BeNil())
			Expect(*found.Spec.Environment.Autoscaling.MinReplicas).To(Equal(int32(0)))
			Expect(*found.Spec.Environment.Autoscaling.MaxReplicas).To(Equal(int32(5)))
			Expect(*found.Spec.Environment.Autoscaling.ConcurrencyTarget).To(Equal(int32(10)))
		})
	})

	Context("TrussResources admission validation", func() {
		ctx := context.Background()

		// Unstructured so an explicit `accelerator: ""` survives serialization
		// (the typed struct's omitempty would drop it before it reaches the API server).
		newTrussCR := func(name string, resources map[string]any) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "models.baseten.com/v1alpha1",
				"kind":       "BasetenModel",
				"metadata":   map[string]any{"name": name, "namespace": "default"},
				"spec": map[string]any{
					"modelName": "test-model",
					"trussConfig": map[string]any{
						"resources": resources,
						"baseImage": map[string]any{"image": "test:latest"},
					},
					"environment": map[string]any{"name": "dev"},
				},
			}}
		}

		DescribeTable("accepts valid resources",
			func(name string, resources map[string]any) {
				cr := newTrussCR(name, resources)
				Expect(k8sClient.Create(ctx, cr)).To(Succeed())
				Expect(k8sClient.Delete(ctx, cr)).To(Succeed())
			},
			Entry("GPU with accelerator", "res-gpu", map[string]any{"accelerator": "H100:1", "useGpu": true}),
			Entry("accelerator without useGpu", "res-gpu-no-flag", map[string]any{"accelerator": "L4"}),
			Entry("CPU with cpu and memory", "res-cpu", map[string]any{"cpu": "2", "memory": "4Gi", "useGpu": false}),
			Entry("CPU with cpu only", "res-cpu-only", map[string]any{"cpu": "1"}),
		)

		DescribeTable("rejects invalid resources",
			func(name string, resources map[string]any, wantMsg string) {
				err := k8sClient.Create(ctx, newTrussCR(name, resources))
				Expect(errors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
				Expect(err.Error()).To(ContainSubstring(wantMsg))
			},
			Entry("empty resources", "res-empty", map[string]any{}, "one of accelerator or cpu must be set"),
			Entry("memory only", "res-mem-only", map[string]any{"memory": "4Gi"}, "one of accelerator or cpu must be set"),
			Entry("useGpu without accelerator", "res-gpu-flag-only", map[string]any{"cpu": "2", "useGpu": true}, "useGpu requires accelerator"),
			Entry("empty accelerator", "res-empty-accel", map[string]any{"accelerator": ""}, "spec.trussConfig.resources.accelerator"),
			Entry("empty cpu", "res-empty-cpu", map[string]any{"cpu": ""}, "spec.trussConfig.resources.cpu"),
		)
	})

	Context("spec.team admission validation", func() {
		ctx := context.Background()

		newModel := func(name, team string) *modelsv1alpha1.BasetenModel {
			return &modelsv1alpha1.BasetenModel{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec: modelsv1alpha1.BasetenModelSpec{
					ModelName:            "test-model",
					Team:                 team,
					SourceDeploymentName: "dep-v1",
					Environment:          modelsv1alpha1.EnvironmentConfig{Name: "dev"},
				},
			}
		}

		It("allows setting team on a CR that had none", func() {
			m := newModel("team-set-later", "")
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			defer func() { _ = k8sClient.Delete(ctx, m) }()

			m.Spec.Team = "Evals"
			Expect(k8sClient.Update(ctx, m)).To(Succeed())
		})

		It("rejects changing or removing team once set", func() {
			m := newModel("team-immutable", "Evals")
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			defer func() { _ = k8sClient.Delete(ctx, m) }()

			changed := m.DeepCopy()
			changed.Spec.Team = "Other"
			err := k8sClient.Update(ctx, changed)
			Expect(errors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
			Expect(err.Error()).To(ContainSubstring("team is immutable once set"))

			removed := m.DeepCopy()
			removed.Spec.Team = ""
			err = k8sClient.Update(ctx, removed)
			Expect(errors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
			Expect(err.Error()).To(ContainSubstring("team is immutable once set"))
		})

		It("rejects changing modelName once created", func() {
			m := newModel("model-name-immutable", "")
			Expect(k8sClient.Create(ctx, m)).To(Succeed())
			defer func() { _ = k8sClient.Delete(ctx, m) }()

			unchanged := m.DeepCopy()
			unchanged.Spec.SourceDeploymentName = "dep-v2"
			Expect(k8sClient.Update(ctx, unchanged)).To(Succeed())

			changed := unchanged.DeepCopy()
			changed.Spec.ModelName = "other-model"
			err := k8sClient.Update(ctx, changed)
			Expect(errors.IsInvalid(err)).To(BeTrue(), "expected Invalid, got %v", err)
			Expect(err.Error()).To(ContainSubstring("modelName is immutable"))
		})
	})

	// Reconciliation tests using mock client
	Context("Reconciliation", func() {
		var (
			reconciler *BasetenModelReconciler
			mockClient *baseten.MockClient
			mockPusher *truss.MockPusher
			recorder   *record.FakeRecorder
			ctx        context.Context
		)

		const (
			testModelID      = "model-123"
			testDeploymentID = "deploy-456"
			testSourceDepID  = "src-456"
			testEnvName      = "dev"
			testModelName    = "test-model"
			testSourceDep    = "img-1.0-wgt-1.0-p-1.2"
		)

		// newTestModel returns a fixture with the operator's finalizer pre-attached so
		// that tests skip the finalizer-add early-return on first reconcile and exercise
		// real reconcile logic. The "Deletion handling" Describe block builds its own
		// fixtures (without this finalizer) when it needs to test the add path itself.
		newTestModel := func(name string) *modelsv1alpha1.BasetenModel {
			return &modelsv1alpha1.BasetenModel{
				ObjectMeta: metav1.ObjectMeta{
					Name:       name,
					Namespace:  "default",
					Finalizers: []string{modelsv1alpha1.FinalizerName},
				},
				Spec: modelsv1alpha1.BasetenModelSpec{
					ModelName:            testModelName,
					SourceDeploymentName: testSourceDep,
					Environment: modelsv1alpha1.EnvironmentConfig{
						Name: testEnvName,
						Autoscaling: &modelsv1alpha1.AutoscalingConfig{
							MinReplicas:       ptr(int32(0)),
							MaxReplicas:       ptr(int32(5)),
							ConcurrencyTarget: ptr(int32(10)),
						},
					},
				},
			}
		}

		BeforeEach(func() {
			ctx = context.Background()
			mockClient = &baseten.MockClient{}
			mockPusher = &truss.MockPusher{}
			recorder = record.NewFakeRecorder(20)
			reconciler = &BasetenModelReconciler{
				Client:        k8sClient,
				APIReader:     k8sClient,
				Scheme:        k8sClient.Scheme(),
				BasetenClient: mockClient,
				TrussPusher:   mockPusher,
				Recorder:      recorder,
			}
		})

		reconcileModel := func(model *modelsv1alpha1.BasetenModel) (ctrl.Result, error) {
			Expect(k8sClient.Create(ctx, model)).To(Succeed())
			return reconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: model.Name, Namespace: model.Namespace},
			})
		}

		reconcileByName := func(name string) (ctrl.Result, error) {
			return reconciler.Reconcile(ctx, ctrl.Request{
				NamespacedName: types.NamespacedName{Name: name, Namespace: "default"},
			})
		}

		cleanupModel := func(name string) {
			model := &modelsv1alpha1.BasetenModel{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, model); err == nil {
				_ = k8sClient.Delete(ctx, model)
			}
		}

		drainEvents := func() []string {
			var events []string
			for {
				select {
				case e := <-recorder.Events:
					events = append(events, e)
				default:
					return events
				}
			}
		}

		getModelStatus := func(name string) modelsv1alpha1.BasetenModelStatus {
			model := &modelsv1alpha1.BasetenModel{}
			Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, model)).To(Succeed())
			return model.Status
		}

		mockModelFound := func() {
			mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
				return testModelID, nil
			}
		}

		mockEnvWithSettings := func(current, candidate *baseten.Deployment) {
			mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
				return &baseten.Environment{
					Name:                testEnvName,
					CurrentDeployment:   current,
					CandidateDeployment: candidate,
					AutoscalingSettings: testAutoscalingSettings(),
				}, nil
			}
		}

		setupThroughStep2 := func() {
			mockModelFound()
			mockEnvWithSettings(nil, nil)
		}

		// expectWait checks one poll: exactly 30s for a new state, else in (base, 1.2*base].
		expectWait := func(name string, base time.Duration) {
			result, err := reconcileByName(name)
			Expect(err).NotTo(HaveOccurred())
			if base == 30*time.Second {
				Expect(result.RequeueAfter).To(Equal(base))
				return
			}
			Expect(result.RequeueAfter).To(BeNumerically(">", base))
			Expect(result.RequeueAfter).To(BeNumerically("<=", base+base/5))
		}

		const mlSuffix = "-0123456789abcdef"
		Describe("ML ownership regression", func() {
			BeforeEach(func() { reconciler.BasetenProfile = mlProfile })

			DescribeTable("retains the finalizer until a reserved push has finished", func(name string, mode modelsv1alpha1.ReconcileMode) {
				m := newTestModel(name)
				m.Spec.ModelName = "ml-v1-" + name + mlSuffix
				m.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyRetain
				m.Spec.Mode = mode
				Expect(k8sClient.Create(ctx, m)).To(Succeed())
				m.Status.ModelID = testModelID
				m.Status.TrussPushStatus = statusTrussPushing
				m.Status.TrussPushTime = ptr(metav1.Now())
				Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(BeNumerically(">", 0))
				key := types.NamespacedName{Name: name, Namespace: "default"}
				Expect(k8sClient.Get(ctx, key, m)).To(Succeed())
				Expect(m.Finalizers).To(ContainElement(modelsv1alpha1.FinalizerName))
				m.Status.TrussPushStatus = statusTrussPushDone
				m.Status.TrussPushTime = nil
				Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(errors.IsNotFound(k8sClient.Get(ctx, key, m))).To(BeTrue())
			}, Entry("retain", "ml-flight-retain", modelsv1alpha1.ModeReconcile),
				Entry("pause", "ml-flight-pause", modelsv1alpha1.ModePause),
				Entry("observe", "ml-flight-observe", modelsv1alpha1.ModeObserve))

			DescribeTable("applies a terminating sibling's guardrails to an unguarded delete", func(suffix string, bound bool) {
				first := newTestModel("ml-guard-" + suffix)
				first.Spec.ModelName = "ml-v1-mixed-" + suffix + mlSuffix
				first.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				second := first.DeepCopy()
				second.Name += "-guarded"
				defer cleanupModel(first.Name)
				defer cleanupModel(second.Name)
				second.Spec.Environment.Name = "guarded"
				second.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				for _, m := range []*modelsv1alpha1.BasetenModel{first, second} {
					Expect(k8sClient.Create(ctx, m)).To(Succeed())
					if bound || m == first {
						m.Status.ModelID = testModelID
					}
					Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
					Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				}
				if !bound {
					result, err := reconcileByName(second.Name)
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeNumerically(">", 0))
					Expect(getModelStatus(second.Name).ModelID).To(BeEmpty())
				}
				mockModelFound()
				replicas := int32(1)
				mockClient.ListEnvironmentsFunc = func(context.Context, string) ([]baseten.Environment, error) {
					return []baseten.Environment{{Name: second.Spec.Environment.Name, CurrentDeployment: &baseten.Deployment{ActiveReplicaCount: replicas}, AutoscalingSettings: testAutoscalingSettings()}}, nil
				}
				deletes := 0
				mockClient.DeleteModelFunc = func(context.Context, string) error { deletes++; return nil }
				_, err := reconcileByName(first.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deletes).To(BeZero())
				Expect(getModelStatus(first.Name).DeploymentStatus).To(Equal(statusDeleteBlocked))
				replicas = 0
				_, err = reconcileByName(first.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deletes).To(Equal(1))
				if !bound {
					_, err = reconcileByName(second.Name)
					Expect(err).NotTo(HaveOccurred())
					key := types.NamespacedName{Name: second.Name, Namespace: second.Namespace}
					Expect(errors.IsNotFound(k8sClient.Get(ctx, key, second))).To(BeTrue())
					Expect(deletes).To(Equal(1))
				}
			}, Entry("bound sibling", "bound", true), Entry("unbound sibling reconciles first", "unbound", false))

			It("lets separate explicit teams bind the same model name concurrently", func() {
				first := newTestModel("ml-team-first")
				first.Spec.ModelName = "ml-v1-scoped" + mlSuffix
				first.Spec.Team = "one"
				second := first.DeepCopy()
				second.Name = "ml-team-second"
				second.Spec.Team = "two"
				defer cleanupModel(first.Name)
				defer cleanupModel(second.Name)
				Expect(k8sClient.Create(ctx, second)).To(Succeed())
				mockEnvWithSettings(&baseten.Deployment{Name: testSourceDep, Status: baseten.DeploymentStatusActive}, nil)
				mockClient.FindModelIDByNameFunc = func(_ context.Context, _ string, team string) (string, error) {
					if team == "one" {
						_, err := reconcileByName(second.Name)
						Expect(err).NotTo(HaveOccurred())
					}
					return team + "-id", nil
				}
				_, err := reconcileModel(first)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(second.Name).ModelID).To(Equal("two-id"))
				Expect(getModelStatus(first.Name).ModelID).To(Equal("one-id"))
			})

			DescribeTable("blocks deletion when a same-name sibling's team is ambiguous", func(suffix, team, pin string) {
				first := newTestModel("ml-scope-" + suffix)
				first.Spec.ModelName = "ml-v1-scope-" + suffix + mlSuffix
				first.Spec.Team = "current-team"
				first.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				second := first.DeepCopy()
				second.Name += "-retained"
				second.Spec.Environment.Name = "retained"
				second.Spec.Team = team
				second.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyRetain
				defer cleanupModel(first.Name)
				defer cleanupModel(second.Name)
				Expect(k8sClient.Create(ctx, first)).To(Succeed())
				first.Status.ModelID = testModelID
				Expect(k8sClient.Status().Update(ctx, first)).To(Succeed())
				Expect(k8sClient.Create(ctx, second)).To(Succeed())
				second.Status.ModelID = pin
				Expect(k8sClient.Status().Update(ctx, second)).To(Succeed())
				Expect(k8sClient.Delete(ctx, first)).To(Succeed())
				mockModelFound()
				mockClient.DeleteModelFunc = func(context.Context, string) error {
					Fail("an ambiguous model must not be deleted")
					return nil
				}
				_, err := reconcileByName(first.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(first.Name).DeploymentStatus).To(Equal(statusDeleteBlocked))
			}, Entry("unspecified team", "unset", "", ""), Entry("same pin in two teams", "shared", "previous-team", testModelID))

			It("remembers a source adopted by an ML writer and promotes a shorter rollback", func() {
				m := newTestModel("ml-writer-adopt")
				m.Spec.ModelName = "ml-v1-adopt" + mlSuffix
				m.Spec.SourceDeploymentName = "p-1.3"
				defer cleanupModel(m.Name)
				mockModelFound()
				mockEnvWithSettings(&baseten.Deployment{ID: "old", Name: "p-1.3", Status: baseten.DeploymentStatusActive}, nil)
				_, err := reconcileModel(m)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: m.Name, Namespace: m.Namespace}, m)).To(Succeed())
				Expect(m.Status.SourceDeploymentName).To(Equal("p-1.3"))
				m.Spec.SourceDeploymentName = "p-1"
				Expect(k8sClient.Update(ctx, m)).To(Succeed())
				mockClient.FindDeploymentIDByNameFunc = func(_ context.Context, _, name string) (string, string, error) {
					Expect(name).To(Equal("p-1"))
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				promoted := ""
				mockClient.PromoteFunc = func(_ context.Context, _, id, _ string, _ *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					promoted = id
					return &baseten.Deployment{ID: "new", Name: "p-1.4", Status: baseten.DeploymentStatusDeploying}, nil
				}
				_, err = reconcileByName(m.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(promoted).To(Equal(testDeploymentID))
				Expect(getCondition(getModelStatus(m.Name).Conditions, conditionReady).Status).To(Equal(metav1.ConditionFalse))
			})

			It("remembers the observed source while a numeric-suffix rollback is ambiguous", func() {
				m := newTestModel("ml-rollback-tie")
				m.Spec.ModelName = "ml-v1-rollback" + mlSuffix
				m.Spec.Mode = modelsv1alpha1.ModeObserve
				m.Spec.SourceDeploymentName = "p-1.3"
				defer cleanupModel(m.Name)
				mockModelFound()
				current := &baseten.Deployment{ID: "old", Name: "p-1.3", Status: baseten.DeploymentStatusActive}
				mockEnvWithSettings(current, nil)
				_, err := reconcileModel(m)
				Expect(err).NotTo(HaveOccurred())
				key := types.NamespacedName{Name: m.Name, Namespace: m.Namespace}
				Expect(k8sClient.Get(ctx, key, m)).To(Succeed())
				Expect(getCondition(m.Status.Conditions, conditionReady).Status).To(Equal(metav1.ConditionTrue))
				m.Spec.SourceDeploymentName = "p-1"
				Expect(k8sClient.Update(ctx, m)).To(Succeed())
				for range 2 {
					_, err = reconcileByName(m.Name)
					Expect(err).NotTo(HaveOccurred())
					s := getModelStatus(m.Name)
					Expect(getCondition(s.Conditions, conditionReady).Status).To(Equal(metav1.ConditionFalse))
					Expect(s.SourceDeploymentName).To(Equal("p-1.3"))
				}
				current.Name = "p-1.4"
				current.ID = "new"
				_, err = reconcileByName(m.Name)
				Expect(err).NotTo(HaveOccurred())
				s := getModelStatus(m.Name)
				Expect(getCondition(s.Conditions, conditionReady).Status).To(Equal(metav1.ConditionTrue))
				Expect(s.SourceDeploymentName).To(Equal("p-1"))
			})

			DescribeTable("publishes a failed candidate before retry exits", func(reason string) {
				m := newTestModel("ml-retry-" + reason)
				m.Spec.ModelName = "ml-v1-retry-" + reason + mlSuffix
				defer cleanupModel(m.Name)
				mockModelFound()
				current := &baseten.Deployment{Name: testSourceDep, Status: baseten.DeploymentStatusActive}
				mockEnvWithSettings(current, nil)
				_, err := reconcileModel(m)
				Expect(err).NotTo(HaveOccurred())
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: m.Name, Namespace: m.Namespace}, m)).To(Succeed())
				Expect(getCondition(m.Status.Conditions, conditionReady).Status).To(Equal(metav1.ConditionTrue))
				if reason == "backoff" {
					m.Status.NextRetryTime = ptr(metav1.NewTime(time.Now().Add(time.Minute)))
					Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
				}
				candidate := &baseten.Deployment{ID: "broken", Name: testSourceDep + ".7", Status: baseten.DeploymentStatusBuildFailed}
				mockEnvWithSettings(current, candidate)
				mockClient.FindDeploymentIDByNameFunc = func(context.Context, string, string) (string, string, error) {
					return candidate.ID, candidate.Status, nil
				}
				mockClient.RetryDeploymentFunc = func(context.Context, string, string) (*baseten.RetryResponse, error) {
					Expect(reason).NotTo(Equal("backoff"))
					if reason == "error" {
						return nil, fmt.Errorf("retry unavailable")
					}
					return &baseten.RetryResponse{Retried: false}, nil
				}
				_, err = reconcileByName(m.Name)
				Expect(err).NotTo(HaveOccurred())
				s := getModelStatus(m.Name)
				Expect(getCondition(s.Conditions, conditionReady).Status).To(Equal(metav1.ConditionFalse))
				Expect(s.CandidateDeploymentName).To(Equal(candidate.Name))
				Expect(s.CandidateDeploymentID).To(Equal(candidate.ID))
			}, Entry("backoff", "backoff"), Entry("error", "error"), Entry("declined", "declined"))

			It("stages ML pushes outside the environment until the model ID is verified", func() {
				m := newTestModel("ml-standalone")
				mockEnvWithSettings(nil, nil)
				Expect(reconciler.pushEnvironment(ctx, m, testModelID)).To(BeEmpty())
				reconciler.BasetenProfile = ""
				Expect(reconciler.pushEnvironment(ctx, m, testModelID)).To(Equal(testEnvName))
			})

			DescribeTable("bounds push and callback by the persisted reservation", func(name string, age time.Duration, expectCall bool) {
				m := newTestModel(name)
				m.Spec.ModelName = "ml-v1-" + name + mlSuffix
				defer cleanupModel(m.Name)
				Expect(k8sClient.Create(ctx, m)).To(Succeed())
				m.Status.TrussPushTime = ptr(metav1.NewTime(time.Now().Add(-age)))
				m.Status.TrussPushStatus = statusTrussPushing
				Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
				called := false
				mockPusher.PushFromConfigFunc = func(pushCtx context.Context, _, _ []byte, _, _, _, _ string) (*truss.PushResult, error) {
					called = true
					deadline, ok := pushCtx.Deadline()
					Expect(ok).To(BeTrue())
					Expect(deadline).To(BeTemporally("<=", m.Status.TrussPushTime.Add(trussPushStaleTimeout-10*time.Second)))
					return &truss.PushResult{ModelID: testModelID}, nil
				}
				reconciler.asyncPush(m, nil, nil, "")
				Expect(called).To(Equal(expectCall))
				if expectCall {
					Expect(getModelStatus(name).TrussPushStatus).To(Equal(statusTrussPushDone))
				} else {
					Expect(getModelStatus(name).TrussPushStatus).To(Equal(statusTrussPushFailed))
				}
			}, Entry("delayed write", "ml-late-write", time.Minute, true),
				Entry("no push budget", "ml-no-budget", trussPushStaleTimeout-5*time.Second, false))
		})

		Describe("ML model ownership", func() {
			BeforeEach(func() { reconciler.BasetenProfile = mlProfile })

			It("reserves valid MMS names for the ML profile", func() {
				maxName := "ml-v1-" + strings.Repeat("a", 60) + mlSuffix
				Expect(reconciler.ownsName(maxName)).To(BeTrue())
				for _, name := range []string{"aa-commercial", "ml-v1-", "ml-v1--slug" + mlSuffix, "ml-v1-x-0123456789abcdeF", "ml-v1-" + strings.Repeat("a", 61) + mlSuffix} {
					Expect(reconciler.ownsName(name)).To(BeFalse(), name)
				}
				reconciler.BasetenProfile = ""
				Expect(reconciler.ownsName(maxName)).To(BeFalse())
				Expect(reconciler.ownsName("aa-commercial")).To(BeTrue())
				reconciler.BasetenProfile = "typo"
				Expect(reconciler.SetupWithManager(nil)).To(HaveOccurred())
			})

			DescribeTable("refuses unowned writers before adding a finalizer or making any vendor call",
				func(name, physical string, observeOnly bool) {
					reconciler.ObserveOnly = observeOnly
					m := newTestModel(name)
					m.Finalizers = nil
					m.Spec.ModelName = physical
					defer cleanupModel(name)
					_, err := reconcileModel(m)
					Expect(err).NotTo(HaveOccurred())
					Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, m)).To(Succeed())
					Expect(m.Finalizers).To(BeEmpty())
					Expect(m.Status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				},
				Entry("wrong profile", "ml-foreign", "aa-commercial", false),
				Entry("observe-only region", "ml-east", "ml-v1-east"+mlSuffix, true),
			)

			DescribeTable("holds destructive finalizers without changing Baseten",
				func(name, physical string, observeOnly bool, policy modelsv1alpha1.DeletionPolicy) {
					reconciler.ObserveOnly = observeOnly
					m := newTestModel(name)
					m.Spec.ModelName = physical
					m.Spec.DeletionPolicy = policy
					Expect(k8sClient.Create(ctx, m)).To(Succeed())
					m.Status.ModelID = "wrong"
					Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
					Expect(k8sClient.Delete(ctx, m)).To(Succeed())
					if !observeOnly && reconciler.ownsName(physical) {
						mockModelFound()
					}
					_, err := reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Expect(getModelStatus(name).DeploymentStatus).To(Equal(statusDeleteBlocked))
				},
				Entry("wrong prefix", "ml-delete-foreign", "aa-commercial", false, modelsv1alpha1.DeletionPolicyDelete),
				Entry("east writer", "ml-delete-east", "ml-v1-east"+mlSuffix, true, modelsv1alpha1.DeletionPolicyDelete),
				Entry("wrong ID", "ml-delete-id", "ml-v1-id"+mlSuffix, false, modelsv1alpha1.DeletionPolicyDelete),
				Entry("wrong ID before lowering a floor", "ml-delete-floor", "ml-v1-floor"+mlSuffix, false, modelsv1alpha1.DeletionPolicyDeleteWithGuardrails),
			)

			DescribeTable("refreshes both conditions, but never follows a replacement model",
				func(name string, mode modelsv1alpha1.ReconcileMode) {
					m := newTestModel(name)
					m.Spec.ModelName = "ml-v1-" + name + mlSuffix
					m.Spec.Mode = mode
					reconciler.ObserveOnly = mode == modelsv1alpha1.ModeObserve
					defer cleanupModel(name)
					mockModelFound()
					mockEnvWithSettings(&baseten.Deployment{Name: testSourceDep, Status: baseten.DeploymentStatusActive}, nil)
					_, err := reconcileModel(m)
					Expect(err).NotTo(HaveOccurred())
					Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, m)).To(Succeed())
					Expect(m.Status.ModelID).To(Equal(testModelID))
					m.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
					Expect(k8sClient.Update(ctx, m)).To(Succeed())
					_, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					s := getModelStatus(name)
					Expect(getCondition(s.Conditions, conditionReady).Status).To(Equal(metav1.ConditionTrue))
					for _, typ := range []string{conditionReady, conditionProgressing} {
						Expect(getCondition(s.Conditions, typ).ObservedGeneration).To(Equal(m.Generation))
					}
					mockClient.GetEnvironmentFunc = nil
					for _, id := range []string{"", "replacement"} {
						mockClient.FindModelIDByNameFunc = func(context.Context, string, string) (string, error) { return id, nil }
						_, err = reconcileByName(name)
						Expect(err).NotTo(HaveOccurred())
						s = getModelStatus(name)
						Expect(s.ModelID).To(Equal(testModelID))
						Expect(getCondition(s.Conditions, conditionReady).Status).To(Equal(metav1.ConditionFalse))
					}
				},
				Entry("central", "ml-central-id", modelsv1alpha1.ModeReconcile),
				Entry("east", "ml-east-id", modelsv1alpha1.ModeObserve),
			)

			It("keeps an ML pin across a downstream 404 rather than rebinding by name", func() {
				m := newTestModel("ml-deployment-missing")
				m.Spec.ModelName = "ml-v1-deployment" + mlSuffix
				defer cleanupModel(m.Name)
				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(context.Context, string, string) (string, string, error) {
					return "", "", &baseten.APIError{StatusCode: 404}
				}
				_, err := reconcileModel(m)
				Expect(err).To(HaveOccurred())
				Expect(getModelStatus(m.Name).ModelID).To(Equal(testModelID))
			})

			It("holds an ambiguous first-push finalizer without deleting by name", func() {
				m := newTestModel("ml-ambiguous-push")
				m.Spec.ModelName = "ml-v1-ambiguous" + mlSuffix
				m.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				Expect(k8sClient.Create(ctx, m)).To(Succeed())
				m.Status.TrussPushStatus = statusTrussPushFailed
				Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				mockModelFound()
				_, err := reconcileByName(m.Name)
				Expect(err).NotTo(HaveOccurred())
				s := getModelStatus(m.Name)
				Expect(s.DeploymentStatus).To(Equal(statusDeleteBlocked))
				Expect(s.ModelID).To(BeEmpty())
			})

			It("does not report an ACTIVE candidate as a ready observer", func() {
				m := newTestModel("ml-candidate")
				m.Spec.ModelName = "ml-v1-candidate" + mlSuffix
				m.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(m.Name)
				mockModelFound()
				mockEnvWithSettings(nil, &baseten.Deployment{ID: "candidate", Name: testSourceDep, Status: baseten.DeploymentStatusActive})
				_, err := reconcileModel(m)
				Expect(err).NotTo(HaveOccurred())
				s := getModelStatus(m.Name)
				Expect(s.CandidateDeploymentID).To(Equal("candidate"))
				Expect(getCondition(s.Conditions, conditionReady).Status).To(Equal(metav1.ConditionFalse))
			})

			It("waits for the other environment to terminate and accepts a confirmed sibling delete", func() {
				m := newTestModel("ml-teardown")
				m.Spec.ModelName = "ml-v1-teardown" + mlSuffix
				m.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				other := m.DeepCopy()
				other.Name += "-other"
				other.Spec.Environment.Name = "other"
				for _, cr := range []*modelsv1alpha1.BasetenModel{m, other} {
					Expect(k8sClient.Create(ctx, cr)).To(Succeed())
					cr.Status.ModelID = testModelID
					Expect(k8sClient.Status().Update(ctx, cr)).To(Succeed())
				}
				mockModelFound()
				Expect(k8sClient.Delete(ctx, m)).To(Succeed())
				_, err := reconcileByName(m.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(m.Name).DeploymentStatus).To(Equal(statusDeleteBlocked))
				Expect(k8sClient.Delete(ctx, other)).To(Succeed())
				var deleted string
				mockClient.DeleteModelFunc = func(_ context.Context, id string) error { deleted = id; return nil }
				_, err = reconcileByName(m.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deleted).To(Equal(testModelID))
				mockClient.DeleteModelFunc = nil
				mockClient.FindModelIDByNameFunc = func(context.Context, string, string) (string, error) { return "", nil }
				mockClient.ListEnvironmentsFunc = func(context.Context, string) ([]baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 404}
				}
				_, err = reconcileByName(other.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(errors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: other.Name, Namespace: "default"}, other))).To(BeTrue())
			})
		})

		Describe("Paused Reconciliation", func() {
			It("should skip all API calls and return empty result when paused", func() {
				name := "paused-no-api"
				model := newTestModel(name)
				model.Spec.Paused = true //nolint:staticcheck // testing the deprecated field's back-compat behavior
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					Fail("should not call FindModelIDByName when paused")
					return "", nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result).To(Equal(ctrl.Result{}), "should not requeue when paused")

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal("PAUSED"))
				Expect(status.Message).To(Equal("reconciliation paused"))
			})

			It("should set Ready=False and Progressing=False when paused", func() {
				name := "paused-conditions"
				model := newTestModel(name)
				model.Spec.Paused = true //nolint:staticcheck // testing the deprecated field's back-compat behavior
				defer cleanupModel(name)

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse))
				Expect(ready.Reason).To(Equal("PAUSED"))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionFalse))
				Expect(progressing.Reason).To(Equal("PAUSED"))
			})

			It("should preserve last status in message when paused", func() {
				name := "paused-preserve-msg"
				model := newTestModel(name)
				defer cleanupModel(name)

				// First reconcile with active deployment to set a status message
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.Message = "active: depl-test (3 replicas, min:1 max:5) in dev environment"
				model.Status.DeploymentStatus = baseten.DeploymentStatusActive
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				// Now pause
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, model)).To(Succeed())
				model.Spec.Paused = true //nolint:staticcheck // testing the deprecated field's back-compat behavior
				Expect(k8sClient.Update(ctx, model)).To(Succeed())

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal("PAUSED"))
				Expect(status.Message).To(Equal("reconciliation paused | last status: active: depl-test (3 replicas, min:1 max:5) in dev environment"))
			})

			It("should emit ReconciliationPaused event only on first pause", func() {
				name := "paused-event-once"
				model := newTestModel(name)
				model.Spec.Paused = true //nolint:staticcheck // testing the deprecated field's back-compat behavior
				defer cleanupModel(name)

				// First reconcile — should emit event
				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("ReconciliationPaused")))

				// Second reconcile — already PAUSED, should not emit again
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				events = drainEvents()
				Expect(events).NotTo(ContainElement(ContainSubstring("ReconciliationPaused")))
			})

			It("should resume normal reconciliation when unpaused", func() {
				name := "paused-then-resume"
				model := newTestModel(name)
				model.Spec.Paused = true //nolint:staticcheck // testing the deprecated field's back-compat behavior
				defer cleanupModel(name)

				// Reconcile while paused
				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal("PAUSED"))

				// Unpause
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, model)).To(Succeed())
				model.Spec.Paused = false //nolint:staticcheck // testing the deprecated field's back-compat behavior
				Expect(k8sClient.Update(ctx, model)).To(Succeed())

				// Set up mocks for normal reconciliation
				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				// Reconcile again — should resume normally
				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5*time.Minute), "should requeue for steady state polling")

				status = getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusActive))
			})
		})

		Describe("Observe Mode", func() {
			// Sets all mock-mutation functions to Fail() so we can assert that
			// nothing was mutated in any Observe-mode test, regardless of which
			// path was exercised.
			expectNoMutations := func() {
				mockClient.CreateEnvironmentFunc = func(ctx context.Context, modelID string, envConfig *modelsv1alpha1.EnvironmentConfig) error {
					Fail("CreateEnvironment must not be called in Observe mode")
					return nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					Fail("UpdateEnvironmentSettings must not be called in Observe mode")
					return nil
				}
				mockClient.UpdateAutoscalingSchedulesFunc = func(ctx context.Context, modelID, envName string, spec *modelsv1alpha1.AutoscalingScheduleConfig, observed *baseten.AutoscalingSchedules) error {
					Fail("UpdateAutoscalingSchedules must not be called in Observe mode")
					return nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, deploymentID, targetEnv string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					Fail("Promote must not be called in Observe mode")
					return nil, nil
				}
				mockClient.ActivateDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) error {
					Fail("ActivateDeployment must not be called in Observe mode")
					return nil
				}
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					Fail("RetryDeployment must not be called in Observe mode")
					return nil, nil
				}
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) error {
					Fail("DeleteDeployment must not be called in Observe mode")
					return nil
				}
				mockClient.UpdateDeploymentAutoscalingFunc = func(ctx context.Context, modelID, deploymentID string, minReplica int32) error {
					Fail("UpdateDeploymentAutoscaling must not be called in Observe mode")
					return nil
				}
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					Fail("truss push must not be called in Observe mode")
					return nil, nil
				}
			}

			It("should reflect steady-state Baseten state without mutating anything", func() {
				name := "observe-steady"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
					nil,
				)
				expectNoMutations()

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusActive))
				Expect(status.Message).To(ContainSubstring("active: " + testSourceDep + ".123 (3 replicas"))
				Expect(status.Message).NotTo(ContainSubstring("drift"))
				Expect(status.ActiveDeploymentName).To(Equal(testSourceDep + ".123"))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionTrue), "Ready=True for ACTIVE observed state")
			})

			It("should surface drift in the status message without correcting it", func() {
				name := "observe-drift"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				model.Spec.Environment.Autoscaling.MinReplicas = ptr(int32(2))
				defer cleanupModel(name)

				mockModelFound()
				// Env's autoscaling has min=0 (per testAutoscalingSettings) — diverges from spec min=2
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 5},
					nil,
				)
				expectNoMutations()

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.Message).To(ContainSubstring("drift:"))
				Expect(status.Message).To(ContainSubstring("minReplicas"))
				Expect(status.Message).To(ContainSubstring("awaiting reconciliation"))
			})

			It("should reflect promotion in progress without calling Promote", func() {
				name := "observe-promoting"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: "img-old-wgt-old-p-old.111", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
					&baseten.Deployment{Name: testSourceDep + ".222", Status: baseten.DeploymentStatusBuilding, ActiveReplicaCount: 0},
				)
				expectNoMutations()

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusBuilding))
				Expect(status.Message).To(ContainSubstring("promoting:"))
				Expect(status.CandidateDeploymentName).To(Equal(testSourceDep + ".222"))
			})

			It("should back off in Observe mode while nothing changes and reset on any change", func() {
				name := "observe-backoff"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockModelFound()
				current := &baseten.Deployment{Name: "img-old-wgt-old-p-old.111", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3}
				candidate := &baseten.Deployment{Name: testSourceDep + ".222", Status: baseten.DeploymentStatusDeploying}
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{Name: testEnvName, CurrentDeployment: current, CandidateDeployment: candidate, AutoscalingSettings: testAutoscalingSettings()}, nil
				}
				expectNoMutations()
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				for _, base := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute} {
					expectWait(name, base)
				}
				candidate.ActiveReplicaCount = 1 // only the status message changes
				expectWait(name, 30*time.Second)
				expectWait(name, time.Minute)

				old, inFlight := current, candidate
				current, candidate = &baseten.Deployment{Name: testSourceDep + ".222", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1}, nil
				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				current, candidate = old, inFlight
				expectWait(name, 30*time.Second)
			})

			It("should poll every 5 minutes only when the current deployment is the source and serving", func() {
				cases := []struct {
					name    string
					current *baseten.Deployment
					want    time.Duration
				}{
					{"observe-wait-scaled", &baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusScaledToZero}, 5 * time.Minute},
					{"observe-wait-failed", &baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusFailed}, 30 * time.Second},
					{"observe-wait-other", &baseten.Deployment{Name: "img-old-wgt-old-p-old.111", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3}, 30 * time.Second},
					{"observe-wait-none", nil, 30 * time.Second},
					{"observe-wait-unhealthy", &baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusUnhealthy}, 30 * time.Second},
				}
				for _, c := range cases {
					model := newTestModel(c.name)
					DeferCleanup(cleanupModel, c.name)
					model.Spec.Mode = modelsv1alpha1.ModeObserve
					mockModelFound()
					mockEnvWithSettings(c.current, &baseten.Deployment{Name: testSourceDep + ".222", Status: baseten.DeploymentStatusDeploying})
					expectNoMutations()

					result, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(Equal(c.want), c.name)
					cleanupModel(c.name)
				}
			})

			It("should report not-yet-promoted state without promoting", func() {
				name := "observe-not-yet-promoted"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: "img-old-wgt-old-p-old.111", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
					nil,
				)
				expectNoMutations()

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.Message).To(ContainSubstring("spec source: " + testSourceDep))
				Expect(status.Message).To(ContainSubstring("not yet promoted"))
				Expect(status.Message).To(ContainSubstring("awaiting reconciliation"))
			})

			It("should report missing model without creating it", func() {
				name := "observe-model-missing"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				expectNoMutations()

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("observe mode does not create"))
			})

			It("should report missing environment without creating it", func() {
				name := "observe-env-missing"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "not found"}
				}
				expectNoMutations()

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("environment \"dev\" does not exist"))
				Expect(status.Message).To(ContainSubstring("observe mode does not create"))
			})

			It("should not push truss config when model is missing under Observe mode", func() {
				name := "observe-truss-no-push"
				model := &modelsv1alpha1.BasetenModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:       name,
						Namespace:  "default",
						Finalizers: []string{modelsv1alpha1.FinalizerName},
					},
					Spec: modelsv1alpha1.BasetenModelSpec{
						ModelName: testModelName,
						Mode:      modelsv1alpha1.ModeObserve,
						TrussConfig: &modelsv1alpha1.TrussConfig{
							Resources: modelsv1alpha1.TrussResources{Accelerator: "H100:1"},
							BaseImage: modelsv1alpha1.TrussBaseImage{Image: "test:latest"},
						},
						Environment: modelsv1alpha1.EnvironmentConfig{
							Name: testEnvName,
						},
					},
				}
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				expectNoMutations()

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.Message).To(ContainSubstring("observe mode does not create"))
			})

			It("treats spec.mode=Pause the same as spec.paused=true", func() {
				name := "observe-pause-mode"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModePause
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					Fail("Pause mode must not call FindModelIDByName")
					return "", nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal("PAUSED"))
			})

			It("spec.paused=true wins over spec.mode=Observe", func() {
				name := "observe-paused-precedence"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				model.Spec.Paused = true //nolint:staticcheck // testing the deprecated field's back-compat behavior
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					Fail("paused=true must short-circuit before Observe path")
					return "", nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal("PAUSED"))
			})
		})

		Describe("Step 1: Model Lookup", func() {
			It("should fail when FindModelIDByName returns error", func() {
				name := "step1-model-err"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", fmt.Errorf("API error")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("API error"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("Failed to lookup model"))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionFalse), "FAILED should not be progressing")
			})

			It("should fail when model is not found (empty ID)", func() {
				name := "step1-model-not-found"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("not found"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
			})

			It("should use cached modelID from status and skip API call", func() {
				name := "step1-cached-model-id"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				// Pre-populate status.ModelID to simulate a previous reconciliation
				model.Status.ModelID = testModelID
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				getModelIDCalled := false
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					getModelIDCalled = true
					return testModelID, nil
				}
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(getModelIDCalled).To(BeFalse(), "FindModelIDByName should not be called when status.ModelID is cached")
			})

			It("should invalidate cached modelID on error and requeue", func() {
				name := "step1-invalidate-model-id"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				// Pre-populate status.ModelID to simulate a previous reconciliation
				model.Status.ModelID = testModelID
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) { return "", nil }
				// Environment succeeds but FindDeploymentIDByName fails (e.g., stale model ID)
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, deploymentName string) (string, string, error) {
					return "", "", &baseten.APIError{StatusCode: 404, Message: "not found"}
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(time.Second), "should requeue quickly to re-resolve model ID")

				status := getModelStatus(name)
				Expect(status.ModelID).To(BeEmpty(), "cached model ID should be cleared")
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))
			})

			It("should resolve modelID from API and persist it on first reconcile", func() {
				name := "step1-resolve-model-id"
				model := newTestModel(name)
				defer cleanupModel(name)

				getModelIDCalled := false
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					getModelIDCalled = true
					return testModelID, nil
				}
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(getModelIDCalled).To(BeTrue(), "FindModelIDByName should be called on first reconcile")

				status := getModelStatus(name)
				Expect(status.ModelID).To(Equal(testModelID), "ModelID should be persisted in status")
			})
		})

		Describe("Step 2: Environment Reconciliation", func() {
			It("should create environment when not found (404)", func() {
				name := "step2-env-create"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "not found"}
				}
				mockClient.CreateEnvironmentFunc = func(ctx context.Context, modelID string, envConfig *modelsv1alpha1.EnvironmentConfig) error {
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("EnvironmentCreated")))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(statusPending))
				Expect(status.ModelID).To(Equal(testModelID))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionTrue), "Pending should be progressing")
			})

			It("should emit warning when environment creation fails", func() {
				name := "step2-env-create-fail"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "not found"}
				}
				mockClient.CreateEnvironmentFunc = func(ctx context.Context, modelID string, envConfig *modelsv1alpha1.EnvironmentConfig) error {
					return fmt.Errorf("creation failed")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("creation failed"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("EnvironmentCreateFailed")))
			})

			It("should invalidate cached modelID when CreateEnvironment fails with 404", func() {
				// Regression: when status.ModelID goes stale, GetEnvironment 404s
				// (treated as "env missing"), then CreateEnvironment also 404s
				// (modelID invalid). Previously the error returned to Reconcile
				// without passing through invalidateModelID, so the operator looped
				// forever against the dead ID.
				name := "step2-invalidate-modelid-on-create-404"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.ModelID = testModelID
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) { return "", nil }
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "not found"}
				}
				mockClient.CreateEnvironmentFunc = func(ctx context.Context, modelID string, envConfig *modelsv1alpha1.EnvironmentConfig) error {
					return &baseten.APIError{StatusCode: 404, Message: `{"code": "NOT_FOUND", "message": "No Oracle matches the given query."}`}
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(time.Second), "should requeue quickly to re-resolve model ID")

				status := getModelStatus(name)
				Expect(status.ModelID).To(BeEmpty(), "cached model ID should be cleared")
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))
			})

			It("should fail when GetEnvironment returns non-404 error", func() {
				name := "step2-env-500"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 500, Message: "internal error"}
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("Failed to get environment"))
			})

			It("should detect and reconcile autoscaling drift", func() {
				name := "step2-drift"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: testEnvName,
						AutoscalingSettings: &baseten.AutoscalingSettings{
							MinReplica:        1, // drift: spec says 0
							MaxReplica:        5,
							ConcurrencyTarget: 10,
						},
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, autoscalingConfig *modelsv1alpha1.AutoscalingConfig, promotionConfig *modelsv1alpha1.PromotionSettingsConfig) error {
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("AutoscalingUpdated")))
			})

			It("should emit warning when autoscaling update fails", func() {
				name := "step2-drift-fail"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1},
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, autoscalingConfig *modelsv1alpha1.AutoscalingConfig, promotionConfig *modelsv1alpha1.PromotionSettingsConfig) error {
					return fmt.Errorf("update failed")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(drainEvents()).To(ContainElement(ContainSubstring("AutoscalingUpdateFailed")))
			})

			It("should emit warning when promotion settings update fails", func() {
				name := "step2-promo-drift-fail"
				model := newTestModel(name)
				model.Spec.Environment.PromotionSettings = &modelsv1alpha1.PromotionSettingsConfig{
					RollingDeploy: ptr(true),
				}
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						AutoscalingSettings: testAutoscalingSettings(),
						PromotionSettings: &baseten.PromotionSettings{
							RollingDeploy: ptr(false),
						},
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, autoscalingConfig *modelsv1alpha1.AutoscalingConfig, promotionConfig *modelsv1alpha1.PromotionSettingsConfig) error {
					return fmt.Errorf("update failed")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("PromotionSettingsUpdateFailed")))
				Expect(events).NotTo(ContainElement(ContainSubstring("AutoscalingUpdateFailed")))
			})

			It("should emit both failure events when combined drift update fails", func() {
				name := "step2-combined-drift-fail"
				model := newTestModel(name)
				model.Spec.Environment.PromotionSettings = &modelsv1alpha1.PromotionSettingsConfig{
					RollingDeploy: ptr(true),
				}
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: testEnvName,
						AutoscalingSettings: &baseten.AutoscalingSettings{
							MinReplica:        1, // drift: spec says 0
							MaxReplica:        5,
							ConcurrencyTarget: 10,
						},
						PromotionSettings: &baseten.PromotionSettings{
							RollingDeploy: ptr(false), // drift: spec says true
						},
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, autoscalingConfig *modelsv1alpha1.AutoscalingConfig, promotionConfig *modelsv1alpha1.PromotionSettingsConfig) error {
					return fmt.Errorf("update failed")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("AutoscalingUpdateFailed")))
				Expect(events).To(ContainElement(ContainSubstring("PromotionSettingsUpdateFailed")))
			})

			It("should stop retrying only a settings update that Baseten rejects as invalid", func() {
				for code, terminal := range map[int]bool{400: true, 500: false} {
					name := fmt.Sprintf("step2-update-rejected-%d", code)
					model := newTestModel(name)
					DeferCleanup(cleanupModel, name)
					mockModelFound()
					mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
						return &baseten.Environment{
							Name:                testEnvName,
							CurrentDeployment:   &baseten.Deployment{Name: "img-old-wgt-old-p-old.1", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 5, ConcurrencyTarget: 10}, // drift: spec says 0
						}, nil
					}
					mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
						return &baseten.APIError{StatusCode: code, Message: "max_replica too high"}
					}

					_, err := reconcileModel(model)
					Expect(err).To(HaveOccurred())
					isTerminal, _ := MatchError(reconcile.TerminalError(nil)).Match(err)
					Expect(isTerminal).To(Equal(terminal), name)
					status := getModelStatus(name)
					Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
					if terminal {
						Expect(status.Message).To(ContainSubstring("rejected"))
						Expect(status.Message).NotTo(ContainSubstring("replicas"))
					}
					cleanupModel(name)
				}
			})

			It("should hold autoscaling drift while a promotion is in progress and patch it once done", func() {
				drifted := &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 5, ConcurrencyTarget: 10} // drift: spec says 0
				live := &baseten.Deployment{ID: "live-id", Name: testSourceDep + ".1", Status: baseten.DeploymentStatusActive}
				old := &baseten.Deployment{ID: "old-id", Name: "img-old-wgt-old-p-old.1", Status: baseten.DeploymentStatusActive}
				other := &baseten.Deployment{ID: "other-id", Name: "img-other-wgt-other-p-other.2", Status: baseten.DeploymentStatusDeploying}
				own := &baseten.Deployment{ID: "own-id", Name: testSourceDep + ".2", Status: baseten.DeploymentStatusDeploying}

				cases := map[string]struct{ current, candidate *baseten.Deployment }{
					"own-candidate":       {old, own},
					"other-candidate":     {old, other},
					"current-is-source":   {live, other},
					"no-current-own-cand": {nil, own},
				}
				for suffix, c := range cases {
					name := "step2-drift-held-" + suffix
					model := newTestModel(name)
					mockModelFound()
					env := &baseten.Environment{Name: testEnvName, CurrentDeployment: c.current, CandidateDeployment: c.candidate, AutoscalingSettings: drifted}
					mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
						return env, nil
					}
					mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
						Fail("UpdateEnvironmentSettings must not be called during a promotion: " + name)
						return nil
					}

					result, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred(), name)
					Expect(result.RequeueAfter).To(Equal(30*time.Second), name)
					status := getModelStatus(name)
					Expect(status.DeploymentStatus).To(Equal(statusPromoting), name)
					Expect(getCondition(status.Conditions, "Ready").Status).To(Equal(metav1.ConditionFalse), name)
					Expect(status.Message).To(ContainSubstring("autoscaling update waiting for promotion to finish: minReplicas 1→0"), name)

					env = &baseten.Environment{Name: testEnvName, CurrentDeployment: live, AutoscalingSettings: drifted}
					var sent *modelsv1alpha1.AutoscalingConfig
					mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
						sent = a
						return nil
					}

					result, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred(), name)
					Expect(result.RequeueAfter).To(Equal(10*time.Second), name)
					Expect(sent).To(Equal(model.Spec.Environment.Autoscaling), name)
					Expect(getModelStatus(name).Message).NotTo(ContainSubstring("waiting for promotion"), name)
					cleanupModel(name)
				}
			})

			It("should requeue, not fail, when Baseten rejects an autoscaling update for a rolling deploy", func() {
				name := "step2-update-rolling-deploy"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						CurrentDeployment:   &baseten.Deployment{Name: testSourceDep + ".1", Status: baseten.DeploymentStatusActive},
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 5, ConcurrencyTarget: 10}, // drift: spec says 0
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					return &baseten.APIError{StatusCode: 400, Message: "Autoscaling settings cannot be updated while there is a rolling deploy in progress"}
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(statusPromoting))
				Expect(status.Message).To(ContainSubstring("waiting for the rolling deploy to finish"))
				Expect(status.Message).NotTo(ContainSubstring("fix the spec"))
				Expect(getCondition(status.Conditions, "Progressing").Status).To(Equal(metav1.ConditionTrue))
			})

			It("should still handle a failed candidate when Baseten rejects the autoscaling update for a rolling deploy", func() {
				name := "step2-update-rolling-deploy-failed-candidate"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						CandidateDeployment: &baseten.Deployment{Name: testSourceDep + ".2", Status: baseten.DeploymentStatusBuildStopped},
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 5, ConcurrencyTarget: 10}, // drift: spec says 0
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					return &baseten.APIError{StatusCode: 400, Message: "Autoscaling settings cannot be updated while there is a rolling deploy in progress"}
				}

				_, err := reconcileModel(model)
				Expect(err).To(MatchError(ContainSubstring("failed with status BUILD_STOPPED")))
				isTerminal, _ := MatchError(reconcile.TerminalError(nil)).Match(err)
				Expect(isTerminal).To(BeFalse())
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusBuildStopped))
			})

			It("should detect and reconcile promotion settings drift", func() {
				name := "step2-promo-drift"
				model := newTestModel(name)
				model.Spec.Environment.PromotionSettings = &modelsv1alpha1.PromotionSettingsConfig{
					RollingDeploy:         ptr(true),
					RampUpDurationSeconds: ptr(int32(600)),
				}
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						AutoscalingSettings: testAutoscalingSettings(),
						PromotionSettings: &baseten.PromotionSettings{
							RollingDeploy:         ptr(false),      // drift: spec says true
							RampUpDurationSeconds: ptr(int32(300)), // drift: spec says 600
						},
					}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, autoscalingConfig *modelsv1alpha1.AutoscalingConfig, promotionConfig *modelsv1alpha1.PromotionSettingsConfig) error {
					Expect(autoscalingConfig).To(BeNil(), "no autoscaling drift, should be nil")
					Expect(promotionConfig).NotTo(BeNil())
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))
				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("PromotionSettingsUpdated")))
			})

			It("should detect combined autoscaling and promotion settings drift", func() {
				name := "step2-combined-drift"
				model := newTestModel(name)
				model.Spec.Environment.PromotionSettings = &modelsv1alpha1.PromotionSettingsConfig{
					RollingDeploy: ptr(true),
				}
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: testEnvName,
						AutoscalingSettings: &baseten.AutoscalingSettings{
							MinReplica:        1, // drift: spec says 0
							MaxReplica:        5,
							ConcurrencyTarget: 10,
						},
						PromotionSettings: &baseten.PromotionSettings{
							RollingDeploy: ptr(false), // drift: spec says true
						},
					}, nil
				}
				updateCalled := false
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, autoscalingConfig *modelsv1alpha1.AutoscalingConfig, promotionConfig *modelsv1alpha1.PromotionSettingsConfig) error {
					updateCalled = true
					Expect(autoscalingConfig).NotTo(BeNil(), "autoscaling has drift")
					Expect(promotionConfig).NotTo(BeNil(), "promotion has drift")
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))
				Expect(updateCalled).To(BeTrue())
				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("AutoscalingUpdated")))
				Expect(events).To(ContainElement(ContainSubstring("PromotionSettingsUpdated")))
			})

			It("should proceed when environment exists and no drift", func() {
				name := "step2-no-drift"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "promoted-123", Name: testSourceDep + ".123", Status: "DEPLOYING"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("DeploymentPromoted")))
			})
		})

		Describe("Autoscaling Schedules", func() {
			overnight := func() modelsv1alpha1.AutoscalingSchedule {
				return modelsv1alpha1.AutoscalingSchedule{
					Name:        "overnight",
					Cadence:     "DAILY",
					Weekdays:    []modelsv1alpha1.Weekday{"MONDAY"},
					StartHour:   ptr(int32(22)),
					EndHour:     ptr(int32(7)),
					Autoscaling: modelsv1alpha1.ScheduleAutoscalingConfig{MinReplicas: 1, MaxReplicas: 10},
				}
			}
			observedOvernight := func() baseten.AutoscalingSchedule {
				return baseten.AutoscalingSchedule{
					ID:                  "sched-1",
					Name:                "overnight",
					Enabled:             true,
					Cadence:             "DAILY",
					Weekdays:            []string{"MONDAY"},
					StartHour:           ptr(int32(22)),
					EndHour:             ptr(int32(7)),
					AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 1, MaxReplica: 10},
				}
			}
			newScheduleModel := func(name string) *modelsv1alpha1.BasetenModel {
				model := newTestModel(name)
				model.Spec.Environment.AutoscalingSchedule = &modelsv1alpha1.AutoscalingScheduleConfig{
					Timezone:  ptr("America/New_York"),
					Schedules: []modelsv1alpha1.AutoscalingSchedule{overnight()},
				}
				return model
			}
			mockEnvWithSchedules := func(schedules *baseten.AutoscalingSchedules) {
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                 testEnvName,
						CurrentDeployment:    &baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
						AutoscalingSettings:  testAutoscalingSettings(),
						AutoscalingSchedules: schedules,
					}, nil
				}
			}
			failScheduleUpdate := func() {
				mockClient.UpdateAutoscalingSchedulesFunc = func(ctx context.Context, modelID, envName string, spec *modelsv1alpha1.AutoscalingScheduleConfig, observed *baseten.AutoscalingSchedules) error {
					Fail("UpdateAutoscalingSchedules must not be called")
					return nil
				}
			}
			failSettingsUpdate := func() {
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					Fail("UpdateEnvironmentSettings must not be called")
					return nil
				}
			}

			DescribeTable("should reject invalid schedules at admission",
				func(mutate func(*modelsv1alpha1.AutoscalingSchedule), wantErr string) {
					model := newScheduleModel("sched-invalid")
					mutate(&model.Spec.Environment.AutoscalingSchedule.Schedules[0])
					err := k8sClient.Create(ctx, model)
					Expect(err).To(HaveOccurred())
					Expect(err.Error()).To(ContainSubstring(wantErr))
				},
				Entry("recurring without weekdays", func(s *modelsv1alpha1.AutoscalingSchedule) { s.Weekdays = nil }, "weekdays is required"),
				Entry("one-time without window", func(s *modelsv1alpha1.AutoscalingSchedule) {
					s.Cadence, s.Weekdays, s.StartHour, s.EndHour = "ONE_TIME", nil, nil, nil
				}, "startAt and endAt are required"),
				Entry("recurring with one-time window", func(s *modelsv1alpha1.AutoscalingSchedule) {
					s.StartAt, s.EndAt = "2026-10-01T09:00:00Z", "2026-10-01T17:00:00Z"
				}, "only valid for ONE_TIME"),
				Entry("daily without hours", func(s *modelsv1alpha1.AutoscalingSchedule) { s.StartHour = nil }, "required for DAILY"),
				Entry("hourly with hours", func(s *modelsv1alpha1.AutoscalingSchedule) { s.Cadence = "HOURLY" }, "only valid for DAILY"),
			)

			It("should replace changed schedules and delete ones not in spec", func() {
				name := "sched-replace-delete"
				model := newScheduleModel(name)
				model.Spec.Environment.AutoscalingSchedule.Schedules[0].Autoscaling.MaxReplicas = 20
				defer cleanupModel(name)

				stale := observedOvernight()
				stale.ID, stale.Name = "sched-old", "stale"
				observed := &baseten.AutoscalingSchedules{
					Timezone:  ptr("America/New_York"),
					Schedules: []baseten.AutoscalingSchedule{observedOvernight(), stale},
				}
				mockModelFound()
				mockEnvWithSchedules(observed)
				var gotObserved *baseten.AutoscalingSchedules
				mockClient.UpdateAutoscalingSchedulesFunc = func(ctx context.Context, modelID, envName string, spec *modelsv1alpha1.AutoscalingScheduleConfig, o *baseten.AutoscalingSchedules) error {
					gotObserved = o
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(gotObserved).To(Equal(observed), "observed ids are needed to replace and delete")
				Expect(getModelStatus(name).Message).To(ContainSubstring("updating settings: 2 changes"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("updating autoscaling schedules: 2 changes")))
			})

			It("should not patch when schedules are in sync", func() {
				name := "sched-in-sync"
				model := newScheduleModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSchedules(&baseten.AutoscalingSchedules{
					Timezone:  ptr("America/New_York"),
					Schedules: []baseten.AutoscalingSchedule{observedOvernight()},
				})
				failScheduleUpdate()
				failSettingsUpdate()

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
			})

			It("should never touch schedules when the spec field is absent", func() {
				name := "sched-absent"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSchedules(&baseten.AutoscalingSchedules{Schedules: []baseten.AutoscalingSchedule{observedOvernight()}})
				failScheduleUpdate()
				failSettingsUpdate()

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
			})

			It("should not patch baseline autoscaling while a managed schedule is applied", func() {
				name := "sched-active-baseline"
				model := newScheduleModel(name)
				model.Spec.Environment.AutoscalingSchedule.Timezone = nil
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						CurrentDeployment:   &baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 3, MaxReplica: 10, ConcurrencyTarget: 10},
						AutoscalingSchedules: &baseten.AutoscalingSchedules{
							Schedules:    []baseten.AutoscalingSchedule{observedOvernight()},
							AppliedState: &baseten.AutoscalingScheduleState{ScheduleID: ptr("sched-1")},
						},
					}, nil
				}
				failSettingsUpdate()
				failScheduleUpdate()

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
			})

			It("should still correct baseline drift during an unmanaged schedule when the field is absent", func() {
				name := "sched-active-unmanaged"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 3, MaxReplica: 5, ConcurrencyTarget: 10},
						AutoscalingSchedules: &baseten.AutoscalingSchedules{
							Schedules:    []baseten.AutoscalingSchedule{observedOvernight()},
							AppliedState: &baseten.AutoscalingScheduleState{ScheduleID: ptr("sched-1")},
						},
					}, nil
				}
				failScheduleUpdate()
				var gotAutoscaling *modelsv1alpha1.AutoscalingConfig
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					gotAutoscaling = a
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))
				Expect(gotAutoscaling).NotTo(BeNil())
				Expect(drainEvents()).To(ContainElement(ContainSubstring("AutoscalingUpdated")))
			})

			mockEnvWithDecodeErr := func(minReplica int32) {
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name:                testEnvName,
						CurrentDeployment:   &baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: minReplica, MaxReplica: 5, ConcurrencyTarget: 10},
						ScheduleDecodeErr:   fmt.Errorf("unknown cadence"),
					}, nil
				}
			}

			It("should still correct baseline drift when unmanaged schedules cannot be decoded", func() {
				name := "sched-decode-unmanaged"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithDecodeErr(3)
				failScheduleUpdate()
				updated := false
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					updated = true
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))
				Expect(updated).To(BeTrue())
				Expect(drainEvents()).NotTo(ContainElement(ContainSubstring("AutoscalingScheduleUpdateFailed")))
			})

			It("should not patch schedules when managed schedules cannot be decoded", func() {
				name := "sched-decode-managed"
				model := newScheduleModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithDecodeErr(0)
				failScheduleUpdate()
				failSettingsUpdate()

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(drainEvents()).To(ContainElement(ContainSubstring("AutoscalingScheduleUpdateFailed")))
				Expect(getModelStatus(name).Message).To(ContainSubstring("failed to read autoscaling schedules"))
			})

			It("should emit warning when schedule update fails", func() {
				name := "sched-fail"
				model := newScheduleModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSchedules(nil)
				mockClient.UpdateAutoscalingSchedulesFunc = func(ctx context.Context, modelID, envName string, spec *modelsv1alpha1.AutoscalingScheduleConfig, observed *baseten.AutoscalingSchedules) error {
					return fmt.Errorf("overlapping schedules")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(drainEvents()).To(ContainElement(ContainSubstring("AutoscalingScheduleUpdateFailed")))
				Expect(getModelStatus(name).Message).To(ContainSubstring("failed to update autoscaling schedules"))
			})

			It("should surface schedule drift in Observe mode without writing", func() {
				name := "sched-observe"
				model := newScheduleModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSchedules(nil)
				failScheduleUpdate()
				failSettingsUpdate()

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				status := getModelStatus(name)
				Expect(status.Message).To(ContainSubstring("drift:"))
				Expect(status.Message).To(ContainSubstring("schedule overnight added"))
			})
		})

		Describe("Step 3: Current Deployment Matches", func() {
			It("should be Ready when current deployment matches prefix (ACTIVE)", func() {
				name := "step3-active"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".1768269232", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
					nil,
				)

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusActive))
				Expect(status.ActiveDeploymentName).To(Equal(testSourceDep + ".1768269232"))
				Expect(status.ActiveReplicaCount).To(Equal(int32(3)))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionTrue))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionFalse), "ACTIVE should not be progressing")
			})

			It("should be Ready when current deployment matches (SCALED_TO_ZERO)", func() {
				name := "step3-scaled-to-zero"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep, Status: baseten.DeploymentStatusScaledToZero},
					nil,
				)

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusScaledToZero))
			})

			It("should reactivate current deployment when it goes INACTIVE", func() {
				// Baseten TTLs idle deployments to INACTIVE. If the env's current
				// deployment is INACTIVE, we want the operator to wake it up —
				// otherwise it stays Degraded in Argo CD.
				name := "step3-inactive-reactivate"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "dep-inactive-id", Name: testSourceDep + ".1768269232", Status: baseten.DeploymentStatusInactive},
					nil,
				)

				activateCalled := false
				var activateModelID, activateDepID string
				mockClient.ActivateDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					activateCalled = true
					activateModelID = modelID
					activateDepID = depID
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30*time.Second), "should requeue to poll post-activate status")

				Expect(activateCalled).To(BeTrue())
				Expect(activateModelID).To(Equal(testModelID))
				Expect(activateDepID).To(Equal("dep-inactive-id"))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusActivating))
				Expect(status.ActiveDeploymentName).To(Equal(testSourceDep + ".1768269232"))

				Expect(drainEvents()).To(ContainElement(ContainSubstring(EventDeploymentReactivated)))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionTrue), "ACTIVATING should be progressing")

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse), "ACTIVATING is not yet Ready")
			})

			It("should report FAILED when activate call fails for inactive current deployment", func() {
				name := "step3-inactive-activate-fail"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "dep-inactive-id", Name: testSourceDep + ".1768269232", Status: baseten.DeploymentStatusInactive},
					nil,
				)

				mockClient.ActivateDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					return fmt.Errorf("activate failed")
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("failed to reactivate"))
			})

			It("should clear candidate and emit DeploymentActive when promotion completes", func() {
				name := "step3-clear-candidate"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.CandidateDeploymentID = "old-candidate-id"
				model.Status.CandidateDeploymentName = "old-candidate"
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".1768269232", Status: baseten.DeploymentStatusActive},
					nil,
				)

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("DeploymentActive")))

				status := getModelStatus(name)
				Expect(status.CandidateDeploymentID).To(BeEmpty())
				Expect(status.CandidateDeploymentName).To(BeEmpty())
			})
		})

		Describe("Step 4: Candidate Deployment In Progress", func() {
			It("should requeue when candidate is deploying", func() {
				name := "step4-deploying"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					nil,
					&baseten.Deployment{Name: testSourceDep + ".1768269232", Status: baseten.DeploymentStatusDeploying},
				)

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(statusPromoting))
				Expect(status.CandidateDeploymentName).To(Equal(testSourceDep + ".1768269232"))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionTrue), "PROMOTING should be progressing")
			})

			It("should fail with warning event when candidate has non-retryable terminal failure", func() {
				name := "step4-terminal"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					nil,
					&baseten.Deployment{Name: testSourceDep + ".1768269232", Status: baseten.DeploymentStatusBuildStopped},
				)

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("failed with status BUILD_STOPPED"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("PromotionFailed")))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusBuildStopped))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse))

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionFalse), "BUILD_STOPPED should not be progressing")
			})
		})

		Describe("Step 5: Promote", func() {
			It("should promote when source is ACTIVE", func() {
				name := "step5-promote-active"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				promoteCalled := false
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					promoteCalled = true
					Expect(modelID).To(Equal(testModelID))
					Expect(depID).To(Equal(testDeploymentID))
					Expect(env).To(Equal(testEnvName))
					return &baseten.Deployment{ID: "promoted-dep-id", Name: testSourceDep + ".1768269232", Status: "DEPLOYING"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(promoteCalled).To(BeTrue())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("DeploymentPromoted")))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(statusPromoting))
				Expect(status.CandidateDeploymentID).To(Equal("promoted-dep-id"))
				Expect(status.CandidateDeploymentName).To(Equal(testSourceDep + ".1768269232"))
				Expect(status.SourceDeploymentID).To(Equal(testDeploymentID))
				Expect(status.ModelID).To(Equal(testModelID))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse), "PROMOTING should not be Ready")

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionTrue))
			})

			DescribeTable("should promote a spec change, also when the live name matches it",
				func(name, lastSource, specSource, live string) {
					model := newTestModel(name)
					model.Spec.SourceDeploymentName = specSource
					defer cleanupModel(name)
					Expect(k8sClient.Create(ctx, model)).To(Succeed())
					model.Status.SourceDeploymentName = lastSource
					Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

					mockModelFound()
					live0 := &baseten.Deployment{ID: "live-id", Name: live, Status: baseten.DeploymentStatusActive}
					mockEnvWithSettings(live0, nil)
					candStatus := ""
					mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
						if depName == specSource+".1" {
							return "promoted-dep-id", candStatus, nil
						}
						return testDeploymentID, baseten.DeploymentStatusActive, nil
					}
					promoted := ""
					mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
						promoted = depID
						return &baseten.Deployment{ID: "promoted-dep-id", Name: specSource + ".1", Status: "DEPLOYING"}, nil
					}
					retries := 0
					mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
						retries++
						return &baseten.RetryResponse{Retried: true}, nil
					}

					_, err := reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Expect(promoted).To(Equal(testDeploymentID))

					// Later passes: the old copy still serves while our candidate deploys, then fails.
					for _, st := range []string{baseten.DeploymentStatusDeploying, baseten.DeploymentStatusBuildFailed} {
						candStatus = st
						mockEnvWithSettings(live0, &baseten.Deployment{ID: "promoted-dep-id", Name: specSource + ".1", Status: st})
						_, err = reconcileByName(name)
						Expect(err).NotTo(HaveOccurred())
						Expect(getModelStatus(name).DeploymentStatus).NotTo(Equal(baseten.DeploymentStatusActive), st)
					}
					Expect(retries).To(Equal(1))
				},
				Entry("rollback p-1.3 to p-1", "step5-rollback-shorter", "img-1.0-wgt-1.0-p-1.3", "img-1.0-wgt-1.0-p-1", "img-1.0-wgt-1.0-p-1.3"),
				Entry("rollback p-1.3 to p-1, live copy suffixed", "step5-rollback-suffixed", "img-1.0-wgt-1.0-p-1.3", "img-1.0-wgt-1.0-p-1", "img-1.0-wgt-1.0-p-1.3.2"),
				Entry("upgrade p-1 to p-1.2 while the p-1 copy is p-1.2", "step5-upgrade-collides", "img-1.0-wgt-1.0-p-1", "img-1.0-wgt-1.0-p-1.2", "img-1.0-wgt-1.0-p-1.2"),
				Entry("unrelated live name with no recorded source", "step5-unrelated-live", "", "img-1.0-wgt-1.0-p-1", "img-0.9-wgt-1.0-p-1.1"),
			)

			DescribeTable("should treat a live .N promotion copy as steady state",
				func(name, lastSource, live, statusCand string, cand *baseten.Deployment) {
					const src = "depl-model-management-cpu-latest-3791d967"
					model := newTestModel(name)
					model.Spec.SourceDeploymentName = src
					defer cleanupModel(name)
					Expect(k8sClient.Create(ctx, model)).To(Succeed())
					model.Status.SourceDeploymentName = lastSource
					model.Status.CandidateDeploymentID = statusCand
					Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

					mockModelFound()
					mockEnvWithSettings(&baseten.Deployment{ID: "live-id", Name: src + live, Status: baseten.DeploymentStatusActive}, cand)
					mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
						return testDeploymentID, baseten.DeploymentStatusActive, nil
					}
					promoteCalled := false
					mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
						promoteCalled = true
						return &baseten.Deployment{ID: "promoted-dep-id", Name: src + ".9", Status: "DEPLOYING"}, nil
					}

					result, err := reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Expect(promoteCalled).To(BeFalse())
					Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
					Expect(getModelStatus(name).ActiveDeploymentName).To(Equal(src + live))
				},
				Entry(".1 with no recorded source", "step5-live-copy-1", "", ".1", "", nil),
				Entry(".2 with the same recorded source", "step5-live-copy-2", "depl-model-management-cpu-latest-3791d967", ".2", "", nil),
				Entry(".2 with a candidate of the source that is not ours", "step5-live-copy-foreign", "", ".2", "",
					&baseten.Deployment{ID: "foreign-id", Name: "depl-model-management-cpu-latest-3791d967.3", Status: baseten.DeploymentStatusDeploying}),
				Entry(".2 with our candidate of another source", "step5-live-copy-other", "", ".2", "cand-id",
					&baseten.Deployment{ID: "cand-id", Name: "depl-model-management-cpu-latest-0000aaaa.1", Status: baseten.DeploymentStatusDeploying}),
				Entry(".1 completed while our candidate is still listed", "step5-live-copy-lingering",
					"depl-model-management-cpu-latest-3791d967", ".1", "live-id",
					&baseten.Deployment{ID: "live-id", Name: "depl-model-management-cpu-latest-3791d967.1", Status: baseten.DeploymentStatusActive}),
				Entry(".1 with an older recorded source", "step5-live-copy-older-last", "depl-model-management-cpu-latest-0000aaaa", ".1", "", nil),
				Entry(".2 with a foreign candidate while our live ID is recorded", "step5-live-copy-foreign-recorded",
					"depl-model-management-cpu-latest-3791d967", ".2", "live-id",
					&baseten.Deployment{ID: "foreign-id", Name: "depl-model-management-cpu-latest-3791d967.3", Status: baseten.DeploymentStatusDeploying}),
			)

			DescribeTable("should call Promote again on the next pass after a failed Promote",
				func(name, live string) {
					const src = "img-1.0-wgt-1.0-p-1"
					model := newTestModel(name)
					model.Spec.SourceDeploymentName = src
					defer cleanupModel(name)
					Expect(k8sClient.Create(ctx, model)).To(Succeed())
					model.Status.SourceDeploymentName = live
					Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

					mockModelFound()
					mockEnvWithSettings(&baseten.Deployment{ID: "live-id", Name: live, Status: baseten.DeploymentStatusActive}, nil)
					mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
						return testDeploymentID, baseten.DeploymentStatusActive, nil
					}
					promotes := 0
					mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
						promotes++
						if promotes == 1 {
							return nil, &baseten.APIError{StatusCode: 500, Message: "internal error"}
						}
						return &baseten.Deployment{ID: "promoted-dep-id", Name: src + ".1", Status: "DEPLOYING"}, nil
					}

					_, err := reconcileByName(name)
					Expect(err).To(HaveOccurred())

					_, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Expect(promotes).To(Equal(2))
					Expect(getModelStatus(name).DeploymentStatus).NotTo(Equal(baseten.DeploymentStatusActive))
				},
				Entry("colliding rollback p-1.3 to p-1", "step5-promote-fail-colliding", "img-1.0-wgt-1.0-p-1.3"),
				Entry("non-colliding live name", "step5-promote-fail-control", "img-0.9-wgt-1.0-p-1.1"),
			)

			It("should invalidate cached modelID when Promote fails with 404", func() {
				// Regression: if modelID goes stale between validateSourceDeployment
				// and Promote (e.g., model recreated mid-reconcile), Promote's 404
				// used to return directly to controller-runtime without passing
				// through invalidateModelID.
				name := "step5-invalidate-modelid-on-promote-404"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: `{"code": "NOT_FOUND", "message": "No Oracle matches the given query."}`}
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(time.Second), "should requeue quickly to re-resolve model ID")

				status := getModelStatus(name)
				Expect(status.ModelID).To(BeEmpty(), "cached model ID should be cleared")
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))
			})

			It("should keep status.modelID when Promote 404s but the model still resolves to the same ID", func() {
				name := "step5-promote-404-same-model"
				model := newTestModel(name)
				model.Spec.Team = "team-a"
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					if modelName != testModelName || team != "team-a" {
						return "model-other", nil
					}
					return testModelID, nil
				}
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "deployment not found"}
				}

				result, err := reconcileModel(model)
				Expect(err).To(HaveOccurred(), "a sub-resource 404 must back off, not requeue in 1 s")
				Expect(result.IsZero()).To(BeTrue())
				Expect(getModelStatus(name).ModelID).To(Equal(testModelID))
			})

			It("should keep status.modelID when Promote 404s and the name lookup fails", func() {
				name := "step5-promote-404-lookup-error"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				lookups := 0
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					if lookups++; lookups > 1 {
						return "", &baseten.APIError{StatusCode: 500, Message: "internal error"}
					}
					return testModelID, nil
				}
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "deployment not found"}
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(getModelStatus(name).ModelID).To(Equal(testModelID))
			})

			It("should promote when source is SCALED_TO_ZERO", func() {
				name := "step5-promote-scaled"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusScaledToZero, nil
				}
				promoteCalled := false
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					promoteCalled = true
					return &baseten.Deployment{ID: "dep-id", Name: testSourceDep + ".123", Status: "DEPLOYING"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(promoteCalled).To(BeTrue())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
			})

			It("should requeue when source is BUILDING", func() {
				name := "step5-building"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusBuilding, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusBuilding))
			})

			It("should requeue when source is DEPLOYING", func() {
				name := "step5-deploying"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusDeploying, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusDeploying))
			})

			It("should requeue when source has unknown status", func() {
				name := "step5-unknown-status"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, "SOME_NEW_STATUS", nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal("SOME_NEW_STATUS"))
			})

			It("should back off with jitter while the source stays unchanged and reset on any change", func() {
				name := "step5-backoff"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				status := baseten.DeploymentStatusBuilding
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, status, nil
				}
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				for _, base := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute} {
					expectWait(name, base)
				}
				status = baseten.DeploymentStatusDeploying
				expectWait(name, 30*time.Second)
				status = "SOME_NEW_STATUS"
				expectWait(name, 30*time.Second)
				expectWait(name, time.Minute)

				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, model)).To(Succeed())
				model.Spec.SourceDeploymentName = "img-2-wgt-2-p-2"
				Expect(k8sClient.Update(ctx, model)).To(Succeed())
				expectWait(name, 30*time.Second)
			})

			It("should start again at 30 seconds after the steady state", func() {
				name := "step5-backoff-steady"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				var current *baseten.Deployment
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{Name: testEnvName, CurrentDeployment: current, AutoscalingSettings: testAutoscalingSettings()}, nil
				}
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusBuilding, nil
				}
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				expectWait(name, 30*time.Second)
				expectWait(name, time.Minute)

				current = &baseten.Deployment{Name: testSourceDep + ".1", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1}
				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				current = nil
				expectWait(name, 30*time.Second)
			})

			It("should activate and requeue when source is INACTIVE", func() {
				name := "step5-inactive"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusInactive, nil
				}
				activateCalled := false
				mockClient.ActivateDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					activateCalled = true
					return nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(activateCalled).To(BeTrue())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusActivating))
			})

			It("should requeue when activate fails", func() {
				name := "step5-activate-fail"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusInactive, nil
				}
				mockClient.ActivateDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					return fmt.Errorf("activation failed")
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("failed to activate"))
			})

			It("should retry when source is FAILED", func() {
				name := "step5-failed"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusFailed, nil
				}
				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred(), "retry should requeue, not error")
				Expect(retryCalled).To(BeTrue())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("DeploymentRetried")))
			})

			It("should emit warning when source deployment not found (empty)", func() {
				name := "step5-src-not-found"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", nil
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(drainEvents()).To(ContainElement(ContainSubstring("SourceDeploymentNotFound")))
			})

			It("should emit warning when FindDeploymentIDByName returns API error", func() {
				name := "step5-depid-apierr"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", fmt.Errorf("API request failed")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(drainEvents()).To(ContainElement(ContainSubstring("SourceDeploymentNotFound")))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
			})

			It("should emit warning when promotion fails", func() {
				name := "step5-promote-fail"
				model := newTestModel(name)
				defer cleanupModel(name)

				setupThroughStep2()
				lookups := 0
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					if lookups++; lookups > 1 {
						return "model-recreated", nil
					}
					return testModelID, nil
				}
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return nil, fmt.Errorf("promotion API error")
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("promotion API error"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("PromotionFailed")))
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
			})

			It("should block promotion when another promotion is in progress (double-promote guard)", func() {
				name := "step5-double-promote"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.CandidateDeploymentID = "other-candidate-id"
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					nil,
					&baseten.Deployment{Name: "other-deployment.123", Status: baseten.DeploymentStatusDeploying},
				)

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("PromotionBlocked")))

				status := getModelStatus(name)
				Expect(status.Message).To(ContainSubstring("waiting for completion before promoting"))
				Expect(status.DeploymentStatus).To(Equal(statusPromoting))

				ready := getCondition(status.Conditions, "Ready")
				Expect(ready).NotTo(BeNil())
				Expect(ready.Status).To(Equal(metav1.ConditionFalse), "double-promote guard must NOT set Ready=True")

				progressing := getCondition(status.Conditions, "Progressing")
				Expect(progressing).NotTo(BeNil())
				Expect(progressing.Status).To(Equal(metav1.ConditionTrue), "blocked promotion is still progressing")
			})

			It("should clear stale candidateDeploymentID when source changes", func() {
				name := "step5-stale-clear"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.CandidateDeploymentID = "old-stale-candidate"
				model.Status.CandidateDeploymentName = "old-deployment.123"
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "new-id", Name: testSourceDep + ".999", Status: "DEPLOYING"}, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("DeploymentPromoted")))
				Expect(getModelStatus(name).CandidateDeploymentID).To(Equal("new-id"))
			})
		})

		Describe("Deployment Retry", func() {
			It("should compute exponential backoff with jitter", func() {
				// retryCount=1: base=2m, max jitter=1m → [2m, 3m]
				b1 := retryBackoff(1)
				Expect(b1).To(BeNumerically(">=", 2*time.Minute))
				Expect(b1).To(BeNumerically("<=", 3*time.Minute))

				// retryCount=2: base=4m, max jitter=2m → [4m, 6m]
				b2 := retryBackoff(2)
				Expect(b2).To(BeNumerically(">=", 4*time.Minute))
				Expect(b2).To(BeNumerically("<=", 6*time.Minute))

				// retryCount=3: base=8m → [8m, 12m]
				b3 := retryBackoff(3)
				Expect(b3).To(BeNumerically(">=", 8*time.Minute))
				Expect(b3).To(BeNumerically("<=", 12*time.Minute))

				// retryCount=4: base=16m → [16m, 24m]
				b4 := retryBackoff(4)
				Expect(b4).To(BeNumerically(">=", 16*time.Minute))
				Expect(b4).To(BeNumerically("<=", 24*time.Minute))

				// retryCount=5: base=30m (capped) → [30m, 45m]
				b5 := retryBackoff(5)
				Expect(b5).To(BeNumerically(">=", 30*time.Minute))
				Expect(b5).To(BeNumerically("<=", 45*time.Minute))

				// retryCount=10: still capped at 30m
				b10 := retryBackoff(10)
				Expect(b10).To(BeNumerically(">=", 30*time.Minute))
				Expect(b10).To(BeNumerically("<=", 45*time.Minute))
			})

			It("should retry candidate deployment on BUILD_FAILED", func() {
				name := "retry-candidate-build-failed"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: testEnvName,
						CandidateDeployment: &baseten.Deployment{
							ID: "cand-123", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusBuildFailed,
						},
						AutoscalingSettings: testAutoscalingSettings(),
					}, nil
				}
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "cand-123", baseten.DeploymentStatusBuildFailed, nil
				}

				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					Expect(deploymentID).To(Equal("cand-123"))
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(retryCalled).To(BeTrue())

				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("DeploymentRetried")))

				status := getModelStatus(name)
				Expect(status.FirstDeploymentFailureTime).NotTo(BeNil())
				Expect(status.DeploymentRetryCount).To(Equal(int32(1)))
				Expect(status.NextRetryTime).NotTo(BeNil())
			})

			It("should return TerminalError when retry deadline exceeded for candidate", func() {
				name := "retry-candidate-exhausted"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				// Set firstDeploymentFailureTime to 3 hours ago (past 2h deadline)
				past := metav1.NewTime(time.Now().Add(-3 * time.Hour))
				model.Status.FirstDeploymentFailureTime = &past
				model.Status.CandidateDeploymentID = "cand-123"
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: testEnvName,
						CandidateDeployment: &baseten.Deployment{
							ID: "cand-123", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusBuildFailed,
						},
						AutoscalingSettings: testAutoscalingSettings(),
					}, nil
				}

				_, err := reconcileByName(name)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("retries exhausted"))

				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("DeploymentRetryExhausted")))
			})

			It("should not retry BUILD_STOPPED", func() {
				name := "retry-build-stopped-skip"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: testEnvName,
						CandidateDeployment: &baseten.Deployment{
							ID: "cand-123", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusBuildStopped,
						},
						AutoscalingSettings: testAutoscalingSettings(),
					}, nil
				}

				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					Fail("should not call RetryDeployment for BUILD_STOPPED")
					return nil, nil
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("BUILD_STOPPED"))
			})

			It("should retry source deployment on FAILED", func() {
				name := "retry-source-failed"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusFailed, nil
				}

				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					Expect(deploymentID).To(Equal(testSourceDepID))
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(retryCalled).To(BeTrue())
			})

			It("should retry source deployment on BUILD_FAILED", func() {
				name := "retry-source-build-failed"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusBuildFailed, nil
				}

				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(retryCalled).To(BeTrue())
			})

			It("should retry source deployment on DEPLOY_FAILED", func() {
				name := "retry-source-deploy-failed"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusDeployFailed, nil
				}

				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
				Expect(retryCalled).To(BeTrue())
			})

			It("should handle retry API returning retried=false", func() {
				name := "retry-declined"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusFailed, nil
				}
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					return &baseten.RetryResponse{Retried: false, Reason: "deployment not retryable"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("DeploymentRetryFailed")))
			})

			It("should handle retry API HTTP error", func() {
				name := "retry-api-error"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusFailed, nil
				}
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					return nil, fmt.Errorf("connection refused")
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring("DeploymentRetryFailed")))
			})

			It("should skip retry when backoff has not elapsed", func() {
				name := "retry-backoff-skip"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				// Set nextRetryTime to 5 minutes from now
				future := metav1.NewTime(time.Now().Add(5 * time.Minute))
				past := metav1.NewTime(time.Now().Add(-30 * time.Minute))
				model.Status.NextRetryTime = &future
				model.Status.FirstDeploymentFailureTime = &past
				model.Status.DeploymentRetryCount = 2
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusFailed, nil
				}
				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(retryCalled).To(BeFalse(), "should not call retry API during backoff")
				// Should requeue for the remaining backoff time (approximately 5 minutes)
				Expect(result.RequeueAfter).To(BeNumerically(">", 4*time.Minute))
				Expect(result.RequeueAfter).To(BeNumerically("<=", 5*time.Minute))
			})

			It("should skip retry when deployment is no longer in failed state", func() {
				name := "retry-concurrency-guard"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				// FindDeploymentIDByName initially returns FAILED (from validateSourceDeployment),
				// then BUILDING on the concurrency guard check
				callCount := 0
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					callCount++
					if callCount == 1 {
						return testSourceDepID, baseten.DeploymentStatusFailed, nil
					}
					return testSourceDepID, baseten.DeploymentStatusBuilding, nil
				}
				retryCalled := false
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					retryCalled = true
					return &baseten.RetryResponse{Retried: true}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(retryCalled).To(BeFalse(), "should not retry when deployment is already BUILDING")
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))
			})

			It("should clear all retry state on ACTIVE status", func() {
				name := "retry-clear-all-on-active"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				// Set retry state
				past := metav1.NewTime(time.Now().Add(-1 * time.Hour))
				future := metav1.NewTime(time.Now().Add(5 * time.Minute))
				model.Status.FirstDeploymentFailureTime = &past
				model.Status.DeploymentRetryCount = 3
				model.Status.NextRetryTime = &future
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				status := getModelStatus(name)
				Expect(status.FirstDeploymentFailureTime).To(BeNil(), "should be cleared on ACTIVE")
				Expect(status.DeploymentRetryCount).To(Equal(int32(0)), "should be cleared on ACTIVE")
				Expect(status.NextRetryTime).To(BeNil(), "should be cleared on ACTIVE")
			})

			It("should preserve firstDeploymentFailureTime on subsequent failures", func() {
				name := "retry-preserve-failure-time"
				model := newTestModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				// Set failure time to 1 hour ago
				past := metav1.NewTime(time.Now().Add(-1 * time.Hour))
				model.Status.FirstDeploymentFailureTime = &past
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testSourceDepID, baseten.DeploymentStatusFailed, nil
				}
				mockClient.RetryDeploymentFunc = func(ctx context.Context, modelID, deploymentID string) (*baseten.RetryResponse, error) {
					return &baseten.RetryResponse{Retried: true}, nil
				}

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.FirstDeploymentFailureTime).NotTo(BeNil())
				// Should be approximately 1 hour ago, not reset to now
				Expect(time.Since(status.FirstDeploymentFailureTime.Time)).To(BeNumerically(">", 50*time.Minute))
			})
		})

		Describe("Orphan Deployment Cleanup", func() {
			const cleanupSourceDep = "img-1.0-wgt-1.0-p-1.3"

			mockCleanupDeps := func(deployments []baseten.DeploymentDetail, environments []baseten.Environment) {
				mockClient.ListDeploymentsFunc = func(ctx context.Context, modelID string) ([]baseten.DeploymentDetail, error) {
					return deployments, nil
				}
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return environments, nil
				}
			}

			It("should skip cleanup when neither scaleIn nor deleteStale is enabled", func() {
				name := "cleanup-skip-no-ops"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					// Both scaleToZero and delete default to nil (disabled)
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)
				listCalled := false
				mockClient.ListDeploymentsFunc = func(ctx context.Context, modelID string) ([]baseten.DeploymentDetail, error) {
					listCalled = true
					return nil, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(listCalled).To(BeFalse(), "should not list deployments when no cleanup operations are enabled")
			})

			It("should skip cleanup when intervalMinutes is not set", func() {
				name := "cleanup-skip-no-interval"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero: ptr(true),
					// IntervalMinutes intentionally nil
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 2},
					nil,
				)
				listCalled := false
				mockClient.ListDeploymentsFunc = func(ctx context.Context, modelID string) ([]baseten.DeploymentDetail, error) {
					listCalled = true
					return nil, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(listCalled).To(BeFalse(), "ListDeployments should not be called when intervalMinutes is nil")
			})

			It("should skip cleanup when interval has not elapsed", func() {
				name := "cleanup-skip-interval"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					IntervalMinutes: ptr(int32(60)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				// Set lastCleanupTime to now so interval hasn't elapsed
				now := metav1.Now()
				model.Status.LastCleanupTime = &now
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 2},
					nil,
				)
				listCalled := false
				mockClient.ListDeploymentsFunc = func(ctx context.Context, modelID string) ([]baseten.DeploymentDetail, error) {
					listCalled = true
					return nil, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(listCalled).To(BeFalse(), "ListDeployments should not be called when interval hasn't elapsed")
			})

			It("should scale in orphan deployments with non-zero min_replica", func() {
				name := "cleanup-scale-in"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 2},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2025-01-01T00:00:00Z"},
						{ID: "source-dep", Name: testSourceDep, Status: "ACTIVE", CreatedAt: "2025-01-10T00:00:00Z"},
						{ID: "orphan-with-replicas", Name: "img-old-wgt-old-p-old", Status: "ACTIVE", CreatedAt: "2025-01-05T00:00:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 2}},
						{ID: "orphan-already-zero", Name: "img-old2-wgt-old-p-old", Status: "SCALED_TO_ZERO", CreatedAt: "2025-01-04T00:00:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
					},
					[]baseten.Environment{
						{
							Name:              testEnvName,
							CurrentDeployment: &baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123"},
						},
					},
				)

				scaledIDs := []string{}
				mockClient.UpdateDeploymentAutoscalingFunc = func(ctx context.Context, modelID, depID string, minReplica int32) error {
					scaledIDs = append(scaledIDs, depID)
					Expect(minReplica).To(Equal(int32(0)))
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				// Only orphan-with-replicas should be scaled, orphan-already-zero should be skipped
				Expect(scaledIDs).To(ConsistOf("orphan-with-replicas"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("OrphanDeploymentsScaledIn")))

				status := getModelStatus(name)
				Expect(status.LastCleanupTime).NotTo(BeNil())
			})

			It("should delete INACTIVE and terminal failure stale orphans respecting minToKeep", func() {
				name := "cleanup-delete-stale"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(7)),
					MinToKeep:       ptr(int32(1)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 2},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2026-02-16T00:00:00Z"},
						{ID: "orphan-new", Name: "img-new-wgt-new-p-new", Status: "INACTIVE", CreatedAt: "2026-02-15T00:00:00Z"},
						{ID: "orphan-old-inactive", Name: "img-old1-wgt-old-p-old", Status: "INACTIVE", CreatedAt: "2025-12-01T00:00:00Z"},
						{ID: "orphan-old-scaled", Name: "img-old2-wgt-old-p-old", Status: "SCALED_TO_ZERO", CreatedAt: "2025-11-01T00:00:00Z"},
						{ID: "orphan-old-failed", Name: "img-old4-wgt-old-p-old", Status: "FAILED", CreatedAt: "2025-11-15T00:00:00Z"},
						{ID: "orphan-oldest", Name: "img-old3-wgt-old-p-old", Status: "INACTIVE", CreatedAt: "2025-10-01T00:00:00Z"},
					},
					[]baseten.Environment{
						{
							Name:              testEnvName,
							CurrentDeployment: &baseten.Deployment{ID: "current-dep"},
						},
					},
				)

				deletedIDs := []string{}
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deletedIDs = append(deletedIDs, depID)
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				// Sorted by created_at desc: orphan-new, orphan-old-inactive, orphan-old-failed, orphan-old-scaled, orphan-oldest
				// orphan-new (index 0) → kept by minToKeep=1
				// orphan-old-inactive (index 1) → eligible, INACTIVE, old → deleted
				// orphan-old-failed (index 2) → eligible, FAILED (terminal), old → deleted
				// orphan-old-scaled (index 3) → eligible, but SCALED_TO_ZERO → skipped
				// orphan-oldest (index 4) → eligible, INACTIVE, old → deleted
				Expect(deletedIDs).To(ConsistOf("orphan-old-inactive", "orphan-old-failed", "orphan-oldest"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("OrphanDeploymentsDeleted")))
			})

			It("should delete all terminal failure statuses (FAILED, DEPLOY_FAILED, BUILD_FAILED, BUILD_STOPPED)", func() {
				name := "cleanup-delete-terminal"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(7)),
					MinToKeep:       ptr(int32(0)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2026-02-16T00:00:00Z"},
						{ID: "orphan-failed", Name: "img-f1-wgt-1-p-1", Status: "FAILED", CreatedAt: "2025-01-01T00:00:00Z"},
						{ID: "orphan-deploy-failed", Name: "img-f2-wgt-1-p-1", Status: "DEPLOY_FAILED", CreatedAt: "2025-01-02T00:00:00Z"},
						{ID: "orphan-build-failed", Name: "img-f3-wgt-1-p-1", Status: "BUILD_FAILED", CreatedAt: "2025-01-03T00:00:00Z"},
						{ID: "orphan-build-stopped", Name: "img-f4-wgt-1-p-1", Status: "BUILD_STOPPED", CreatedAt: "2025-01-04T00:00:00Z"},
						{ID: "orphan-deploying", Name: "img-f5-wgt-1-p-1", Status: "DEPLOYING", CreatedAt: "2025-01-05T00:00:00Z"},
						{ID: "orphan-building", Name: "img-f6-wgt-1-p-1", Status: "BUILDING", CreatedAt: "2025-01-06T00:00:00Z"},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
					},
				)

				deletedIDs := []string{}
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deletedIDs = append(deletedIDs, depID)
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				// All 4 terminal failure statuses should be deleted (old enough, minToKeep=0)
				// DEPLOYING and BUILDING should NOT be deleted (not INACTIVE or terminal)
				Expect(deletedIDs).To(ConsistOf("orphan-failed", "orphan-deploy-failed", "orphan-build-failed", "orphan-build-stopped"))
			})

			It("should not delete orphans when all are within deleteAfterDays", func() {
				name := "cleanup-no-delete-young"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(30)),
					MinToKeep:       ptr(int32(0)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)

				recentOrphan := time.Now().Add(-20 * 24 * time.Hour).UTC().Format(time.RFC3339)
				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: recentOrphan},
						{ID: "orphan-recent", Name: "img-recent-wgt-1-p-1", Status: "INACTIVE", CreatedAt: recentOrphan},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
					},
				)

				deleteCalled := false
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deleteCalled = true
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(deleteCalled).To(BeFalse())
			})

			It("should use days (not minutes/hours) for deleteAfterDays cutoff boundary", func() {
				// Validates that deleteAfterDays=30 means 30 calendar days, not 30 minutes or 30 hours.
				// Uses time.Now()-relative timestamps to make this test deterministic.
				name := "cleanup-stale-days-boundary"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(30)),
					MinToKeep:       ptr(int32(0)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)

				now := time.Now()
				// 29 days ago — should NOT be deleted (within deleteAfterDays=30)
				twentyNineDaysAgo := now.AddDate(0, 0, -29).Format(time.RFC3339)
				// 31 days ago — should be deleted (exceeds deleteAfterDays=30)
				thirtyOneDaysAgo := now.AddDate(0, 0, -31).Format(time.RFC3339)
				// 2 hours ago — should NOT be deleted (very recent)
				twoHoursAgo := now.Add(-2 * time.Hour).Format(time.RFC3339)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: now.Format(time.RFC3339)},
						{ID: "test-orphan-29d", Name: "img-29d-wgt-1-p-1", Status: "INACTIVE", CreatedAt: twentyNineDaysAgo},
						{ID: "test-orphan-31d", Name: "img-31d-wgt-1-p-1", Status: "INACTIVE", CreatedAt: thirtyOneDaysAgo},
						{ID: "test-orphan-2h", Name: "img-2h-wgt-1-p-1", Status: "INACTIVE", CreatedAt: twoHoursAgo},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
					},
				)

				deletedIDs := []string{}
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deletedIDs = append(deletedIDs, depID)
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				// Only the 31-day-old orphan should be deleted
				Expect(deletedIDs).To(ConsistOf("test-orphan-31d"))
			})

			It("should never treat is_production or is_development deployments as orphans", func() {
				name := "cleanup-protect-flags"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2026-02-16T00:00:00Z"},
						{ID: "prod-flag", Name: "img-prod-wgt-1-p-1", Status: "ACTIVE", CreatedAt: "2026-02-10T00:00:00Z",
							IsProduction: true, AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 2}},
						{ID: "dev-flag", Name: "img-dev-wgt-1-p-1", Status: "ACTIVE", CreatedAt: "2026-02-09T00:00:00Z",
							IsDevelopment: true, AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1}},
						{ID: "real-orphan", Name: "img-orphan-wgt-1-p-1", Status: "ACTIVE", CreatedAt: "2026-02-08T00:00:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1}},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
					},
				)

				scaledIDs := []string{}
				mockClient.UpdateDeploymentAutoscalingFunc = func(ctx context.Context, modelID, depID string, minReplica int32) error {
					scaledIDs = append(scaledIDs, depID)
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				// prod-flag and dev-flag should be protected despite not being in env or matching source
				Expect(scaledIDs).To(ConsistOf("real-orphan"))
			})

			It("should protect deployments in candidate slots across environments", func() {
				name := "cleanup-protect-candidate"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2026-02-16T00:00:00Z"},
						{ID: "staging-candidate", Name: "img-staging-wgt-1-p-1", Status: "DEPLOYING", CreatedAt: "2026-02-15T00:00:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1}},
						{ID: "real-orphan", Name: "img-orphan-wgt-1-p-1", Status: "ACTIVE", CreatedAt: "2026-02-10T00:00:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1}},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
						{Name: "staging", CandidateDeployment: &baseten.Deployment{ID: "staging-candidate"}},
					},
				)

				scaledIDs := []string{}
				mockClient.UpdateDeploymentAutoscalingFunc = func(ctx context.Context, modelID, depID string, minReplica int32) error {
					scaledIDs = append(scaledIDs, depID)
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				// staging-candidate should be protected, only real-orphan should be scaled
				Expect(scaledIDs).To(ConsistOf("real-orphan"))
			})

			It("should skip deletion when deleteAfterDays or minToKeep is nil", func() {
				name := "cleanup-skip-nil-params"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(7)),
					// MinToKeep intentionally nil
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2026-02-16T00:00:00Z"},
						{ID: "orphan-old", Name: "img-old-wgt-1-p-1", Status: "INACTIVE", CreatedAt: "2025-01-01T00:00:00Z"},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
					},
				)

				deleteCalled := false
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deleteCalled = true
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))
				Expect(deleteCalled).To(BeFalse(), "delete should be skipped when minToKeep is nil")
			})

			It("should correctly classify orphans with multi-env multi-version deployments", func() {
				// This test models a realistic scenario: 4 environments, 2 deployment versions (p-1.2 and p-1.3),
				// many old promoted copies. The CR manages production with source p-1.3.
				name := "cleanup-multi-env"
				model := newTestModel(name)
				model.Spec.SourceDeploymentName = cleanupSourceDep
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(30)),
					MinToKeep:       ptr(int32(2)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return &baseten.Environment{
						Name: "production",
						CurrentDeployment: &baseten.Deployment{
							ID: "test-dep-prod-current", Name: "img-1.0-wgt-1.0-p-1.3.1770676206",
							Status: baseten.DeploymentStatusScaledToZero,
						},
						AutoscalingSettings: testAutoscalingSettings(),
					}, nil
				}

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						// Environment-protected: current deployments across 4 envs
						{ID: "test-dep-staging-current", Name: "img-1.0-wgt-1.0-p-1.2.1771285997", Status: "SCALED_TO_ZERO", CreatedAt: "2026-02-16T23:53:17Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-dep-prod-current", Name: "img-1.0-wgt-1.0-p-1.3.1770676206", Status: "SCALED_TO_ZERO", CreatedAt: "2026-02-09T22:30:05Z",
							IsProduction: true, AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-dep-test-env-current", Name: "img-1.0-wgt-1.0-p-1.2.1770674083", Status: "SCALED_TO_ZERO", CreatedAt: "2026-02-09T21:54:44Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-dep-dev-current", Name: "img-1.0-wgt-1.0-p-1.2", Status: "SCALED_TO_ZERO", CreatedAt: "2026-01-12T23:35:08Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						// Source prefix-protected (matches img-1.0-wgt-1.0-p-1.3)
						{ID: "test-dep-source-original", Name: cleanupSourceDep, Status: "SCALED_TO_ZERO", CreatedAt: "2026-01-12T23:40:29Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-dep-source-promoted-old", Name: "img-1.0-wgt-1.0-p-1.3.1768582860", Status: "INACTIVE", CreatedAt: "2026-01-16T17:01:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						// Orphans: old p-1.2 promoted copies not in any env and not matching p-1.3 prefix
						{ID: "test-orphan-p12-recent", Name: "img-1.0-wgt-1.0-p-1.2.1769590891", Status: "INACTIVE", CreatedAt: "2026-01-28T09:01:31Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-orphan-p12-mid", Name: "img-1.0-wgt-1.0-p-1.2.1769178296", Status: "INACTIVE", CreatedAt: "2026-01-23T14:24:56Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-orphan-p12-old", Name: "img-1.0-wgt-1.0-p-1.2.1768354305", Status: "INACTIVE", CreatedAt: "2026-01-14T01:31:44Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
						{ID: "test-orphan-p10-ancient", Name: "img-1.0-wgt-1.0-p-1.0", Status: "INACTIVE", CreatedAt: "2026-01-12T23:15:04Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0}},
					},
					[]baseten.Environment{
						{Name: "production", CurrentDeployment: &baseten.Deployment{ID: "test-dep-prod-current"}},
						{Name: "dev", CurrentDeployment: &baseten.Deployment{ID: "test-dep-dev-current"}},
						{Name: "staging", CurrentDeployment: &baseten.Deployment{ID: "test-dep-staging-current"}},
						{Name: "testenv", CurrentDeployment: &baseten.Deployment{ID: "test-dep-test-env-current"}},
					},
				)

				deletedIDs := []string{}
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deletedIDs = append(deletedIDs, depID)
					return nil
				}
				mockClient.UpdateDeploymentAutoscalingFunc = func(ctx context.Context, modelID, depID string, minReplica int32) error {
					return nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				// Orphan pool (sorted newest first, with prefix-match INACTIVE variants
				// now included): test-orphan-p12-recent and -mid kept by minToKeep=2;
				// the other three are candidates. Deletion order is non-prefix first
				// (oldest→newest), then prefix+env=null.
				Expect(deletedIDs).To(Equal([]string{
					"test-orphan-p10-ancient",      // non-prefix, oldest
					"test-orphan-p12-old",          // non-prefix
					"test-dep-source-promoted-old", // prefix-match last
				}))
			})

			It("should delete non-prefix orphans before prefix-match orphans", func() {
				// Locks in the deletion ordering invariant: non-prefix deleted
				// first, then prefix-match same-source variants. minToKeep=0 so
				// both candidates are eligible; assertion is on order, not set.
				name := "cleanup-order-nonprefix-first"
				model := newTestModel(name)
				model.Spec.SourceDeploymentName = cleanupSourceDep
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(1)),
					MinToKeep:       ptr(int32(0)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: "img-1.0-wgt-1.0-p-1.3.999", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "nonprefix-stale", Name: "img-1.0-wgt-1.0-p-1.0", Status: "INACTIVE", CreatedAt: "2025-01-01T00:00:00Z"},
						{ID: "prefix-stale", Name: "img-1.0-wgt-1.0-p-1.3.111", Status: "INACTIVE", CreatedAt: "2025-01-01T00:00:00Z"},
					},
					[]baseten.Environment{{Name: "production", CurrentDeployment: &baseten.Deployment{ID: "current-dep"}}},
				)

				deletedIDs := []string{}
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deletedIDs = append(deletedIDs, depID)
					return nil
				}

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deletedIDs).To(Equal([]string{"nonprefix-stale", "prefix-stale"}),
					"non-prefix must be deleted before prefix-match")
			})

			It("should protect prefix-match INACTIVE orphans with populated environment field", func() {
				// Defensive: if Baseten surfaces a populated `environment` field
				// on a deployment that isn't the env's current (legacy metadata),
				// we leave it alone even when INACTIVE and past cutoff.
				name := "cleanup-prefix-env-attached-protected"
				model := newTestModel(name)
				model.Spec.SourceDeploymentName = cleanupSourceDep
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(1)),
					MinToKeep:       ptr(int32(0)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: "img-1.0-wgt-1.0-p-1.3.999", Status: baseten.DeploymentStatusActive},
					nil,
				)

				envName := "staging"
				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "prefix-env-attached", Name: "img-1.0-wgt-1.0-p-1.3.111",
							Status: "INACTIVE", CreatedAt: "2025-01-01T00:00:00Z", Environment: &envName},
					},
					[]baseten.Environment{{Name: "production", CurrentDeployment: &baseten.Deployment{ID: "current-dep"}}},
				)

				deleteCalled := false
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deleteCalled = true
					return nil
				}

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deleteCalled).To(BeFalse(), "env-attached prefix-match variants must not be deleted")
			})

			It("should protect fresh ACTIVE prefix-match pushes not yet in any env", func() {
				// Original intent of the prefix-match skip: a freshly-pushed
				// same-source deployment that hasn't been promoted to an env
				// yet. Must not be deleted or scaled in.
				name := "cleanup-fresh-push-protected"
				model := newTestModel(name)
				model.Spec.SourceDeploymentName = cleanupSourceDep
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(1)),
					MinToKeep:       ptr(int32(0)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: "img-1.0-wgt-1.0-p-1.3.999", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "fresh-push", Name: cleanupSourceDep, Status: "ACTIVE",
							CreatedAt:           "2025-01-01T00:00:00Z",
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1}},
					},
					[]baseten.Environment{{Name: "production", CurrentDeployment: &baseten.Deployment{ID: "current-dep"}}},
				)

				deleteCalled := false
				scaleCalled := false
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deleteCalled = true
					return nil
				}
				mockClient.UpdateDeploymentAutoscalingFunc = func(ctx context.Context, modelID, depID string, minReplica int32) error {
					scaleCalled = true
					return nil
				}

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deleteCalled).To(BeFalse(), "fresh-push prefix-match must not be deleted")
				Expect(scaleCalled).To(BeFalse(), "fresh-push prefix-match must not be scaled in")
			})

			It("should be a no-op when minToKeep exceeds total orphan count", func() {
				// Edge case: protectedCount clamps to len(orphans). Even an
				// ancient INACTIVE deployment past the cutoff stays put when
				// minToKeep is high enough.
				name := "cleanup-mink-exceeds-total"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					Delete:          ptr(true),
					DeleteAfterDays: ptr(int32(1)),
					MinToKeep:       ptr(int32(5)),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".999", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "orphan-1", Name: "img-old-wgt-1-p-1", Status: "INACTIVE", CreatedAt: "2024-01-01T00:00:00Z"},
						{ID: "orphan-2", Name: "img-older-wgt-1-p-1", Status: "INACTIVE", CreatedAt: "2024-02-01T00:00:00Z"},
						{ID: "orphan-3", Name: "img-oldest-wgt-1-p-1", Status: "INACTIVE", CreatedAt: "2024-03-01T00:00:00Z"},
					},
					[]baseten.Environment{{Name: "production", CurrentDeployment: &baseten.Deployment{ID: "current-dep"}}},
				)

				deleteCalled := false
				mockClient.DeleteDeploymentFunc = func(ctx context.Context, modelID, depID string) error {
					deleteCalled = true
					return nil
				}

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(deleteCalled).To(BeFalse(), "minToKeep=5 exceeds total=3, nothing should be deleted")
			})

			It("should handle no orphans gracefully", func() {
				name := "cleanup-no-orphans"
				model := newTestModel(name)
				model.Spec.OrphanDeploymentCleanup = &modelsv1alpha1.OrphanDeploymentCleanupConfig{
					ScaleToZero:     ptr(true),
					IntervalMinutes: ptr(int32(10)),
				}
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{ID: "current-dep", Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive},
					nil,
				)

				mockCleanupDeps(
					[]baseten.DeploymentDetail{
						{ID: "current-dep", Name: testSourceDep + ".123", Status: "ACTIVE", CreatedAt: "2026-02-16T00:00:00Z"},
					},
					[]baseten.Environment{
						{Name: testEnvName, CurrentDeployment: &baseten.Deployment{ID: "current-dep"}},
					},
				)

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				status := getModelStatus(name)
				Expect(status.LastCleanupTime).NotTo(BeNil())
			})
		})

		Describe("TrussConfig: Deployment via truss push", func() {
			newTrussConfigModel := func(name string) *modelsv1alpha1.BasetenModel {
				return &modelsv1alpha1.BasetenModel{
					ObjectMeta: metav1.ObjectMeta{
						Name:       name,
						Namespace:  "default",
						Finalizers: []string{modelsv1alpha1.FinalizerName},
					},
					Spec: modelsv1alpha1.BasetenModelSpec{
						ModelName: testModelName,
						TrussConfig: &modelsv1alpha1.TrussConfig{
							PythonVersion: "py312",
							Resources:     modelsv1alpha1.TrussResources{Accelerator: "H100:1"},
							BaseImage:     modelsv1alpha1.TrussBaseImage{Image: "test:latest"},
						},
						Environment: modelsv1alpha1.EnvironmentConfig{
							Name: testEnvName,
							Autoscaling: &modelsv1alpha1.AutoscalingConfig{
								MinReplicas:       ptr(int32(0)),
								MaxReplicas:       ptr(int32(5)),
								ConcurrencyTarget: ptr(int32(10)),
							},
						},
					},
				}
			}

			It("serializes ML environment creation until the first push is visible", func() {
				reconciler.BasetenProfile = mlProfile
				first := newTrussConfigModel("ml-bootstrap")
				first.Spec.ModelName = "ml-v1-bootstrap" + mlSuffix
				second := first.DeepCopy()
				second.Name += "-other"
				second.Spec.Environment.Name = "other"
				defer cleanupModel(first.Name)
				defer cleanupModel(second.Name)
				Expect(k8sClient.Create(ctx, second)).To(Succeed())
				mockClient.FindModelIDByNameFunc = func(context.Context, string, string) (string, error) {
					// A second worker arrives before the first has reserved the push.
					mockClient.FindModelIDByNameFunc = nil
					result, err := reconcileByName(second.Name)
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(BeNumerically(">", 0))
					return "", nil
				}
				var calls atomic.Int32
				release := make(chan struct{})
				mockPusher.PushFromConfigFunc = func(context.Context, []byte, []byte, string, string, string, string) (*truss.PushResult, error) {
					calls.Add(1)
					<-release
					return &truss.PushResult{ModelID: testModelID}, nil
				}
				_, err := reconcileModel(first)
				Expect(err).NotTo(HaveOccurred())
				mockClient.FindModelIDByNameFunc = func(context.Context, string, string) (string, error) { return "", nil }
				result, err := reconcileByName(second.Name)
				close(release)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(BeNumerically(">", 0))
				Expect(getModelStatus(second.Name).DeploymentStatus).To(Equal(statusPending))
				Expect(getModelStatus(second.Name).TrussPushStatus).To(BeEmpty())
				Eventually(func() string { return getModelStatus(first.Name).ModelID }).Should(Equal(testModelID))
				// An eventually consistent name lookup still misses the newly pinned model.
				_, err = reconcileByName(second.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(second.Name).TrussPushStatus).To(BeEmpty())
				mockModelFound()
				mockClient.FindDeploymentIDByNameFunc = func(context.Context, string, string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockEnvWithSettings(&baseten.Deployment{Name: getModelStatus(first.Name).SourceDeploymentName, Status: baseten.DeploymentStatusActive}, nil)
				_, err = reconcileByName(second.Name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(second.Name).ModelID).To(Equal(testModelID))
				Expect(calls.Load()).To(Equal(int32(1)))
			})

			It("ignores callbacks from a replaced CR and rejects an ML push that changes the pinned ID", func() {
				reconciler.BasetenProfile = mlProfile
				m := newTrussConfigModel("ml-late-push")
				m.Spec.ModelName = "ml-v1-late" + mlSuffix
				defer cleanupModel(m.Name)
				Expect(k8sClient.Create(ctx, m)).To(Succeed())
				m.Status.ModelID = testModelID
				m.Status.TrussPushStatus = statusTrussPushing
				m.Status.TrussPushTime = ptr(metav1.Now())
				Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
				old := m.DeepCopy()
				old.UID = "replaced"
				reconciler.updatePushStatus(old, &truss.PushResult{ModelID: testModelID}, nil)
				reconciler.updatePushStatus(old, nil, fmt.Errorf("old failure"))
				Expect(getModelStatus(m.Name).TrussPushStatus).To(Equal(statusTrussPushing))
				reconciler.updatePushStatus(m, &truss.PushResult{ModelID: "wrong"}, nil)
				s := getModelStatus(m.Name)
				Expect(s.ModelID).To(Equal(testModelID))
				Expect(s.TrussPushStatus).To(Equal(statusTrussPushFailed))
			})

			It("should preserve BDN sources through Kubernetes admission", func() {
				name := "truss-bdn-admission"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)
				model.Spec.TrussConfig.Weights = []modelsv1alpha1.TrussWeightSource{
					{Source: "gs://models/base/", MountLocation: "/weights/model", Auth: &modelsv1alpha1.TrussWeightAuth{AuthMethod: "CUSTOM_SECRET", AuthSecretName: "gcs-reader"}, IgnorePatterns: []string{"*.pt"}},
					{Source: "hf://org/draft@revision", MountLocation: "/weights/draft", AllowPatterns: []string{"*.safetensors"}},
				}
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				stored := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, stored)).To(Succeed())
				Expect(stored.Spec.TrussConfig.Weights).To(Equal(model.Spec.TrussConfig.Weights))
			})

			It("should launch async push and requeue when trussConfig is specified", func() {
				name := "truss-push-and-promote"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", nil // Not found — triggers push
				}

				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					Expect(modelName).To(Equal(testModelName))
					Expect(deploymentName).To(HavePrefix("depl-"))
					return &truss.PushResult{ModelID: testModelID, DeploymentID: "new-dep-id"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10*time.Second), "should requeue quickly to check push result")

				// Check status before waiting for goroutine — reconcile sets TRUSS_PUSHING synchronously
				status := getModelStatus(name)
				Expect(status.TrussConfigHash).NotTo(BeEmpty())
				Expect(drainEvents()).To(ContainElement(ContainSubstring(EventTrussPushStarted)))

				// Async push runs in background — give it a moment
				Eventually(pushCalled.Load, 2*time.Second, 100*time.Millisecond).Should(BeTrue(), "async push should be called")
			})

			// pushedEnvironment reconciles a fresh trussConfig CR whose deployment does not
			// exist yet and returns the environment the pusher was asked to deploy into.
			pushedEnvironment := func(name string) string {
				model := newTrussConfigModel(name)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", nil
				}
				pushed := make(chan string, 1)
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushed <- environment
					return &truss.PushResult{ModelID: testModelID, DeploymentID: "env-dep"}, nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				var environment string
				Eventually(pushed, 2*time.Second).Should(Receive(&environment))
				return environment
			}

			It("should push into the environment when it already exists", func() {
				name := "truss-push-into-environment"
				defer cleanupModel(name)
				mockModelFound()
				mockEnvWithSettings(nil, nil)

				Expect(pushedEnvironment(name)).To(Equal(testEnvName))
			})

			It("should push a standalone deployment when the environment does not exist yet", func() {
				name := "truss-push-environment-missing"
				defer cleanupModel(name)
				mockModelFound()
				mockClient.GetEnvironmentFunc = func(ctx context.Context, modelID, envName string) (*baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 404, Message: "environment not found"}
				}

				Expect(pushedEnvironment(name)).To(BeEmpty(), "the environment is created after the push, so the push must stay standalone")
			})

			It("should push a standalone deployment when the model does not exist yet", func() {
				name := "truss-push-model-missing"
				defer cleanupModel(name)
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				// GetEnvironmentFunc stays unset: without a model there is no environment to look up.

				Expect(pushedEnvironment(name)).To(BeEmpty())
			})

			// pushedTrussModel creates a trussConfig CR whose push already completed, so the
			// next reconcile takes the cached fast path straight to the environment check.
			pushedTrussModel := func(name string) string {
				model := newTrussConfigModel(name)
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				hash := truss.HashTrussConfig(model.Spec.TrussConfig, "")
				deploymentName := truss.DeploymentName(hash, model.Spec.TrussConfig.BaseImage.Image)
				model.Status.ModelID = testModelID
				model.Status.TrussConfigHash = hash
				model.Status.TrussPushStatus = statusTrussPushDone
				model.Status.SourceDeploymentName = deploymentName
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())
				return deploymentName
			}

			failOnPromote := func() {
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					Fail("Promote must not be called: Baseten promotes a deployment pushed into the environment itself")
					return nil, nil
				}
			}

			It("should report promoting, without promoting again, while the pushed deployment is the environment's candidate", func() {
				name := "truss-pushed-candidate"
				defer cleanupModel(name)
				deploymentName := pushedTrussModel(name)
				mockModelFound()
				candidate := &baseten.Deployment{ID: "cand-1", Name: deploymentName, Status: baseten.DeploymentStatusBuilding}
				mockEnvWithSettings(nil, candidate)
				failOnPromote()

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(statusPromoting))
				Expect(status.CandidateDeploymentName).To(Equal(deploymentName))
				// Our own promotion, not a foreign one blocking us: plain progress message, no PromotionBlocked event.
				Expect(status.Message).To(Equal(promotionMessage(nil, candidate)))
				Expect(drainEvents()).NotTo(ContainElement(ContainSubstring(EventPromotionBlocked)))
				Expect(getCondition(status.Conditions, "Ready").Status).To(Equal(metav1.ConditionFalse))
				Expect(getCondition(status.Conditions, "Progressing").Status).To(Equal(metav1.ConditionTrue))
			})

			It("should be steady state once the pushed deployment is the environment's current deployment", func() {
				name := "truss-pushed-current"
				defer cleanupModel(name)
				deploymentName := pushedTrussModel(name)
				mockModelFound()
				mockEnvWithSettings(&baseten.Deployment{ID: "cur-1", Name: deploymentName, Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 2}, nil)
				failOnPromote()

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5 * time.Minute))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusActive))
				Expect(status.ActiveDeploymentName).To(Equal(deploymentName))
				Expect(status.ActiveReplicaCount).To(Equal(int32(2)))
				Expect(getCondition(status.Conditions, "Ready").Status).To(Equal(metav1.ConditionTrue))
			})

			It("should push a CPU-only config with cpu/memory and no accelerator", func() {
				name := "truss-push-cpu-only"
				model := newTrussConfigModel(name)
				model.Spec.TrussConfig.Resources = modelsv1alpha1.TrussResources{
					CPU:    "2",
					Memory: "4Gi",
					UseGpu: ptr(false),
				}
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", nil
				}

				pushed := make(chan string, 1)
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					Expect(deploymentName).To(HavePrefix("depl-test-latest-"))
					pushed <- string(configYAML)
					return &truss.PushResult{ModelID: testModelID, DeploymentID: "cpu-dep-id"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))

				var configYAML string
				Eventually(pushed, 2*time.Second).Should(Receive(&configYAML))
				Expect(configYAML).NotTo(ContainSubstring("accelerator"))
				Expect(configYAML).To(ContainSubstring(`cpu: "2"`))
				Expect(configYAML).To(ContainSubstring("memory: 4Gi"))
				Expect(configYAML).To(ContainSubstring("use_gpu: false"))
			})

			It("should scope model lookup and truss push to spec.team", func() {
				name := "truss-push-team"
				model := newTrussConfigModel(name)
				model.Spec.Team = "Single Tenant (Evals)"
				defer cleanupModel(name)

				var lookupTeam string
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					lookupTeam = team
					return "", nil // not found yet: truss push creates it
				}
				pushedTeam := make(chan string, 1)
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushedTeam <- team
					return &truss.PushResult{ModelID: testModelID, DeploymentID: "team-dep"}, nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(lookupTeam).To(Equal("Single Tenant (Evals)"))
				Eventually(pushedTeam, 2*time.Second).Should(Receive(Equal("Single Tenant (Evals)")))
			})

			It("should return a zero Result when the deployment lookup fails", func() {
				name := "truss-dep-lookup-500"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", &baseten.APIError{StatusCode: 500, Message: "internal error"}
				}

				result, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(result.IsZero()).To(BeTrue(), "controller-runtime drops a Result returned with an error")
			})

			It("should invalidate cached modelID when FindDeploymentIDByName returns 404", func() {
				// Regression: previously, reconcileTrussDeployment swallowed the 404
				// into a nil error + requeue result, so the top-level Reconcile's
				// invalidateModelID check never fired. The cached (stale) modelID
				// stayed pinned and the operator retried against a dead ID forever.
				name := "truss-stale-modelid-404"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				// Pre-populate a stale cached modelID
				model.Status.ModelID = testModelID
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) { return "", nil }
				// Simulate Baseten returning 404 on GET /models/<id>/deployments —
				// which happens when the cached modelID no longer corresponds to
				// a live model (e.g., model recreated, migrated).
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", &baseten.APIError{StatusCode: 404, Message: `{"code": "NOT_FOUND", "message": "No Oracle matches the given query."}`}
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(time.Second), "should requeue quickly to re-resolve model ID")

				status := getModelStatus(name)
				Expect(status.ModelID).To(BeEmpty(), "cached model ID should be cleared")
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))
			})

			Describe("push failure backoff", func() {
				failingPush := func(calls *int32) {
					mockModelFound()
					mockEnvWithSettings(nil, nil)
					mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
						return "", "", nil
					}
					mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
						atomic.AddInt32(calls, 1)
						return nil, fmt.Errorf("truss push failed: API error (UNAUTHORIZED_ACCESS)")
					}
				}
				waitForFailure := func(name string, attempt int32) modelsv1alpha1.BasetenModelStatus {
					var status modelsv1alpha1.BasetenModelStatus
					Eventually(func(g Gomega) {
						status = getModelStatus(name)
						g.Expect(status.TrussPushStatus).To(Equal(statusTrussPushFailed))
						g.Expect(status.TrussPushFailureCount).To(Equal(attempt))
					}, 2*time.Second, 50*time.Millisecond).Should(Succeed())
					return status
				}

				It("should record the failure and not push again until the backoff elapses", func() {
					name := "truss-push-backoff"
					model := newTrussConfigModel(name)
					defer cleanupModel(name)
					var calls int32
					failingPush(&calls)

					_, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred())
					status := waitForFailure(name, 1)
					Expect(status.TrussPushLastError).To(ContainSubstring("UNAUTHORIZED_ACCESS"))
					Expect(status.TrussPushNextRetryTime).NotTo(BeNil())
					Expect(time.Until(status.TrussPushNextRetryTime.Time)).To(BeNumerically(">=", retryBaseInterval-time.Second))
					Expect(drainEvents()).To(ContainElement(And(ContainSubstring(EventTrussPushFailed), ContainSubstring("attempt 1"))))

					By("reconciling repeatedly during the backoff window")
					for range 5 {
						result, err := reconcileByName(name)
						Expect(err).NotTo(HaveOccurred())
						Expect(result.RequeueAfter).To(BeNumerically(">", time.Minute), "should wait for the backoff, not hot-loop")
					}
					Expect(atomic.LoadInt32(&calls)).To(Equal(int32(1)), "no new push during backoff")

					status = getModelStatus(name)
					Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
					Expect(status.Message).To(ContainSubstring("UNAUTHORIZED_ACCESS"))
					Expect(status.Message).To(ContainSubstring("next retry at"))
				})

				It("should retry after the backoff elapses and grow the attempt count", func() {
					name := "truss-push-backoff-retry"
					model := newTrussConfigModel(name)
					defer cleanupModel(name)
					var calls int32
					failingPush(&calls)

					_, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred())
					waitForFailure(name, 1)

					By("fast-forwarding past the retry time")
					m := &modelsv1alpha1.BasetenModel{}
					Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, m)).To(Succeed())
					past := metav1.NewTime(time.Now().Add(-time.Second))
					m.Status.TrussPushNextRetryTime = &past
					Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())

					_, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					status := waitForFailure(name, 2)
					Expect(atomic.LoadInt32(&calls)).To(Equal(int32(2)))
					Expect(time.Until(status.TrussPushNextRetryTime.Time)).To(BeNumerically(">=", 2*retryBaseInterval-time.Second), "backoff should double")
				})

				It("should push a changed config immediately and reset the failure count", func() {
					name := "truss-push-backoff-config-change"
					model := newTrussConfigModel(name)
					defer cleanupModel(name)
					var calls int32
					failingPush(&calls)

					_, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred())
					waitForFailure(name, 1)

					By("changing the image while still in backoff")
					m := &modelsv1alpha1.BasetenModel{}
					Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, m)).To(Succeed())
					m.Spec.TrussConfig.BaseImage.Image = "test:v2"
					Expect(k8sClient.Update(ctx, m)).To(Succeed())

					_, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Eventually(func() int32 { return atomic.LoadInt32(&calls) }, 2*time.Second).Should(Equal(int32(2)))
					waitForFailure(name, 1) // new config starts its own count
				})

				It("should clear failure state after a successful push", func() {
					name := "truss-push-backoff-recover"
					model := newTrussConfigModel(name)
					defer cleanupModel(name)
					var calls int32
					failingPush(&calls)

					_, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred())
					waitForFailure(name, 1)

					m := &modelsv1alpha1.BasetenModel{}
					Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, m)).To(Succeed())
					past := metav1.NewTime(time.Now().Add(-time.Second))
					m.Status.TrussPushNextRetryTime = &past
					Expect(k8sClient.Status().Update(ctx, m)).To(Succeed())
					mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
						return &truss.PushResult{ModelID: testModelID, DeploymentID: "ok"}, nil
					}

					_, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Eventually(func(g Gomega) {
						s := getModelStatus(name)
						g.Expect(s.TrussPushStatus).To(Equal(statusTrussPushDone))
						g.Expect(s.TrussPushFailureCount).To(BeZero())
						g.Expect(s.TrussPushNextRetryTime).To(BeNil())
						g.Expect(s.TrussPushLastError).To(BeEmpty())
					}, 2*time.Second, 50*time.Millisecond).Should(Succeed())
				})
			})

			It("should emit TrussPushCompleted when deployment appears after push", func() {
				name := "truss-push-completed-event"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				// Pre-set status to simulate a previous push in flight
				mockModelFound()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil // Deployment now exists
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "promoted-123", Name: "depl-test.123", Status: "DEPLOYING"}, nil
				}
				mockEnvWithSettings(nil, nil)

				// Create model and manually set push status to PUSHING
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.TrussPushStatus = statusTrussPushing
				model.Status.SourceDeploymentName = "depl-test-placeholder"
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				Expect(drainEvents()).To(ContainElement(ContainSubstring(EventTrussPushCompleted)))
			})

			It("should skip push when deployment already exists", func() {
				name := "truss-skip-existing"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil // Already exists
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "promoted-123", Name: "depl-test.123", Status: "DEPLOYING"}, nil
				}
				mockEnvWithSettings(nil, nil)

				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					return nil, fmt.Errorf("should not be called")
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(pushCalled.Load()).To(BeFalse(), "push should be skipped when deployment exists")

				status := getModelStatus(name)
				Expect(status.TrussPushStatus).To(Equal(statusTrussPushDone))
				Expect(status.TrussConfigHash).NotTo(BeEmpty())
			})

			It("should requeue and retry when async push fails", func() {
				name := "truss-push-fail"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return "", "", nil // Not found — push will fail, next reconcile retries
				}

				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					return nil, fmt.Errorf("upload failed: connection timeout")
				}

				// First reconcile launches async push and requeues
				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred(), "async push failure should not return error")
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))

				status := getModelStatus(name)
				Expect(status.TrussConfigHash).NotTo(BeEmpty())
				Expect(drainEvents()).To(ContainElement(ContainSubstring(EventTrussPushStarted)))
			})

			It("should read setup script from ConfigMap", func() {
				name := "truss-configmap-setup"
				model := newTrussConfigModel(name)
				model.Spec.TrussConfig.SetupScript = &modelsv1alpha1.SetupScriptSource{
					ConfigMapRef: &modelsv1alpha1.ConfigMapKeyRef{
						Name: "test-setup-script",
						Key:  "setup.sh",
					},
				}
				defer cleanupModel(name)

				// Create the ConfigMap
				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: "test-setup-script", Namespace: "default"},
					Data:       map[string]string{"setup.sh": "#!/bin/bash\necho hello"},
				}
				Expect(k8sClient.Create(ctx, cm)).To(Succeed())
				defer func() { _ = k8sClient.Delete(ctx, cm) }()

				mockModelFound()
				findCalls := 0
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					findCalls++
					if findCalls <= 1 {
						return "", "", nil // Not found in reconcileTrussDeployment
					}
					return testDeploymentID, baseten.DeploymentStatusActive, nil // Found in validateSourceDeployment
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "promoted-123", Name: "depl-test.123", Status: "DEPLOYING"}, nil
				}
				mockEnvWithSettings(nil, nil)

				var capturedSetupScript atomic.Value
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					capturedSetupScript.Store(string(setupScript))
					return &truss.PushResult{ModelID: testModelID, DeploymentID: "new-dep"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10*time.Second), "should requeue to check async push result")

				// Async push runs in background — verify setup script was passed
				Eventually(capturedSetupScript.Load, 2*time.Second, 100*time.Millisecond).Should(Equal("#!/bin/bash\necho hello"))

				Expect(drainEvents()).To(ContainElement(ContainSubstring(EventTrussPushStarted)))
			})

			It("should fail when ConfigMap not found", func() {
				name := "truss-configmap-missing"
				model := newTrussConfigModel(name)
				model.Spec.TrussConfig.SetupScript = &modelsv1alpha1.SetupScriptSource{
					ConfigMapRef: &modelsv1alpha1.ConfigMapKeyRef{
						Name: "nonexistent-cm",
						Key:  "setup.sh",
					},
				}
				defer cleanupModel(name)

				mockModelFound()

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.Message).To(ContainSubstring("ConfigMap"))

				Expect(drainEvents()).To(ContainElement(ContainSubstring(EventSetupScriptNotFound)))
			})

			It("should produce different hash when config changes", func() {
				tc1 := &modelsv1alpha1.TrussConfig{
					Resources: modelsv1alpha1.TrussResources{Accelerator: "H100:1"},
					BaseImage: modelsv1alpha1.TrussBaseImage{Image: "test:v1"},
				}
				tc2 := &modelsv1alpha1.TrussConfig{
					Resources: modelsv1alpha1.TrussResources{Accelerator: "H100:1"},
					BaseImage: modelsv1alpha1.TrussBaseImage{Image: "test:v2"},
				}
				hash1 := truss.HashTrussConfig(tc1, "")
				hash2 := truss.HashTrussConfig(tc2, "")
				Expect(hash1).NotTo(Equal(hash2), "different image should produce different hash")
			})

			It("should auto-create model via truss push when model does not exist", func() {
				name := "truss-auto-create-model"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				// Model does not exist
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}

				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					Expect(modelName).To(Equal(testModelName))
					return &truss.PushResult{ModelID: "new-model-id", DeploymentID: "new-dep-id"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10 * time.Second))

				Eventually(pushCalled.Load, 2*time.Second, 100*time.Millisecond).Should(BeTrue(), "async push should be called to create model+deployment")

				events := drainEvents()
				Expect(events).NotTo(ContainElement(ContainSubstring("ModelNotFound")), "should not emit ModelNotFound for trussConfig")
				Expect(events).To(ContainElement(ContainSubstring("Creating model")), "should emit TrussPushStarted with model creation message")
			})

			It("should auto-create model on first reconcile even with deletionPolicy: Delete", func() {
				// Intent (1): first create has no ModelIDResolvedTime, so the Delete
				// policy guard does not fire and truss push proceeds normally.
				name := "truss-delete-policy-first-create"
				model := newTrussConfigModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					return &truss.PushResult{ModelID: "new-model-id", DeploymentID: "new-dep-id"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10*time.Second), "should requeue 10s for push polling")

				Eventually(pushCalled.Load, 2*time.Second, 100*time.Millisecond).Should(BeTrue(), "first-create should run push regardless of policy")

				status := getModelStatus(name)
				Expect(status.Message).NotTo(ContainSubstring("blocks recreation"))
			})

			It("should NOT auto-create model via truss push when model previously existed and deletionPolicy is Delete", func() {
				// Intent (2): post-invalidation reconcile (ModelIDResolvedTime set,
				// ModelID cleared) under Delete policy must not push or recreate.
				name := "truss-delete-policy-blocks-recreate"
				model := newTrussConfigModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				// Simulate post-invalidation state: model was previously resolved
				// (timestamp present) but the cached ID has since been cleared.
				prev := metav1.NewTime(time.Now().Add(-1 * time.Hour))
				model.Status.ModelIDResolvedTime = &prev
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					return nil, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5*time.Minute), "should requeue 5m while stuck under sole-manager mode")

				Consistently(pushCalled.Load, 500*time.Millisecond, 100*time.Millisecond).Should(BeFalse(), "truss push must not run for previously-existed model under Delete policy")

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("deletionPolicy: Delete blocks recreation"))
				Expect(status.ModelIDResolvedTime).NotTo(BeNil(), "timestamp should be preserved across the block")

				events := drainEvents()
				Expect(events).To(ContainElement(SatisfyAll(
					ContainSubstring("ModelNotFound"),
					ContainSubstring("Recreate the model in Baseten"),
					ContainSubstring("set deletionPolicy: Retain"),
				)), "event should explain block and recovery options")
			})

			It("should NOT auto-create model via truss push when model previously existed and deletionPolicy is DeleteWithGuardrails", func() {
				// Same guarantee as Delete: DeleteWithGuardrails also claims sole
				// ownership of the model lifecycle, so a missing model after the CR
				// has resolved before must not be recreated by truss push. Closes the
				// cross-cluster recreation loop where a sibling cluster's
				// DeleteWithGuardrails CR would otherwise rebuild a model another
				// cluster just deleted (when both share a Baseten account).
				name := "truss-delete-with-guardrails-blocks-recreate"
				model := newTrussConfigModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				prev := metav1.NewTime(time.Now().Add(-1 * time.Hour))
				model.Status.ModelIDResolvedTime = &prev
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					return nil, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(5*time.Minute), "should requeue 5m while stuck under sole-manager mode")

				Consistently(pushCalled.Load, 500*time.Millisecond, 100*time.Millisecond).Should(BeFalse(), "truss push must not run for previously-existed model under DeleteWithGuardrails policy")

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).To(ContainSubstring("deletionPolicy: DeleteWithGuardrails blocks recreation"))
				Expect(status.ModelIDResolvedTime).NotTo(BeNil(), "timestamp should be preserved across the block")

				events := drainEvents()
				Expect(events).To(ContainElement(SatisfyAll(
					ContainSubstring("ModelNotFound"),
					ContainSubstring("Recreate the model in Baseten"),
					ContainSubstring("set deletionPolicy: Retain"),
				)), "event should explain block and recovery options")
			})

			It("should auto-create model on first reconcile even with deletionPolicy: DeleteWithGuardrails", func() {
				// First create (no ModelIDResolvedTime) is allowed regardless of
				// policy. Mirrors the Delete-policy first-create case so we never
				// block on the legitimate initial bootstrap path.
				name := "truss-dwg-policy-first-create"
				model := newTrussConfigModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}
				var pushCalled atomic.Bool
				mockPusher.PushFromConfigFunc = func(ctx context.Context, configYAML, setupScript []byte, modelName, team, deploymentName, environment string) (*truss.PushResult, error) {
					pushCalled.Store(true)
					return &truss.PushResult{ModelID: "new-model-id", DeploymentID: "new-dep-id"}, nil
				}

				result, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(10*time.Second), "should requeue 10s for push polling")

				Eventually(pushCalled.Load, 2*time.Second, 100*time.Millisecond).Should(BeTrue(), "first-create should run push regardless of policy")

				status := getModelStatus(name)
				Expect(status.Message).NotTo(ContainSubstring("blocks recreation"))
			})

			It("should backfill ModelIDResolvedTime on first reconcile after operator upgrade", func() {
				// Simulates the upgrade path: a CR created by an older operator
				// version has status.ModelID already cached but status.ModelIDResolvedTime
				// is nil. The newly upgraded operator must persist a timestamp on
				// next reconcile so the deletionPolicy: Delete block-recreation
				// guard becomes effective. Without this, the snapshot equality check
				// would skip the API server write because modelID didn't change,
				// and the timestamp would silently never get written.
				name := "truss-upgrade-backfill-timestamp"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				configHash := truss.HashTrussConfig(model.Spec.TrussConfig, "")
				deploymentName := truss.DeploymentName(configHash, model.Spec.TrussConfig.BaseImage.Image)

				// Simulate the post-upgrade steady state of an old CR: modelID is
				// cached, conditions are populated, message and replica count match
				// what the upgraded operator will compute, but ModelIDResolvedTime
				// is nil. Without the fix to statusSnapshot, the snapshot equality
				// check finds no meaningful change and the API server write is
				// skipped, so the new timestamp never persists.
				steadyMessage := steadyStateMessage(
					&baseten.Deployment{Name: deploymentName + ".1", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					testEnvName,
					testAutoscalingSettings(),
				)
				model.Status.ModelID = testModelID
				model.Status.ModelIDResolvedTime = nil
				model.Status.SourceDeploymentName = deploymentName
				model.Status.TrussPushStatus = statusTrussPushDone
				model.Status.TrussConfigHash = configHash
				model.Status.ActiveDeploymentName = deploymentName + ".1"
				model.Status.DeploymentStatus = baseten.DeploymentStatusActive
				model.Status.Message = steadyMessage
				model.Status.ActiveReplicaCount = 1
				model.Status.Conditions = []metav1.Condition{
					{Type: "Ready", Status: metav1.ConditionTrue, Reason: baseten.DeploymentStatusActive, Message: steadyMessage, LastTransitionTime: metav1.Now()},
					{Type: "Progressing", Status: metav1.ConditionFalse, Reason: baseten.DeploymentStatusActive, Message: steadyMessage, LastTransitionTime: metav1.Now()},
				}
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockEnvWithSettings(
					&baseten.Deployment{Name: deploymentName + ".1", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.ModelID).To(Equal(testModelID), "modelID should remain cached")
				Expect(status.ModelIDResolvedTime).NotTo(BeNil(), "timestamp must persist after upgrade reconcile")
			})

			It("should resolve and proceed when deletionPolicy is Delete and user manually recreates the model", func() {
				name := "truss-delete-policy-manual-recreate"
				model := newTrussConfigModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				// Simulates the manual-recovery state at the moment of reconcile:
				// the previous ModelIDResolvedTime is set (we've seen the model
				// before), the cached ModelID was cleared by invalidateModelID,
				// and the user has now recreated the model in Baseten so
				// FindModelIDByName returns a fresh ID.
				prev := metav1.NewTime(time.Now().Add(-1 * time.Hour))
				model.Status.ModelIDResolvedTime = &prev
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return testModelID, nil
				}
				configHash := truss.HashTrussConfig(model.Spec.TrussConfig, "")
				deploymentName := truss.DeploymentName(configHash, model.Spec.TrussConfig.BaseImage.Image)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockEnvWithSettings(nil, nil)
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "promoted-1", Name: deploymentName + ".1", Status: "DEPLOYING"}, nil
				}

				_, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				status := getModelStatus(name)
				Expect(status.ModelID).To(Equal(testModelID), "should resolve modelID by name after manual recovery")
				Expect(status.DeploymentStatus).NotTo(Equal(baseten.DeploymentStatusFailed))
				Expect(status.Message).NotTo(ContainSubstring("blocks recreation"))
				Expect(status.ModelIDResolvedTime).NotTo(BeNil(), "timestamp should be refreshed after re-resolution")
				Expect(status.ModelIDResolvedTime.Time.After(prev.Time)).To(BeTrue(), "timestamp should be newer than the pre-existing one")
			})

			It("should proceed normally after push creates model and writes modelID to status", func() {
				name := "truss-model-created-by-push"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				// Simulate: push already completed and wrote modelID to status
				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				configHash := truss.HashTrussConfig(model.Spec.TrussConfig, "")
				deploymentName := truss.DeploymentName(configHash, model.Spec.TrussConfig.BaseImage.Image)

				model.Status.ModelID = testModelID
				model.Status.TrussPushStatus = statusTrussPushDone
				model.Status.TrussConfigHash = configHash
				model.Status.SourceDeploymentName = deploymentName
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				// Now reconcile — should use cached modelID and proceed to environment + promotion
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					Fail("should not call FindModelIDByName when modelID is cached")
					return "", nil
				}
				mockEnvWithSettings(nil, nil)
				mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
					return testDeploymentID, baseten.DeploymentStatusActive, nil
				}
				mockClient.PromoteFunc = func(ctx context.Context, modelID, depID, env string, s *modelsv1alpha1.PromotionSettingsConfig) (*baseten.Deployment, error) {
					return &baseten.Deployment{ID: "promoted-123", Name: deploymentName + ".123", Status: "DEPLOYING"}, nil
				}

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30*time.Second), "should requeue for promotion polling")

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(statusPromoting))
			})

			It("should still fail for sourceDeploymentName when model not found", func() {
				name := "source-dep-model-not-found"
				model := newTestModel(name)
				defer cleanupModel(name)

				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					return "", nil
				}

				_, err := reconcileModel(model)
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring("not found"))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelNotFound")))

				status := getModelStatus(name)
				Expect(status.DeploymentStatus).To(Equal(baseten.DeploymentStatusFailed))
			})

			It("should write modelID from push result via updatePushStatus", func() {
				name := "truss-push-writes-model-id"
				model := newTrussConfigModel(name)
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())

				model.Status.TrussPushStatus = statusTrussPushing
				model.Status.TrussPushTime = ptr(metav1.Now())
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())
				reconciler.updatePushStatus(model, &truss.PushResult{ModelID: "push-created-model-id"}, nil)

				status := getModelStatus(name)
				Expect(status.ModelID).To(Equal("push-created-model-id"))
				Expect(status.TrussPushStatus).To(Equal(statusTrussPushDone))
			})
		})

		It("should clear the backoff state when the finalizer is released", func() {
			name := "deletion-clears-backoff"
			key := types.NamespacedName{Name: name, Namespace: "default"}
			model := newTestModel(name)
			defer cleanupModel(name)

			setupThroughStep2()
			mockClient.FindDeploymentIDByNameFunc = func(ctx context.Context, modelID, depName string) (string, string, error) {
				return testDeploymentID, baseten.DeploymentStatusBuilding, nil
			}
			Expect(k8sClient.Create(ctx, model)).To(Succeed())
			expectWait(name, 30*time.Second)
			expectWait(name, time.Minute)
			_, found := reconciler.pollState.Load(key)
			Expect(found).To(BeTrue(), "backoff entry should exist before deletion")

			toDelete := &modelsv1alpha1.BasetenModel{}
			Expect(k8sClient.Get(ctx, key, toDelete)).To(Succeed())
			Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())
			_, err := reconcileByName(name)
			Expect(err).NotTo(HaveOccurred())

			Expect(errors.IsNotFound(k8sClient.Get(ctx, key, &modelsv1alpha1.BasetenModel{}))).To(BeTrue(), "finalizer should be released")
			_, found = reconciler.pollState.Load(key)
			Expect(found).To(BeFalse(), "backoff entry should be gone after the finalizer is released")
		})

		Describe("Resource not found", func() {
			It("should return no error when resource is deleted", func() {
				result, err := reconcileByName("non-existent-resource")
				Expect(err).NotTo(HaveOccurred())
				Expect(result).To(Equal(ctrl.Result{}))
			})
		})

		Describe("Deletion handling", func() {
			// Helper that drives reconcile loops until the CR is gone (finalizer cleared
			// and k8s GC has removed it). Bounded so tests fail fast on stuck finalizers.
			reconcileUntilGone := func(name string) {
				for i := 0; i < 5; i++ {
					_, err := reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					model := &modelsv1alpha1.BasetenModel{}
					if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, model); errors.IsNotFound(err) {
						return
					}
				}
				Fail(fmt.Sprintf("CR %s still present after 5 reconciles", name))
			}

			It("adds the finalizer on first reconcile and short-circuits real reconcile", func() {
				name := "deletion-finalizer-add"
				model := newTestModel(name)
				model.Finalizers = nil // exercise the finalizer-add path
				defer cleanupModel(name)

				findCalled := false
				mockClient.FindModelIDByNameFunc = func(ctx context.Context, modelName, team string) (string, error) {
					findCalled = true
					return testModelID, nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(findCalled).To(BeFalse(), "Reconcile should short-circuit after adding finalizer; the watch event triggers the next reconcile")

				got := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)).To(Succeed())
				Expect(got.Finalizers).To(ContainElement(modelsv1alpha1.FinalizerName))
			})

			It("with deletionPolicy Retain releases finalizer with no API call on delete", func() {
				name := "deletion-retain"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyRetain
				defer cleanupModel(name)

				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel should not be called when policy is Retain")
					return nil
				}

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
			})

			It("with deletionPolicy unset defaults to Retain", func() {
				name := "deletion-default-retain"
				model := newTestModel(name)
				// DeletionPolicy intentionally unset
				defer cleanupModel(name)

				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel should not be called when policy is unset (defaults to Retain)")
					return nil
				}

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
			})

			It("with deletionPolicy Delete calls DeleteModel and clears finalizer on success", func() {
				name := "deletion-delete-happy"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)

				deleteCalls := 0
				var deletedModelID string
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					deleteCalls++
					deletedModelID = modelID
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(name).ModelID).To(Equal(testModelID))

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
				Expect(deleteCalls).To(Equal(1))
				Expect(deletedModelID).To(Equal(testModelID))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelDeleted")))
			})

			It("with deletionPolicy Delete treats 404 as success", func() {
				name := "deletion-delete-404"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					return &baseten.APIError{StatusCode: 404, Message: "not found"}
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelDeleted")))
			})

			It("with deletionPolicy Delete requeues on 5xx and emits ModelDeleteFailed", func() {
				name := "deletion-delete-5xx"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					return &baseten.APIError{StatusCode: 500, Message: "boom"}
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				// CR still exists in Terminating with finalizer attached.
				got := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)).To(Succeed())
				Expect(got.Finalizers).To(ContainElement(modelsv1alpha1.FinalizerName))
				Expect(got.Status.DeploymentStatus).To(Equal(statusDeleteFailed))
				Expect(drainEvents()).To(ContainElement(ContainSubstring("ModelDeleteFailed")))
			})

			It("with deletionPolicy Delete and empty status.modelID releases finalizer with no API call", func() {
				name := "deletion-delete-no-modelid"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel should not be called when status.modelID is empty")
					return nil
				}

				// Create the CR with finalizer pre-attached but never run a successful
				// reconcile, so status.ModelID stays empty.
				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
			})

			DescribeTable("with deletionPolicy Delete and empty status.modelID during a first push",
				func(name string, policy modelsv1alpha1.DeletionPolicy, pushStatus string, pushAge time.Duration, wantHeld bool) {
					model := newTestModel(name)
					model.Spec.DeletionPolicy = policy
					defer cleanupModel(name)
					Expect(k8sClient.Create(ctx, model)).To(Succeed())
					model.Status.TrussPushStatus = pushStatus
					if pushAge >= 0 {
						model.Status.TrussPushTime = &metav1.Time{Time: time.Now().Add(-pushAge)}
					}
					Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())
					Expect(k8sClient.Delete(ctx, model)).To(Succeed())

					result, err := reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					got := &modelsv1alpha1.BasetenModel{}
					getErr := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)
					if wantHeld {
						Expect(getErr).NotTo(HaveOccurred())
						Expect(got.Finalizers).To(ContainElement(modelsv1alpha1.FinalizerName))
						Expect(result.RequeueAfter).To(Equal(10 * time.Second))
					} else {
						Expect(errors.IsNotFound(getErr)).To(BeTrue(), "finalizer released, object gone")
					}
				},
				Entry("holds the finalizer while the push is in flight", "deletion-delete-push-inflight", modelsv1alpha1.DeletionPolicyDelete, statusTrussPushing, 4*time.Minute, true),
				Entry("releases after the push goes stale", "deletion-delete-push-stale", modelsv1alpha1.DeletionPolicyDelete, statusTrussPushing, 6*time.Minute, false),
				Entry("releases when no push is in flight", "deletion-delete-push-ended", modelsv1alpha1.DeletionPolicyDelete, "", time.Minute, false),
				Entry("releases when the push has no start time", "deletion-delete-push-notime", modelsv1alpha1.DeletionPolicyDelete, statusTrussPushing, -time.Second, false),
				Entry("holds the finalizer under DeleteWithGuardrails too", "deletion-guardrails-push-inflight", modelsv1alpha1.DeletionPolicyDeleteWithGuardrails, statusTrussPushing, 4*time.Minute, true),
			)

			It("with deletionPolicy DeleteWithGuardrails proceeds when all envs idle", func() {
				name := "deletion-guardrails-idle"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{
						{
							Name:                "dev",
							CurrentDeployment:   &baseten.Deployment{Name: "depl-1", ActiveReplicaCount: 0},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 5},
						},
						{
							Name:                "staging",
							CurrentDeployment:   &baseten.Deployment{Name: "depl-2", ActiveReplicaCount: 0},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 5},
						},
					}, nil
				}
				deleteCalls := 0
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					deleteCalls++
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(name).ModelID).To(Equal(testModelID))

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
				Expect(deleteCalls).To(Equal(1), "DeleteModel should run once when all envs are idle")
			})

			It("with deletionPolicy DeleteWithGuardrails blocks when an env has min_replicas > 0", func() {
				name := "deletion-guardrails-blocked-min"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{
						{
							Name:                "prod",
							CurrentDeployment:   &baseten.Deployment{Name: "depl-prod", ActiveReplicaCount: 0},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 2, MaxReplica: 10},
						},
					}, nil
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run while a non-idle env exists")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30*time.Second), "should requeue while waiting for env scale-down")

				stuck := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, stuck)).To(Succeed())
				Expect(stuck.Status.DeploymentStatus).To(Equal(statusDeleteBlocked))
				Expect(stuck.Status.Message).To(ContainSubstring("prod (min=2, active=0)"))
				Expect(stuck.Finalizers).To(ContainElement(modelsv1alpha1.FinalizerName))

				events := drainEvents()
				Expect(events).To(ContainElement(ContainSubstring(EventModelDeleteBlocked)))
			})

			It("with deletionPolicy DeleteWithGuardrails blocks when an env has active replicas > 0", func() {
				name := "deletion-guardrails-blocked-active"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 3},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{
						{
							Name:                "prod",
							CurrentDeployment:   &baseten.Deployment{Name: "depl-prod", ActiveReplicaCount: 3},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 10},
						},
					}, nil
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run while replicas are still active")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				stuck := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, stuck)).To(Succeed())
				Expect(stuck.Status.DeploymentStatus).To(Equal(statusDeleteBlocked))
				Expect(stuck.Status.Message).To(ContainSubstring("prod (min=0, active=3)"))
			})

			DescribeTable("with deletionPolicy DeleteWithGuardrails on an idle env with autoscaling schedules",
				func(name string, schedules []baseten.AutoscalingSchedule, decodeErr error, wantBlocked string) {
					model := newTestModel(name)
					model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
					defer cleanupModel(name)

					mockModelFound()
					mockEnvWithSettings(&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive}, nil)
					var observed *baseten.AutoscalingSchedules
					if schedules != nil {
						observed = &baseten.AutoscalingSchedules{Timezone: ptr("America/New_York"), Schedules: schedules, AppliedState: &baseten.AutoscalingScheduleState{ScheduleID: ptr("sched-nights"), AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 5}}}
					}
					mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
						return []baseten.Environment{{
							Name:                 "prod",
							CurrentDeployment:    &baseten.Deployment{Name: "depl-prod", Status: baseten.DeploymentStatusScaledToZero},
							PromotionSettings:    &baseten.PromotionSettings{},
							AutoscalingSettings:  &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 5},
							AutoscalingSchedules: observed,
							ScheduleDecodeErr:    decodeErr,
						}}, nil
					}
					deleteCalls := 0
					mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
						deleteCalls++
						return nil
					}

					_, err := reconcileModel(model)
					Expect(err).NotTo(HaveOccurred())
					_, err = reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					toDelete := &modelsv1alpha1.BasetenModel{}
					Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
					Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

					if wantBlocked == "" {
						reconcileUntilGone(name)
						Expect(deleteCalls).To(Equal(1))
						return
					}
					result, err := reconcileByName(name)
					Expect(err).NotTo(HaveOccurred())
					Expect(result.RequeueAfter).To(Equal(30 * time.Second))
					Expect(deleteCalls).To(Equal(0))
					status := getModelStatus(name)
					Expect(status.DeploymentStatus).To(Equal(statusDeleteBlocked))
					Expect(status.Message).To(ContainSubstring(wantBlocked))
					Expect(status.Message).NotTo(ContainSubstring("schedule off"))
					Expect(status.Message).NotTo(ContainSubstring("schedule nights"))
				},
				Entry("blocks on an enabled schedule with min_replicas above 0", "deletion-guardrails-schedule-on",
					[]baseten.AutoscalingSchedule{
						{ID: "sched-bh", Name: "business-hours", Enabled: true, Cadence: "DAILY", Weekdays: []string{"MONDAY", "FRIDAY"}, StartHour: ptr(int32(9)), StartMinute: 30, EndHour: ptr(int32(17)), AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 2, MaxReplica: 10}},
						{ID: "sched-off", Name: "off", Enabled: false, Cadence: baseten.CadenceOneTime, StartAt: "2099-11-01T00:00:00Z", EndAt: "2099-11-02T00:00:00Z", AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 3, MaxReplica: 10}},
						{ID: "sched-nights", Name: "nights", Enabled: true, Cadence: "DAILY", Weekdays: []string{"MONDAY", "FRIDAY"}, StartHour: ptr(int32(0)), EndHour: ptr(int32(6)), AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 0, MaxReplica: 5}},
						{ID: "sched-we", Name: "weekend", Enabled: true, Cadence: baseten.CadenceOneTime, StartAt: "2099-10-03T00:00:00Z", EndAt: "2099-10-05T00:00:00Z", AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 1, MaxReplica: 1}},
					}, nil, "prod (min=0, active=0, schedule business-hours min=2, schedule weekend min=1)"),
				Entry("proceeds when every schedule is disabled or has min_replicas 0", "deletion-guardrails-schedule-off",
					[]baseten.AutoscalingSchedule{
						{ID: "sched-off", Name: "off", Enabled: false, Cadence: "DAILY", Weekdays: []string{"SATURDAY"}, StartHour: ptr(int32(8)), EndHour: ptr(int32(20)), AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 3, MaxReplica: 10}},
						{ID: "sched-nights", Name: "nights", Enabled: true, Cadence: "HOURLY", Weekdays: []string{"SUNDAY"}, EndMinute: 15, AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 0, MaxReplica: 5}},
					}, nil, ""),
				Entry("proceeds when the schedule list is empty", "deletion-guardrails-schedule-empty",
					[]baseten.AutoscalingSchedule{}, nil, ""),
				Entry("blocks when the schedules cannot be decoded (fail safe)", "deletion-guardrails-schedule-unreadable",
					nil, fmt.Errorf("bad schedule payload"), "prod (min=0, active=0, schedules unreadable)"),
			)

			It("with deletionPolicy DeleteWithGuardrails blocks on a busy env unrelated to the CR's spec", func() {
				// CR tracks the "dev" env, but "prod" env (which this CR has
				// nothing to do with) is still serving. DeleteModel cascades to
				// every env under the model, so the guardrail must block on
				// any non-idle env, not just spec.environment.name.
				name := "deletion-guardrails-cross-env-block"
				model := newTestModel(name) // spec.environment.name = testEnvName ("dev")
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{
						{
							// dev: idle, matches CR's spec.environment.name
							Name:                testEnvName,
							CurrentDeployment:   &baseten.Deployment{Name: "depl-dev", ActiveReplicaCount: 0},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 5},
						},
						{
							// prod: busy, NOT tracked by this CR
							Name:                "prod",
							CurrentDeployment:   &baseten.Deployment{Name: "depl-prod", ActiveReplicaCount: 4},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 2, MaxReplica: 20},
						},
						{Name: "staging", CurrentDeployment: &baseten.Deployment{Name: "depl-staging", ActiveReplicaCount: 1}, AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 3}, AutoscalingSchedules: &baseten.AutoscalingSchedules{Timezone: ptr("UTC"), Schedules: []baseten.AutoscalingSchedule{{ID: "sched-st", Name: "weekend", Enabled: true, Cadence: "HOURLY", Weekdays: []string{"SATURDAY", "SUNDAY"}, EndMinute: 15, AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 1, MaxReplica: 4}}, {ID: "sched-st-off", Name: "paused", Enabled: false, Cadence: "HOURLY", Weekdays: []string{"MONDAY"}, EndMinute: 30, AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 2, MaxReplica: 4}}, {ID: "sched-st-once", Name: "drain", Enabled: true, Cadence: baseten.CadenceOneTime, StartAt: "2099-12-01T00:00:00Z", EndAt: "2099-12-02T00:00:00Z", AutoscalingSettings: baseten.ScheduleAutoscalingSettings{MinReplica: 0, MaxReplica: 4}}}}},
						{Name: "canary", CurrentDeployment: &baseten.Deployment{Name: "depl-canary", ActiveReplicaCount: 1}, AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 3}, ScheduleDecodeErr: fmt.Errorf("bad schedule payload")},
					}, nil
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run while any env (even one not tracked by this CR) is busy")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				stuck := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, stuck)).To(Succeed())
				Expect(stuck.Status.DeploymentStatus).To(Equal(statusDeleteBlocked))
				Expect(stuck.Status.Message).To(ContainSubstring("prod (min=2, active=4)"),
					"status should call out the offending env even when it's not the one this CR tracks")
				Expect(stuck.Status.Message).To(ContainSubstring("staging (min=1, active=1, schedule weekend min=1)"))
				Expect(stuck.Status.Message).To(ContainSubstring("canary (min=1, active=1, schedules unreadable)"))
				Expect(stuck.Status.Message).NotTo(ContainSubstring(testEnvName+" ("),
					"the idle env this CR tracks must not appear in blockers")
			})

			It("with deletionPolicy DeleteWithGuardrails pushes the spec floor to its own env while blocked, then deletes", func() {
				name := "deletion-guardrails-push-own-floor"
				model := newTestModel(name)
				model.Spec.Environment.Autoscaling.MinReplicas = ptr(int32(0))
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				upstreamMin := int32(1)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{{
						Name:                testEnvName,
						CurrentDeployment:   &baseten.Deployment{Name: "depl-dev", ActiveReplicaCount: 0},
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: upstreamMin, MaxReplica: 5},
					}}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					return nil
				}
				deleteCalls := 0
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					deleteCalls++
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				var pushed []string
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					Expect(p).To(BeNil())
					Expect(a).To(Equal(&modelsv1alpha1.AutoscalingConfig{MinReplicas: ptr(int32(0))}))
					pushed = append(pushed, envName)
					upstreamMin = *a.MinReplicas
					return nil
				}

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
				Expect(pushed).To(Equal([]string{testEnvName}))
				Expect(deleteCalls).To(Equal(1))
			})

			It("with deletionPolicy DeleteWithGuardrails never raises its own env's floor while blocked", func() {
				name := "deletion-guardrails-no-raise"
				model := newTestModel(name)
				model.Spec.Environment.Autoscaling.MinReplicas = ptr(int32(1))
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{{
						Name:                testEnvName,
						CurrentDeployment:   &baseten.Deployment{Name: "depl-dev", ActiveReplicaCount: 1},
						AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 0, MaxReplica: 5},
					}}, nil
				}
				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					return nil
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run while the env serves")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				mockClient.UpdateEnvironmentSettingsFunc = func(ctx context.Context, modelID, envName string, a *modelsv1alpha1.AutoscalingConfig, p *modelsv1alpha1.PromotionSettingsConfig) error {
					Fail("a terminating CR must not raise its env's floor")
					return nil
				}

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(name).DeploymentStatus).To(Equal(statusDeleteBlocked))
			})

			It("with deletionPolicy DeleteWithGuardrails emits ModelDeleteBlocked only once across repeated reconciles", func() {
				name := "deletion-guardrails-event-once"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return []baseten.Environment{
						{
							Name:                "prod",
							CurrentDeployment:   &baseten.Deployment{Name: "depl-prod", ActiveReplicaCount: 0},
							AutoscalingSettings: &baseten.AutoscalingSettings{MinReplica: 1, MaxReplica: 10},
						},
					}, nil
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				_, _ = reconcileByName(name)
				_, _ = reconcileByName(name)
				_, _ = reconcileByName(name)

				events := drainEvents()
				blockedCount := 0
				for _, e := range events {
					if strings.Contains(e, EventModelDeleteBlocked) {
						blockedCount++
					}
				}
				Expect(blockedCount).To(Equal(1), "blocked event should fire only on transition into blocked state")
			})

			It("with deletionPolicy DeleteWithGuardrails blocks when ListEnvironments errors with non-404 (fail-safe)", func() {
				// Generic API errors (5xx, network, deserialization) must NOT
				// fall through to DeleteModel; the operator can't tell whether
				// envs are idle, so it has to block.
				name := "deletion-guardrails-list-err"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return nil, &baseten.APIError{StatusCode: 500, Message: "baseten internal error"}
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run when guardrails cannot be evaluated")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				result, err := reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(30 * time.Second))

				stuck := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, stuck)).To(Succeed())
				Expect(stuck.Status.DeploymentStatus).To(Equal(statusDeleteBlocked))
				Expect(stuck.Status.Message).To(ContainSubstring("failed to list environments"))
			})

			It("with deletionPolicy DeleteWithGuardrails blocks when ListEnvironments errors with non-APIError (fail-safe)", func() {
				// A bare error that doesn't unwrap to *baseten.APIError must NOT
				// be treated as 404 — IsNotFoundError must reject it.
				name := "deletion-guardrails-list-bare-err"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					return nil, fmt.Errorf("connection refused")
				}
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not run when ListEnvironments fails with a non-404 error")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				stuck := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, stuck)).To(Succeed())
				Expect(stuck.Status.DeploymentStatus).To(Equal(statusDeleteBlocked))
			})

			It("with deletionPolicy DeleteWithGuardrails treats ListEnvironments 404 as already-gone and proceeds to DeleteModel", func() {
				// Model was already removed out-of-band, so ListEnvironments
				// returns 404. The guardrail check should fall through cleanly,
				// and DeleteModel itself will then hit 404 and release the
				// finalizer with a ModelDeleted event.
				name := "deletion-guardrails-list-404"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDeleteWithGuardrails
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 0},
					nil,
				)
				listCalls := 0
				mockClient.ListEnvironmentsFunc = func(ctx context.Context, modelID string) ([]baseten.Environment, error) {
					listCalls++
					return nil, &baseten.APIError{StatusCode: 404, Message: "model not found"}
				}
				deleteCalls := 0
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					deleteCalls++
					return &baseten.APIError{StatusCode: 404, Message: "model not found"}
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)

				Expect(listCalls).To(BeNumerically(">=", 1), "ListEnvironments should be called as part of guardrail check")
				Expect(deleteCalls).To(BeNumerically(">=", 1), "DeleteModel should still be called after 404 fall-through")

				events := drainEvents()
				Expect(events).To(ContainElement(SatisfyAll(
					ContainSubstring(EventModelDeleted),
					ContainSubstring("already deleted"),
				)), "should emit ModelDeleted event acknowledging 404")
				for _, e := range events {
					Expect(e).NotTo(ContainSubstring(EventModelDeleteBlocked), "ListEnvironments 404 must not surface as blocked")
				}
			})

			It("with mode Pause bypasses DeleteModel even when deletionPolicy Delete", func() {
				// Pause never mutates Baseten. CR delete on a paused CR releases
				// the finalizer immediately so k8s GC can complete; DeleteModel
				// is not called regardless of deletionPolicy.
				name := "deletion-paused"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not be called for Pause-mode CR even with deletionPolicy: Delete")
					return nil
				}

				// Bring CR up to ACTIVE with finalizer and status.ModelID populated.
				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(name).ModelID).To(Equal(testModelID))

				// Pause the CR, then delete it. Finalizer should release without
				// touching Baseten — CR vanishes after k8s GC.
				got := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)).To(Succeed())
				got.Spec.Mode = modelsv1alpha1.ModePause
				Expect(k8sClient.Update(ctx, got)).To(Succeed())
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)).To(Succeed())
				Expect(k8sClient.Delete(ctx, got)).To(Succeed())

				reconcileUntilGone(name)
			})

			It("with mode Observe bypasses DeleteModel even when deletionPolicy Delete", func() {
				// Observe never mutates Baseten. In a multi-region setup,
				// deleting a secondary's Observe CR (e.g., decommissioning)
				// must not call DeleteModel and take down the model the primary
				// is still managing.
				name := "deletion-observe-bypasses-delete"
				model := newTestModel(name)
				model.Spec.Mode = modelsv1alpha1.ModeObserve
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				Expect(k8sClient.Create(ctx, model)).To(Succeed())
				model.Status.ModelID = testModelID
				Expect(k8sClient.Status().Update(ctx, model)).To(Succeed())

				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not be called for Observe-mode CR even with deletionPolicy: Delete")
					return nil
				}

				toDelete := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, toDelete)).To(Succeed())
				Expect(k8sClient.Delete(ctx, toDelete)).To(Succeed())

				reconcileUntilGone(name)
			})

			It("mode flip from Reconcile to Observe before delete bypasses DeleteModel", func() {
				// Models the multi-region decommissioning flow: a CR was set up
				// in Reconcile mode (finalizer added, modelID resolved), the user
				// flips it to Observe to step it down to read-only, then deletes
				// the CR. The flip is what protects the upstream model from
				// being deleted on cleanup.
				name := "deletion-flip-reconcile-to-observe"
				model := newTestModel(name)
				model.Spec.DeletionPolicy = modelsv1alpha1.DeletionPolicyDelete
				defer cleanupModel(name)

				mockModelFound()
				mockEnvWithSettings(
					&baseten.Deployment{Name: testSourceDep + ".123", Status: baseten.DeploymentStatusActive, ActiveReplicaCount: 1},
					nil,
				)
				mockClient.DeleteModelFunc = func(ctx context.Context, modelID string) error {
					Fail("DeleteModel must not be called after flipping to Observe mode")
					return nil
				}

				_, err := reconcileModel(model)
				Expect(err).NotTo(HaveOccurred())
				_, err = reconcileByName(name)
				Expect(err).NotTo(HaveOccurred())
				Expect(getModelStatus(name).ModelID).To(Equal(testModelID))

				got := &modelsv1alpha1.BasetenModel{}
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)).To(Succeed())
				got.Spec.Mode = modelsv1alpha1.ModeObserve
				Expect(k8sClient.Update(ctx, got)).To(Succeed())
				Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, got)).To(Succeed())
				Expect(k8sClient.Delete(ctx, got)).To(Succeed())

				reconcileUntilGone(name)
			})
		})
	})
})
