/*
Copyright 2026.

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
	"crypto/sha256"
	"encoding/hex"
	"sort"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ConfigmapReconcilerReconciler reconciles a ConfigmapReconciler object
type ConfigmapReconcilerReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	LabelKey   string
	LabelValue string
}

// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="apps",resources=deployments,verbs=get;list;watch;update;patch

func computeHash(cm *corev1.ConfigMap) string {
	h := sha256.New()
	// Sort keys for deterministic hash
	keys := make([]string, 0, len(cm.Data)+len(cm.BinaryData))
	for k := range cm.Data {
		keys = append(keys, k)
	}
	for k := range cm.BinaryData {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		h.Write([]byte(k + "="))
		if val, ok := cm.Data[k]; ok {
			h.Write([]byte(val))
		} else {
			h.Write(cm.BinaryData[k])
		}
		//		h.Write([]byte(cm.Data[k]))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func deploymentUsesConfigMap(deploy *appsv1.Deployment) []string {

	var cms []string

	for _, vols := range deploy.Spec.Template.Spec.Volumes {
		if vols.VolumeSource.ConfigMap != nil {
			cm := vols.VolumeSource.ConfigMap.Name
			cms = append(cms, cm)
		}
	}

	for _, container := range deploy.Spec.Template.Spec.Containers {
		for _, envfrom := range container.EnvFrom {
			if envfrom.ConfigMapRef != nil {
				cm := envfrom.ConfigMapRef.Name
				cms = append(cms, cm)
			}
		}
	}
	for _, container := range deploy.Spec.Template.Spec.Containers {
		for _, env := range container.Env {
			if env.ValueFrom != nil && env.ValueFrom.ConfigMapKeyRef != nil {
				cm := env.ValueFrom.ConfigMapKeyRef.Name
				cms = append(cms, cm)
			}
		}
	}
	return cms
}

func (r *ConfigmapReconcilerReconciler) restartDeployment(ctx context.Context, deploy *appsv1.Deployment, checksum string) error {
	log := log.FromContext(ctx)

	if deploy.Spec.Template.Annotations == nil {
		deploy.Spec.Template.Annotations = map[string]string{}
	}

	if val, ok := deploy.Spec.Template.Annotations["last-config-hash"]; ok && val == checksum {
		log.Info("checksums are the same. doing nothing ... ")
	} else {
		org_deploy := deploy.DeepCopy()
		deploy.Spec.Template.Annotations["last-config-hash"] = checksum

		if err := r.Patch(ctx, deploy, client.MergeFrom(org_deploy)); err != nil {
			log.Error(err, "failed to update deployment")
			return err
		}
	}
	log.Info("The deployment restarted ... ")

	return nil
}

func (r *ConfigmapReconcilerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	var configmaps corev1.ConfigMap

	if err := r.Get(ctx, req.NamespacedName, &configmaps); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	log.Info("configmap found", "cm name: ", configmaps.Name)

	checksum := computeHash(&configmaps)
	log.Info("hash generated", "configmap name: ", configmaps.Name, "checksum: ", checksum)

	log.Info("listing deployments", "labelKey", r.LabelKey, "labelValue", r.LabelValue)

	var deployments appsv1.DeploymentList
	if err := r.List(ctx, &deployments, client.MatchingLabels{r.LabelKey: r.LabelValue}, client.InNamespace(configmaps.Namespace), client.MatchingFields{
		"configmaps": configmaps.Name,
	}); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	for i := range deployments.Items {

		deploys := &deployments.Items[i]
		log.Info("deployment found", "deployment name", deploys.Name)
		if err := r.restartDeployment(ctx, deploys, checksum); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("deployment annotated and restarted", "deployment name: ", deploys.Name)
	}
	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ConfigmapReconcilerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ctx := context.Background()
	if err := mgr.GetFieldIndexer().IndexField(ctx, &appsv1.Deployment{}, "configmaps", func(o client.Object) []string {
		deploy := o.(*appsv1.Deployment)
		return deploymentUsesConfigMap(deploy)
	}); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.ConfigMap{}).
		Named("configmapreconciler").
		Complete(r)
}

// add projected volumes too
// 	1. teach me how to add indexer for my project.
//	1. teach me how to add custom metrics for the controller
//	2. teach me how to add webhook. for this i think i should create a new controller. right ? because webhook config is not a good choice for this project. right ?
//	3. add custom health probes.
//	4. add predicates to my project
//	5. cache
//	6. finalizers
//	7. leader election
